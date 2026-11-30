//! Read-only catalog/object inventory for a single table.
use std::collections::{BTreeMap, BTreeSet};

use anyhow::Context;
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectStoreExt};
use serde::Serialize;
use verdigris_core::manifest::Manifest;
use verdigris_storage::Store;

#[derive(Default, Serialize)]
struct Findings {
    count: usize,
    examples: Vec<String>,
}

impl Findings {
    fn record(&mut self, path: &str) {
        self.count += 1;
        if self.examples.len() < 20 {
            self.examples.push(path.to_owned());
        }
    }
}

#[derive(Default, Serialize)]
pub(super) struct Report {
    table: String,
    live_files: usize,
    live_bytes: u64,
    retired_present: usize,
    retired_absent: usize,
    missing_live: Findings,
    size_mismatch: Findings,
    invalid_descriptor: Findings,
    duplicate_live: Findings,
    live_and_retired: Findings,
    unreferenced: Findings,
}

impl Report {
    pub(super) fn clean(&self) -> bool {
        self.missing_live.count
            + self.size_mismatch.count
            + self.invalid_descriptor.count
            + self.duplicate_live.count
            + self.live_and_retired.count
            + self.unreferenced.count
            == 0
    }
}

#[derive(PartialEq, Eq)]
struct Snapshot {
    version: Option<String>,
    etag: Option<String>,
    bytes: Bytes,
}

async fn snapshot(store: &Store, path: &Path) -> anyhow::Result<Snapshot> {
    let object = store
        .get(path)
        .await
        .with_context(|| format!("reading catalog {path}"))?;
    Ok(Snapshot {
        version: object.meta.version.clone(),
        etag: object.meta.e_tag.clone(),
        bytes: object.bytes().await?,
    })
}

fn check_stable(before: &Snapshot, after: &Snapshot) -> anyhow::Result<()> {
    anyhow::ensure!(
        before == after,
        "manifest changed during inventory; retry against a quiescent table"
    );
    Ok(())
}

pub(super) async fn inspect(store: &Store, table: &str) -> anyhow::Result<Report> {
    let prefix = Path::parse(table)?;
    anyhow::ensure!(
        !table.is_empty() && prefix.as_ref() == table,
        "expected a nonempty canonical table prefix"
    );
    let manifest_path = prefix.child("_metadata").child("manifest.json");
    let before = snapshot(store, &manifest_path).await?;
    let manifest: Manifest = serde_json::from_slice(&before.bytes).context("decoding manifest")?;
    anyhow::ensure!(
        manifest.table == table,
        "manifest table does not match requested prefix"
    );
    let mut report = Report {
        table: table.into(),
        ..Default::default()
    };
    let mut live = BTreeMap::new();
    let table_prefix = format!("{table}/");
    for file in &manifest.files {
        if !file
            .path
            .starts_with(&format!("{table}/{}/", file.tier.as_str()))
            || !file.path.ends_with(".parquet")
        {
            report.invalid_descriptor.record(&file.path);
        }
        if live.insert(file.path.as_str(), file.bytes).is_some() {
            report.duplicate_live.record(&file.path);
        }
    }
    let mut retired: BTreeSet<_> = manifest.retired.iter().map(|f| f.path.as_str()).collect();
    for path in &retired {
        if live.contains_key(path) {
            report.live_and_retired.record(path);
        }
    }
    let mut objects = store.list(Some(&prefix));
    while let Some(object) = objects.try_next().await.context("listing table objects")? {
        let path = object.location.as_ref();
        let is_retired = retired.remove(path);
        if is_retired {
            report.retired_present += 1;
        }
        if let Some(expected) = live.remove(path) {
            report.live_files += 1;
            report.live_bytes += object.size;
            if expected != object.size {
                report.size_mismatch.record(&format!(
                    "{path} (expected {expected}, found {})",
                    object.size
                ));
            }
        } else if !is_retired
            && !matches!(
                path.strip_prefix(&table_prefix),
                Some(
                    "_metadata/manifest.json"
                        | "_metadata/trigrams.json"
                        | "_metadata/alerts.json"
                        | "_audit/query-history.json"
                )
            )
        {
            report.unreferenced.record(path);
        }
    }
    for path in live.keys() {
        report.missing_live.record(path);
    }
    // Deletion precedes tombstone cleanup; a restart can legitimately observe
    // a retired path whose object has already been removed.
    report.retired_absent = retired.len();
    check_stable(&before, &snapshot(store, &manifest_path).await?)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn inventories_live_retired_and_unreferenced_objects_read_only() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let path = Path::from("logs/_metadata/manifest.json");
        let mut manifest = serde_json::json!({"table":"logs","files":[],"retired":[
            {"path":"logs/hot/absent-old.parquet","retired_at_ms":1},
            {"path":"logs/hot/pending.parquet","retired_at_ms":2}
        ]});
        for (name, size) in [("good", 1), ("missing", 1), ("size", 2)] {
            manifest["files"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "path":format!("logs/hot/{name}.parquet"),"bytes":size,"rows":1,
                    "min_ts":0,"max_ts":1,"tier":"hot"
                }));
        }
        let catalog = Bytes::from(serde_json::to_vec(&manifest).unwrap());
        store.put(&path, catalog.clone().into()).await.unwrap();
        for key in [
            "logs/hot/good.parquet",
            "logs/hot/size.parquet",
            "logs/hot/pending.parquet",
            "logs/hot/staged.parquet",
            "logs/_audit/query-history.json",
            "logs2/hot/outside.parquet",
        ] {
            store
                .put(&Path::from(key), Bytes::from_static(b"x").into())
                .await
                .unwrap();
        }
        let r = inspect(&store, "logs").await.unwrap();
        assert!(!r.clean());
        assert_eq!(
            (
                r.live_files,
                r.live_bytes,
                r.retired_present,
                r.retired_absent
            ),
            (2, 2, 1, 1)
        );
        assert_eq!(r.missing_live.examples, ["logs/hot/missing.parquet"]);
        assert_eq!(r.size_mismatch.count, 1);
        assert_eq!(r.unreferenced.examples, ["logs/hot/staged.parquet"]);
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            catalog
        );
        store
            .head(&Path::from("logs/hot/staged.parquet"))
            .await
            .unwrap();
    }

    #[test]
    fn appends_in_the_same_compaction_generation_invalidate_inventory() {
        let snapshot = |bytes| Snapshot {
            version: None,
            etag: None,
            bytes: Bytes::from_static(bytes),
        };
        assert!(check_stable(&snapshot(b"files-a"), &snapshot(b"files-b")).is_err());
    }
}
