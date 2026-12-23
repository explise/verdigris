const num = (n: number, digits: number) => n.toLocaleString("en-US", { maximumFractionDigits: digits });

/** Human-readable size from (decimal) GB, scaling down to KB for small tables. */
export const fmtBytes = (gb: number) => {
  if (!gb) return "0 GB";
  if (gb >= 1000) return `${num(gb / 1000, 1)} TB`;
  if (gb >= 1) return `${num(gb, 1)} GB`;
  if (gb >= 0.001) return `${num(gb * 1000, 0)} MB`;
  return `${num(Math.max(1, gb * 1e6), 0)} KB`;
};

/** Dollars. A nonzero cost never displays as $0.00: that would read as free. */
export const usd = (n: number) =>
  n > 0 && n < 0.01
    ? "<$0.01"
    : n.toLocaleString("en-US", { style: "currency", currency: "USD" });

export const count = (n: number | string) => (typeof n === "number" ? n.toLocaleString("en-US") : n);

/** Split an ISO timestamp for display: `2026-07-04`, `12:37:23`, `.403` (UTC). */
export const splitTs = (ts: string): { date: string; time: string; ms: string } => {
  const m = /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(\.\d{1,3})?/.exec(ts ?? "");
  return m ? { date: m[1], time: m[2], ms: m[3] ?? "" } : { date: "", time: ts ?? "", ms: "" };
};

export const errorText = (e: unknown) => (e instanceof Error ? e.message : String(e));
