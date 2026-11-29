const buttons = [...document.querySelectorAll("[data-stage]")];
const stages = {
  ingest: {
    description: "Point your collectors at the Verdigris instance you run. It accepts HTTP or OTLP events and batches them by storage tier.",
    title: "Incoming events",
    route: ["Your collectors", "Verdigris ingest", "Incoming batch"],
    data: "14:07:01  gateway   INFO   request received\n14:07:02  checkout  ERROR  payment timeout\n14:07:05  checkout  ERROR  payment expired"
  },
  store: {
    description: "Compressed Parquet and its manifest live in your bucket. You manage access and retention through your S3 policies.",
    title: "s3://example-logs/ · illustrative layout",
    route: ["Verdigris writer", "Your S3 bucket", "Parquet + manifest"],
    data: "parquet/\n  hot/checkout.parquet    2 events\n  warm/gateway.parquet    1 event\nmanifest                 2 files"
  },
  query: {
    description: "Your Verdigris query process reads selected Parquet files from S3. The same two checkout errors come back as SQL rows.",
    title: "SELECT ts, message FROM logs WHERE level = 'ERROR'",
    route: ["Your S3 bucket", "Verdigris query", "Your client"],
    data: "14:07:02  payment timeout\n14:07:05  payment expired"
  }
};
const route = [...document.querySelectorAll(".data-route li")];
for (const button of buttons) {
  button.addEventListener("click", () => {
    const stage = stages[button.dataset.stage];
    for (const control of buttons) control.setAttribute("aria-pressed", String(control === button));
    document.querySelector("#description").textContent = stage.description;
    document.querySelector("#artifact-title").textContent = stage.title;
    document.querySelector("#data").textContent = stage.data;
    route.forEach((node, index) => { node.textContent = stage.route[index]; });
  });
}

document.querySelector(".find-error").addEventListener("click", () => {
  buttons.find(button => button.dataset.stage === "query").click();
});
