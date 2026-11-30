const controls = document.querySelector(".controls");
const buttons = [...controls.querySelectorAll("[data-stage]")];
const panels = buttons.map(button => document.getElementById(button.getAttribute("aria-controls")));

function selectStage(stage) {
  buttons.forEach((button, index) => {
    const selected = button.dataset.stage === stage;
    button.setAttribute("aria-pressed", String(selected));
    panels[index].hidden = !selected;
  });
}

for (const button of buttons) {
  button.addEventListener("click", () => selectStage(button.dataset.stage));
}

document.querySelector(".find-error").addEventListener("click", () => selectStage("query"));

selectStage("ingest");
controls.hidden = false;
