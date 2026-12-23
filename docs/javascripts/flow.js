const skip = document.querySelector(".md-skip");
if (skip) skip.href = "#verdigris";

// Use one value per bar for both the chart and the accessible readout.
const series = document.querySelector(".series");
const bars = series.querySelectorAll(".plot i");
const request = series.querySelector("input");
const reading = series.querySelector(".reading");
function inspect() {
  const index = Number(request.value) - 1;
  const ms = Number(bars[index].style.getPropertyValue("--ms")).toFixed(2);
  const label = "Request " + (index + 1) + " · " + ms + " ms";
  reading.textContent = label;
  request.setAttribute("aria-valuetext", label);
  series.style.setProperty("--position", (index + .5) / bars.length * 100 + "%");
  series.querySelector(".selected")?.classList.remove("selected");
  bars[index].classList.add("selected");
}
request.addEventListener("input", inspect);
request.addEventListener("pointermove", event => {
  if (event.pointerType !== "mouse" || event.buttons) return;
  request.value = 1 + Math.floor(event.offsetX / request.clientWidth * bars.length);
  inspect();
});
inspect();
request.hidden = false;

// One hour, twelve five-minute files of equal size. Real estimates use the
// manifest and /v1/query/estimate. Rates follow the examples in cost.md.
const calculator = document.querySelector(".calculator");
const size = calculator.querySelector("input");
const files = Array.from({ length: 12 }, () => {
  const file = document.createElement("span");
  calculator.querySelector(".file-strip").append(file);
  return file;
});
function updateEstimate() {
  const tier = calculator.querySelector('[data-rate][aria-pressed="true"]');
  const interval = calculator.querySelector('[data-minutes][aria-pressed="true"]');
  const count = Number(interval.dataset.minutes) / 5;
  const gib = Number(size.value);
  const label = gib.toLocaleString("en-US") + " GiB";
  const total = (count * gib).toLocaleString("en-US");
  size.setAttribute("aria-valuetext", label);
  calculator.querySelector("label output").textContent = label;
  files.forEach((file, index) => file.classList.toggle("read", index >= files.length - count));
  calculator.querySelector(".pruning output").textContent =
    count + " of 12 files read · " + total + " GiB scanned";
  calculator.querySelector(".estimate-total span").textContent = tier.dataset.storage;
  calculator.querySelector(".estimate-total output").textContent =
    "$" + (count * gib * Number(tier.dataset.rate)).toFixed(2);
}
calculator.querySelectorAll('[role="group"]').forEach(group => {
  const buttons = group.querySelectorAll("button");
  buttons.forEach(button => button.addEventListener("click", () => {
    buttons.forEach(item => item.setAttribute("aria-pressed", item === button));
    updateEstimate();
  }));
});
size.addEventListener("input", updateEstimate);
updateEstimate();
calculator.querySelectorAll("[hidden]").forEach(panel => panel.hidden = false);
