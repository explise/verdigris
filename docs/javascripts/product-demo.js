const controls = document.querySelector(".controls");
const buttons = [...controls.querySelectorAll("[data-stage]")];
const panels = buttons.map(button => document.getElementById(button.getAttribute("aria-controls")));
const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
const activeAnimations = new Set();
const walkthroughTimeScale = 2.3;
let activeStage = 0;

function track(animation, marker) {
  activeAnimations.add(animation);
  const cleanUp = () => {
    activeAnimations.delete(animation);
    marker?.remove();
  };
  animation.onfinish = cleanUp;
  animation.oncancel = cleanUp;
}

function stopMotion() {
  for (const animation of activeAnimations) animation.cancel();
}

function travel(canvas, points, { duration, delay = 0, kind = "event", color = "sage" }) {
  const { left, top } = canvas.getBoundingClientRect();
  const marker = document.createElement("i");
  marker.className = "flow-marker";
  marker.dataset.kind = kind;
  marker.dataset.color = color;
  marker.setAttribute("aria-hidden", "true");
  canvas.append(marker);
  const keyframes = points.map(([x, y]) => ({
    transform: `translate(${x - left}px, ${y - top}px) translate(-50%, -50%)`,
    opacity: 1
  }));
  const first = { ...keyframes[0], opacity: 0 };
  const last = { ...keyframes.at(-1), opacity: 0 };
  track(marker.animate([first, ...keyframes, last], {
    duration: duration * walkthroughTimeScale,
    delay: delay * walkthroughTimeScale,
    easing: "linear"
  }), marker);
}

function highlight(canvas, element, delay) {
  const frame = canvas.getBoundingClientRect();
  const target = element.getBoundingClientRect();
  const glow = document.createElement("i");
  glow.className = "flow-highlight";
  glow.setAttribute("aria-hidden", "true");
  Object.assign(glow.style, {
    left: `${target.left - frame.left}px`,
    top: `${target.top - frame.top}px`,
    width: `${target.width}px`,
    height: `${target.height}px`
  });
  canvas.append(glow);
  track(glow.animate(
    [{ opacity: 0 }, { opacity: 1, offset: .24 }, { opacity: 0 }],
    { duration: 440 * walkthroughTimeScale, delay: delay * walkthroughTimeScale, easing: "cubic-bezier(0.23, 1, 0.32, 1)" }
  ), glow);
}

function playIngest(panel, canvas) {
  const connector = panel.querySelector(".join-lines").getBoundingClientRect();
  const midY = connector.top + connector.height / 2;
  const junction = connector.left + connector.width * .64;
  const colors = ["sage", "red", "amber"];
  panel.querySelectorAll(".collector-stack li").forEach((source, i) => {
    const box = source.getBoundingClientRect();
    const y = box.top + box.height / 2;
    travel(canvas, [[box.right, y], [junction, y], [junction, midY], [connector.right, midY]],
      { duration: 710, delay: 85 * i, color: colors[i] });
  });
  highlight(canvas, panel.querySelector(".ingest-node"), 740);
}

function playStore(panel, canvas) {
  const writer = panel.querySelector(".writer-node");
  const output = writer.getBoundingClientRect();
  const file = panel.querySelector(".bucket-node li");
  const target = file.getBoundingClientRect();
  const y = output.top + output.height / 2;
  const landingY = target.top + target.height / 2;
  const joinX = output.right + (target.left - output.right) / 2;
  for (const [index, offset] of [-10, 0, 10].entries()) {
    travel(canvas, [[output.right - 3, y + offset], [joinX, y]],
      { duration: 390, delay: index * 55, color: "red" });
  }
  travel(canvas, [[joinX, y], [joinX, landingY], [target.left + 12, landingY]],
    { duration: 690, delay: 400, kind: "file" });
  highlight(canvas, file, 1030);
  highlight(canvas, panel.querySelector(".bucket-node li:last-child"), 1180);
}

function playQuery(panel, canvas) {
  const [store, engine, client] = [...panel.querySelectorAll(".query-route li")]
    .map(node => node.getBoundingClientRect());
  const y = store.bottom + 5;
  const origin = [store.left + store.width / 2, y];
  const executor = [engine.left + engine.width / 2, y];
  const recipient = [client.right - 10, y];
  travel(canvas, [origin, executor], { duration: 580, kind: "file" });
  panel.querySelectorAll(".result-node tbody tr").forEach((row, i) => {
    const box = row.getBoundingClientRect();
    const rowY = box.top + box.height / 2;
    travel(canvas, [executor, recipient, [recipient[0], rowY]],
      { duration: 770, delay: 510 + 125 * i, color: "red" });
    highlight(canvas, row, 1210 + 125 * i);
  });
}

const sequences = [playIngest, playStore, playQuery];
function playMotion() {
  stopMotion();
  if (reducedMotion.matches || typeof Element.prototype.animate !== "function") return;
  const panel = panels[activeStage];
  sequences[activeStage](panel, panel.querySelector(".figure-canvas"));
}

function selectStage(index) {
  stopMotion();
  activeStage = index;
  buttons.forEach((button, i) => {
    const selected = i === index;
    button.setAttribute("aria-pressed", String(selected));
    panels[i].hidden = !selected;
  });
}

buttons.forEach((button, i) => {
  button.addEventListener("click", event => {
    selectStage(i);
    if (event.detail > 0) playMotion();
  });
});
document.querySelector(".find-error").addEventListener("click", event => {
  selectStage(2);
  if (event.detail > 0) playMotion();
});

selectStage(0);
controls.hidden = false;

reducedMotion.addEventListener("change", stopMotion);
addEventListener("resize", stopMotion);

const firstView = new IntersectionObserver(([entry]) => {
  if (!entry.isIntersecting) return;
  firstView.disconnect();
  if (activeStage === 0 && activeAnimations.size === 0) playMotion();
}, { threshold: .65 });
firstView.observe(panels[0]);
