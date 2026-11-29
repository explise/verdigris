// Each example file is 8 MiB and contains one service and severity.
const files = [
  ['checkout', 'ERROR', 'Payment provider timed out'],
  ['gateway', 'INFO', 'Request accepted'],
  ['worker', 'INFO', 'Job completed'],
  ['checkout', 'INFO', 'Cart validated'],
  ['gateway', 'WARN', 'Retry scheduled'],
  ['worker', 'INFO', 'Queue drained'],
  ['checkout', 'ERROR', 'Payment authorization expired'],
  ['gateway', 'INFO', 'Response sent'],
  ['worker', 'WARN', 'Lease extended'],
  ['checkout', 'INFO', 'Order persisted'],
  ['gateway', 'INFO', 'Connection opened'],
  ['worker', 'INFO', 'Batch committed'],
];
const queries = [
  'SELECT * FROM logs',
  "SELECT * FROM logs\nWHERE service = 'checkout'",
  "SELECT * FROM logs\nWHERE service = 'checkout' AND level = 'ERROR'",
];
const reduced = matchMedia('(prefers-reduced-motion: reduce)');
const controls = document.querySelector('.filters');
const buttons = [...controls.querySelectorAll('button')];
const playback = document.querySelector('.playback');
const map = document.querySelector('.file-map');
const list = document.querySelector('#event-list');
const segments = files.map(() => map.appendChild(document.createElement('i')));
let stage = 0;
let playing = !reduced.matches;
let visible = false;
let timer;
controls.hidden = playback.hidden = false;

function render(index) {
  stage = index;
  buttons.forEach((button, i) => button.setAttribute('aria-pressed', String(i === index)));
  const matches = files.filter(([service, level], i) => {
    const selected = (index === 0 || service === 'checkout') && (index < 2 || level === 'ERROR');
    segments[i].classList.toggle('selected', selected);
    return selected;
  });
  document.querySelector('#statement').textContent = queries[index];
  document.querySelector('#scan').textContent = matches.length * 8 + ' MiB';
  document.querySelector('#file-count').textContent = matches.length + ' of 12 files';
  list.replaceChildren(...matches.slice(0, 3).map(([service, level, message]) => {
    const row = document.createElement('div');
    row.className = 'event';
    for (const value of [level, service, message]) {
      const field = document.createElement('span');
      field.textContent = value;
      row.append(field);
    }
    row.dataset.level = level;
    return row;
  }));
}

function schedule() {
  clearTimeout(timer);
  playback.textContent = playing ? 'Pause walkthrough' : 'Play walkthrough';
  if (playing && visible && !document.hidden) {
    timer = setTimeout(() => {
      if (stage === buttons.length - 1) playing = false;
      else render(stage + 1);
      schedule();
    }, 3200);
  }
}
buttons.forEach((button, i) => button.addEventListener('click', () => {
  playing = false;
  render(i);
  schedule();
}));
playback.addEventListener('click', () => {
  playing = !playing;
  if (playing && stage === buttons.length - 1) render(0);
  schedule();
});
new IntersectionObserver(([entry]) => {
  visible = entry.isIntersecting;
  schedule();
}, {threshold: .35}).observe(document.querySelector('.instrument'));
document.addEventListener('visibilitychange', schedule);
render(0);
schedule();

// A short sweep passes through a field of event traces, then settles.
const canvas = document.querySelector('.signal canvas');
const ctx = canvas.getContext('2d');
let frame;
function drawSignal() {
  cancelAnimationFrame(frame);
  if (!ctx) return;
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  const scale = Math.min(devicePixelRatio, 1.5);
  canvas.width = Math.round(width * scale);
  canvas.height = Math.round(height * scale);
  ctx.scale(scale, scale);
  const start = performance.now();
  function draw(now) {
    const t = reduced.matches ? 1 : Math.min((now - start) / 4600, 1);
    ctx.clearRect(0, 0, width, height);
    const color = ctx.createLinearGradient(0, 0, width, 0);
    color.addColorStop(0, 'rgba(62,120,111,0)');
    color.addColorStop(.30, '#336958');
    color.addColorStop(.64, '#a5f1bb');
    color.addColorStop(.83, '#f1c491');
    color.addColorStop(1, '#b76d45');
    ctx.strokeStyle = color;
    for (let line = 0; line < 62; line++) {
      const depth = line / 61;
      ctx.globalAlpha = .32 + depth * .53;
      ctx.beginPath();
      for (let step = 0; step <= 170; step++) {
        const x = step / 170;
        const crest = x - .60 - depth * .16;
        const peak = Math.exp(-crest * crest * 58);
        const ripple = Math.sin(13 * x - depth * 4 - t * 3.2);
        const echo = Math.sin(x * 30 + depth * 6 - t * 2);
        const y = .41 + depth * .46 - peak * (.31 + .19 * ripple) + echo * peak * .055 + .035 * Math.sin(x * 11 + depth * 5);
        if (step === 0) ctx.moveTo(0, y * height);
        else ctx.lineTo(x * width, y * height);
      }
      ctx.stroke();
    }
    if (t < 1) frame = requestAnimationFrame(draw);
  }
  draw(start);
}
new ResizeObserver(drawSignal).observe(canvas);
reduced.addEventListener('change', () => {
  if (reduced.matches) playing = false;
  schedule();
  drawSignal();
});
