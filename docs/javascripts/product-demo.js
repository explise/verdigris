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

reduced.addEventListener('change', () => {
  if (reduced.matches) playing = false;
  schedule();
});

// Keep the same SVG records through all four scenes. Chapter centers are the
// keyframes, so scrolling backwards retraces the same path.
const story = document.querySelector('.log-story');
const chapters = [...story.querySelectorAll('.chapter')];
const records = [...story.querySelectorAll('.log-record')];
const objects = [...story.querySelectorAll('.parquet-object')];
const bucket = [...story.querySelectorAll('#vessel-back, #vessel-front')];
const resultFrame = story.querySelector('#result-frame');
const mobileStory = matchMedia('(max-width:740px)');
const clamp = value => Math.max(0, Math.min(1, value));
const mix = (from, to, progress) => from + (to - from) * progress;
function ease(value) {
  const t = clamp(value);
  return t * t * (3 - 2 * t);
}
function pose(node, x, y, scale, opacity) {
  node.setAttribute('transform', 'translate(' + x + ' ' + y + ') scale(' + scale + ')');
  node.style.opacity = opacity;
}
const openedAt = performance.now();
let requested = false;
function paintStory(now) {
  requested = false;
  const first = chapters[0].getBoundingClientRect();
  const last = chapters[3].getBoundingClientRect();
  if (last.bottom < 0 || first.top > innerHeight) return;
  const focalY = innerHeight * (mobileStory.matches ? .70 : .45);
  const centers = chapters.map(chapter => {
    const rect = chapter.getBoundingClientRect();
    return rect.top + rect.height / 2;
  });
  let progress = 0;
  for (let i = 0; i < centers.length - 1; i++) {
    progress += clamp((focalY - centers[i]) / (centers[i + 1] - centers[i]));
  }
  if (reduced.matches) progress = Math.round(progress);
  const opening = reduced.matches ? 1 : ease((now - openedAt) / 1000);
  const merge = ease(progress);
  const deposit = ease(progress - 1);
  const query = ease(progress - 2);
  objects.forEach((object, i) => {
    const x = mix(i === 0 ? 216 : 424, 320, deposit);
    pose(object, x, mix(245, 385, deposit), mix(1, .4, deposit),
      ease((progress - .45) / .45) * (1 - ease((deposit - .64) / .35)));
  });
  bucket.forEach(node => pose(node, 0, 0, 1, ease((progress - 1.03) / .37) * (1 - query)));
  resultFrame.style.opacity = ease((query - .15) / .5);
  let resultIndex = 0;
  records.forEach(record => {
    const error = record.dataset.level === 'ERROR';
    const startX = mix(190, Number(record.dataset.x), opening);
    const startY = mix(220, Number(record.dataset.y), opening);
    const targetX = error ? 216 : 424;
    let x = mix(startX, targetX - 24, merge);
    let y = mix(startY, 245, merge);
    let scale = mix(1, .18, merge);
    let opacity = (1 - ease((merge - .62) / .38)) * mix(.2, 1, opening);
    if (progress >= 2 && error) {
      x = mix(304, 82, query);
      y = mix(370, 236 + resultIndex * 58, query);
      scale = mix(.15, 1, query);
      opacity = query;
      resultIndex++;
    }
    pose(record, x, y, scale, opacity);
  });
  if (opening < 1) requestStory();
}
function requestStory() {
  if (!requested) {
    requested = true;
    requestAnimationFrame(paintStory);
  }
}
addEventListener('scroll', requestStory, {passive: true});
new ResizeObserver(requestStory).observe(story);
reduced.addEventListener('change', requestStory);
requestStory();
