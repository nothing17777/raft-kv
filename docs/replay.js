'use strict';
// Draws a trace recorded by the simulator. Trace format: see World::trace_json in src/sim.cpp.

const ROLES = ['follower', 'candidate', 'leader'];
const TYPES = ['vote', 'reply', 'append', 'reply', 'snapshot']; // MsgType order in raft.h
const SVG = 'http://www.w3.org/2000/svg';
const COLUMNS = 16; // how many log positions the table shows
const $ = (id) => document.getElementById(id);

let trace = null;
let states = [];   // states[t][node] = [role, term, commit, snapIndex, vote, log] or null
let sides = [];    // sides[t][node] = partition side
let now = 0;       // fractional ticks while playing
let playing = false;
let lastFrame = null;

function load(data) {
  trace = data;
  const node = new Array(data.nodes).fill(null);
  let side = new Array(data.nodes).fill(0);
  states = [];
  sides = [];
  // The trace stores only changes, so build the full state at every tick once.
  for (const frame of data.frames) {
    for (const [id, value] of Object.entries(frame.n)) node[Number(id)] = value;
    if (frame.p) side = frame.p;
    states.push(node.slice());
    sides.push(side);
  }
  $('time').max = data.frames.length - 1;
  $('meta').textContent = `Seed ${data.seed}: ${data.nodes} nodes, ${data.frames.length} ticks, ` +
    `${data.messages.length} messages. ` +
    (data.violation ? `Safety check failed: ${data.violation}` : 'All safety checks passed.');
  seek(Math.min(330, trace.frames.length - 1));
}

function svg(name, attributes, text) {
  const element = document.createElementNS(SVG, name);
  for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value);
  if (text !== undefined) element.textContent = text;
  return element;
}

function position(i) {
  const angle = -Math.PI / 2 + (2 * Math.PI * i) / trace.nodes;
  return [180 + 125 * Math.cos(angle), 175 + 125 * Math.sin(angle)];
}

function drawCluster(tick) {
  const parts = [];
  for (let a = 0; a < trace.nodes; a++) {
    for (let b = a + 1; b < trace.nodes; b++) {
      const [x1, y1] = position(a);
      const [x2, y2] = position(b);
      const cut = sides[tick][a] !== sides[tick][b];
      parts.push(svg('line', { x1, y1, x2, y2, class: cut ? 'link cut' : 'link' }));
    }
  }
  for (const [sent, arrives, from, to, type, entries, lost] of trace.messages) {
    if (sent > now || arrives <= now) continue;
    const progress = (now - sent) / (arrives - sent);
    if (lost && progress > 0.55) continue; // a lost message disappears half way
    const [x1, y1] = position(from);
    const [x2, y2] = position(to);
    // Start and end at the rim of the node circles, offset sideways so both directions show.
    const length = Math.hypot(x2 - x1, y2 - y1);
    const reach = (30 + progress * (length - 60)) / length;
    parts.push(svg('circle', {
      cx: x1 + (x2 - x1) * reach - ((y2 - y1) / length) * 5,
      cy: y1 + (y2 - y1) * reach + ((x2 - x1) / length) * 5,
      r: entries > 0 || type === 4 ? 6 : 4,
      class: `packet ${lost ? 'lost' : TYPES[type]}`,
    }));
  }
  states[tick].forEach((state, i) => {
    const [x, y] = position(i);
    const role = state ? ROLES[state[0]] : 'crashed';
    const group = svg('g', { class: `node ${role}`, transform: `translate(${x} ${y})` });
    group.append(
      svg('circle', { r: 30 }),
      svg('text', { y: -4, class: 'name' }, `n${i}`),
      svg('text', { y: 12 }, state ? `term ${state[1]}` : 'down'),
      svg('text', { y: 46 }, state ? role : ''),
    );
    parts.push(group);
  });
  $('cluster').replaceChildren(...parts);
}

function element(name, className, text) {
  const node = document.createElement(name);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function drawLogs(tick) {
  const last = Math.max(1, ...states[tick].map((s) => (s ? s[3] + s[5].length : 0)));
  const first = Math.max(1, last - COLUMNS + 1);
  const header = element('tr');
  header.append(element('th', '', 'node'), element('th', '', 'snapshot'));
  for (let i = first; i <= first + COLUMNS - 1; i++) header.append(element('th', '', String(i)));
  const rows = [header];
  states[tick].forEach((state, n) => {
    const row = element('tr');
    row.append(element('th', '', `n${n}`));
    if (!state) {
      row.append(element('th', '', 'crashed'));
      rows.push(row);
      return;
    }
    const [, , commit, snap, , log] = state;
    row.append(element('td', 'compacted', snap ? `1\u2013${snap}` : ''));
    for (let i = first; i <= first + COLUMNS - 1; i++) {
      const cell = element('td');
      const entry = i > snap ? log[i - snap - 1] : undefined;
      if (entry) {
        const [term, command] = entry;
        const button = element('button', i <= commit ? 'cell committed' : 'cell', String(term));
        button.style.setProperty('--hue', String((term * 67) % 360));
        const description = `n${n}, index ${i}, term ${term}: ${command} ` +
          `(${i <= commit ? 'committed' : 'not committed'})`;
        button.title = description;
        button.addEventListener('click', () => { $('detail').textContent = description; });
        cell.append(button);
      } else if (i <= snap) {
        cell.append(element('span', 'compacted', '\u00b7'));
      }
      row.append(cell);
    }
    rows.push(row);
  });
  $('logs').replaceChildren(...rows);
}

function drawEvents(tick) {
  const items = [];
  for (let t = tick; t >= 0 && items.length < 11; t--) {
    for (const text of (trace.frames[t].e || []).slice().reverse()) {
      const item = element('li', text.startsWith('client') ? 'client' : '');
      item.append(element('b', '', String(t)), document.createTextNode(text));
      items.push(item);
    }
  }
  $('events').replaceChildren(...items.slice(0, 11));
}

let drawnTick = -1;

function render() {
  const tick = Math.floor(now);
  drawCluster(tick); // messages move between ticks, so redraw every time
  if (tick === drawnTick) return;
  drawnTick = tick;
  drawLogs(tick);
  drawEvents(tick);
  $('time').value = tick;
  $('clock').textContent = `tick ${tick}`;
}

function seek(tick) {
  now = Math.min(Math.max(tick, 0), trace.frames.length - 1);
  drawnTick = -1;
  render();
}

function setPlaying(value) {
  playing = value;
  lastFrame = null;
  $('play').textContent = playing ? 'Pause' : 'Play';
  if (playing) requestAnimationFrame(animate);
}

function animate(time) {
  if (!playing) return;
  if (lastFrame !== null) now += ((time - lastFrame) / 1000) * Number($('speed').value);
  lastFrame = time;
  if (now >= trace.frames.length - 1) {
    now = trace.frames.length - 1;
    setPlaying(false);
  } else {
    requestAnimationFrame(animate);
  }
  render();
}

const step = (delta) => { if (trace) { setPlaying(false); seek(Math.floor(now) + delta); } };

$('play').addEventListener('click', () => {
  if (!trace) return;
  if (!playing && now >= trace.frames.length - 1) seek(0);
  setPlaying(!playing);
});
$('back').addEventListener('click', () => step(-1));
$('forward').addEventListener('click', () => step(1));
$('next').addEventListener('click', () => {
  if (!trace) return;
  const later = trace.frames.findIndex((frame, t) =>
    t > Math.floor(now) && (frame.e || []).some((text) => !text.startsWith('client')));
  setPlaying(false);
  seek(later < 0 ? trace.frames.length - 1 : later);
});
$('time').addEventListener('input', (event) => { if (trace) { setPlaying(false); seek(Number(event.target.value)); } });
$('file').addEventListener('change', async (event) => {
  const [file] = event.target.files;
  if (!file) return;
  setPlaying(false);
  try {
    load(JSON.parse(await file.text()));
  } catch (error) {
    $('meta').textContent = `Could not read that file: ${error.message}`;
  }
});

fetch('trace.json') // relative, so the page also works under a sub-path
  .then((response) => {
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return response.json();
  })
  .then(load)
  .catch((error) => {
    $('meta').textContent = `Could not load trace.json (${error.message}). Serve this folder over HTTP, ` +
      'or pick the file below.';
  });
