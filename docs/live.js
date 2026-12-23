import { Cluster, sabotage } from './raft.js';

const $ = (id) => document.getElementById(id), SPEEDS = [0.25, 0.5, 1, 2, 6], PER_SECOND = 24, SHOWN = 30;
const TERMS = ['#1b5fd9', '#0b7a4b', '#b85c00', '#7a3fb0', '#0f7f8c', '#a82e6a'];
const DOTS = { append: '#6fa8ff', appendReply: '#8d97a6', vote: '#ffd640', voteReply: '#ffd640' };
const c = new Cluster({ seed: Date.now() });
const spots = c.nodes.map((_, i) => { const a = -Math.PI / 2 + i * 2 * Math.PI / 5; return [380 + 225 * Math.cos(a), 212 + 150 * Math.sin(a)]; });
let chaos = false, downSince = null, recovery = null, writes = 0;

const svg = $('cluster'), links = [], servers = [];
const make = (tag, attributes, parent) => { const n = document.createElementNS('http://www.w3.org/2000/svg', tag); for (const k in attributes) n.setAttribute(k, attributes[k]); parent.append(n); return n; };
const press = (node, act) => { node.addEventListener('click', act); node.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); act(); } }); };
for (let a = 0; a < 5; a++) for (let b = a + 1; b < 5; b++) {
  const g = make('g', { class: 'link', tabindex: 0, role: 'button', 'aria-label': `Wire between server ${a + 1} and server ${b + 1}` }, svg), at = { x1: spots[a][0], y1: spots[a][1], x2: spots[b][0], y2: spots[b][1] };
  make('line', { class: 'hit', ...at }, g); make('line', { class: 'wire', ...at }, g);
  press(g, () => { c.cut(a, b); show(); });
  links.push({ g, a, b });
}
const dots = make('g', { class: 'dot' }, svg);
spots.forEach(([x, y], i) => {
  const g = make('g', { class: 'server', tabindex: 0, role: 'button', transform: `translate(${x} ${y})` }, svg);
  make('circle', { r: 42 }, g); const name = make('text', { y: -1 }, g), role = make('text', { y: 17 }, g);
  press(g, () => { if (c.up[i]) c.crash(i); else c.restart(i); show(); });
  servers.push({ g, name, role });
});
const rows = c.nodes.map((_, i) => {
  const row = document.createElement('div'); row.className = 'log';
  const name = document.createElement('span'); name.textContent = `Server ${i + 1}`;
  const cells = document.createElement('div'); for (let k = 0; k < SHOWN; k++) cells.append(document.createElement('i'));
  row.append(name, cells); $('logs').append(row); return row;
});

// The leader can only confirm writes while most servers can reach it.
function reach(leader) { return c.nodes.filter((n, i) => c.up[i] && (i === leader.id || !c.isCut(i, leader.id))).length; }

function show() {
  const leader = c.leader(), up = c.up.filter(Boolean).length;
  links.forEach(({ g, a, b }) => g.classList.toggle('cut', c.isCut(a, b)));
  servers.forEach(({ g, name, role }, i) => {
    const n = c.nodes[i], state = !c.up[i] ? 'down' : n.role;
    g.setAttribute('class', `server ${state}`); g.setAttribute('aria-label', `Server ${i + 1}, ${state}`);
    name.textContent = i + 1; role.textContent = { down: 'crashed', leader: 'leader', candidate: 'asking', follower: 'following' }[state];
  });
  const end = Math.max(SHOWN, ...c.nodes.map((n) => n.last)), from = end - SHOWN;
  rows.forEach((row, r) => {
    const n = c.nodes[r];
    row.classList.toggle('down', !c.up[r]);
    [...row.lastChild.children].forEach((cell, k) => {
      const index = from + k + 1, there = index <= n.last;
      cell.className = !there ? 'none' : c.lost.has(index) ? 'lost' : index > n.commit ? 'wait' : '';
      if (there) cell.style.setProperty('--c', TERMS[n.termAt(index) % TERMS.length]);
    });
  });
  $('n-ok').textContent = c.confirmed.length; $('n-lost').textContent = c.lost.size; $('n-elect').textContent = c.elections;
  $('lost-box').className = c.lost.size ? 'bad-news' : '';
  $('n-time').textContent = recovery === null ? '–' : `${(recovery / PER_SECOND).toFixed(1)} s`;
  $('status').textContent = c.lost.size ? `${c.lost.size} confirmed ${c.lost.size === 1 ? 'write was' : 'writes were'} erased. The voting rule exists to stop this.`
    : up < 3 ? `Only ${up} of 5 servers are running. Writes wait until 3 are back.`
      : !leader ? 'No leader. The servers are about to hold an election.'
        : reach(leader) < 3 ? `Server ${leader.id + 1} is cut off from most servers, so its writes wait.`
          : `Server ${leader.id + 1} is in charge. Writes are being confirmed.`;
}

function step() {
  if (c.time % 12 === 0 && c.write(writes + 1)) writes += 1;
  if (chaos && c.time % 55 === 0) sabotage(c);
  const before = c.elections;
  c.tick();
  const leader = c.leader();
  if (!leader && downSince === null) downSince = c.time;
  if (leader && c.elections > before && downSince !== null) recovery = c.time - downSince;
  if (leader) downSince = null;
}
let last = performance.now(), owed = 0;
function frame(now) {
  owed += Math.min(0.1, (now - last) / 1000) * PER_SECOND * SPEEDS[+$('speed').value]; last = now;
  let moved = false;
  while (owed >= 1) { step(); owed -= 1; moved = true; }
  const t = c.time + owed;
  dots.replaceChildren();
  for (const m of c.wire) {
    const part = Math.min(1, (t - m.sent) / (m.at - m.sent)), blocked = m.lost || c.isCut(m.from, m.to);
    if (blocked && part > 0.5) continue;
    const [x1, y1] = spots[m.from], [x2, y2] = spots[m.to];
    make('circle', { cx: x1 + (x2 - x1) * part, cy: y1 + (y2 - y1) * part, r: m.type === 'append' && m.entries.length ? 7 : 4.5, fill: blocked ? '#ff5a4a' : DOTS[m.type] }, dots);
  }
  if (moved) show();
  requestAnimationFrame(frame);
}

$('kill').addEventListener('click', () => { const l = c.leader(); if (l) c.crash(l.id); show(); });
$('split').addEventListener('click', () => { const l = c.leader(), a = l ? l.id : 0; c.split([a, (a + 1) % 5]); show(); });
$('heal').addEventListener('click', () => { c.heal(); show(); });
$('chaos').addEventListener('click', () => { chaos = !chaos; $('chaos').setAttribute('aria-pressed', String(chaos)); $('chaos').textContent = chaos ? 'Stop the sabotage' : 'Start random sabotage'; if (!chaos) c.heal(); });
$('loss').addEventListener('input', () => { c.loss = $('loss').value / 100; $('o-loss').textContent = `${$('loss').value}%`; });
$('speed').addEventListener('input', () => { $('o-speed').textContent = `${SPEEDS[+$('speed').value]}×`; });
$('rule').addEventListener('change', () => { c.options.voteForAnyone = !$('rule').checked; });
while (!c.leader()) c.tick();
for (let i = 0; i < 150; i++) step();
recovery = null; show();
requestAnimationFrame(frame);
