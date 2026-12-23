// The Raft rules from src/raft.cpp in JavaScript, so a cluster can run live in the page.
// Left out here: snapshots, linearizable reads and disk writes. A log's first entry is index 1.
export function rng(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export class Raft {
  constructor(id, nodes, random, options, saved = { term: 0, votedFor: null, log: [] }) {
    Object.assign(this, { id, nodes, random, options, term: saved.term, votedFor: saved.votedFor, log: saved.log });
    this.role = 'follower'; this.leader = null; this.commit = 0; this.out = []; this.wantSend = false;
    this.resetTimer();
  }
  get majority() { return (this.nodes >> 1) + 1; }
  get last() { return this.log.length; }
  termAt(i) { return this.log[i - 1]?.term ?? 0; }
  // What a real node keeps on disk through a crash.
  saved() { return { term: this.term, votedFor: this.votedFor, log: this.log }; }

  resetTimer() {
    this.elapsed = 0;
    this.timeout = this.options.election + Math.floor(this.random() * this.options.election);
  }
  tick() {
    this.elapsed += 1;
    if (this.role === 'leader') { if (this.elapsed >= this.options.heartbeat) { this.elapsed = 0; this.wantSend = true; } } else if (this.elapsed >= this.timeout) this.campaign();
  }
  follow(term, leader) {
    if (term > this.term) { this.term = term; this.votedFor = null; }
    if (this.role === 'leader') this.resetTimer();
    this.role = 'follower'; this.leader = leader;
  }
  campaign() {
    this.role = 'candidate'; this.leader = null; this.term += 1; this.votedFor = this.id;
    this.votes = new Set([this.id]);
    this.resetTimer();
    for (let to = 0; to < this.nodes; to++) if (to !== this.id) this.send({ type: 'vote', to, index: this.last, logTerm: this.termAt(this.last) });
  }
  lead() {
    this.role = 'leader'; this.leader = this.id; this.elapsed = 0;
    this.peers = Array.from({ length: this.nodes }, () => ({ next: this.last + 1, match: 0 }));
    // A leader may only count replicas for entries of its own term, so it starts with an empty one.
    this.append({ term: this.term, value: null });
  }
  propose(value) {
    if (this.role !== 'leader') return 0;
    this.append({ term: this.term, value });
    return this.last;
  }
  append(entry) { this.log.push(entry); if (this.role === 'leader') this.wantSend = true; }
  send(m) { this.out.push({ ...m, from: this.id, term: this.term }); }
  sendAppend(to) {
    const peer = this.peers[to], index = peer.next - 1, entries = this.log.slice(index, index + 8);
    peer.next += entries.length;
    this.send({ type: 'append', to, index, logTerm: this.termAt(index), entries, commit: this.commit });
  }

  step(m) {
    if (m.term > this.term) this.follow(m.term, null);
    if (m.term < this.term) {
      if (m.type === 'vote' || m.type === 'append') this.send({ type: m.type === 'vote' ? 'voteReply' : 'appendReply', to: m.from, ok: false, index: 0 });
      return;
    }
    if (m.type === 'vote') {
      // Never vote for a node whose log is behind ours: it could erase confirmed writes.
      const mine = this.termAt(this.last), fresh = this.options.voteForAnyone || m.logTerm > mine || (m.logTerm === mine && m.index >= this.last);
      const ok = fresh && (this.votedFor === null || this.votedFor === m.from);
      if (ok) { this.votedFor = m.from; this.resetTimer(); }
      this.send({ type: 'voteReply', to: m.from, ok });
    } else if (m.type === 'voteReply') {
      if (this.role !== 'candidate' || !m.ok) return;
      this.votes.add(m.from);
      if (this.votes.size >= this.majority) this.lead();
    } else if (m.type === 'append') this.onAppend(m);
    else this.onAppendReply(m);
  }
  onAppend(m) {
    this.follow(m.term, m.from); this.resetTimer();
    const refuse = (index, logTerm = 0) => this.send({ type: 'appendReply', to: m.from, ok: false, index, logTerm });
    if (m.index > this.last) { refuse(this.last + 1); return; }
    if (m.index && this.termAt(m.index) !== m.logTerm) {
      // Report the whole conflicting term, so the leader skips it in one round trip.
      let first = m.index;
      while (first > 1 && this.termAt(first - 1) === this.termAt(m.index)) first -= 1;
      refuse(first, this.termAt(m.index)); return;
    }
    let i = m.index;
    for (const entry of m.entries) {
      i += 1;
      if (i <= this.last) { if (this.termAt(i) === entry.term) continue; this.log.length = i - 1; }
      this.append(entry);
    }
    this.commit = Math.max(this.commit, Math.min(m.commit, i));
    this.send({ type: 'appendReply', to: m.from, ok: true, match: i });
  }
  onAppendReply(m) {
    if (this.role !== 'leader') return;
    const peer = this.peers[m.from];
    if (m.ok) {
      peer.match = Math.max(peer.match, m.match); peer.next = Math.max(peer.next, peer.match + 1);
      this.advance();
      if (peer.next <= this.last) this.sendAppend(m.from);
      return;
    }
    let next = m.index;
    if (m.logTerm) for (let i = this.last; i > 0; i--) if (this.termAt(i) === m.logTerm) { next = i + 1; break; }
    peer.next = Math.max(peer.match + 1, Math.min(next, this.last + 1));
    this.sendAppend(m.from);
  }
  advance() {
    for (let n = this.last; n > this.commit && this.termAt(n) === this.term; n--) {
      if (1 + this.peers.filter((p, id) => id !== this.id && p.match >= n).length >= this.majority) { this.commit = n; return; }
    }
  }
  take() {
    if (this.wantSend && this.role === 'leader') for (let to = 0; to < this.nodes; to++) if (to !== this.id) this.sendAppend(to);
    this.wantSend = false;
    return this.out.splice(0);
  }
}

const key = (a, b) => (a < b ? `${a}-${b}` : `${b}-${a}`);

// Five nodes, the wires between them, one client, and a referee who remembers every confirmed write.
export class Cluster {
  constructor({ nodes = 5, seed = 1, election = 34, heartbeat = 9, delay = 5, loss = 0 } = {}) {
    this.random = rng(seed); this.options = { election, heartbeat, voteForAnyone: false };
    this.delay = delay; this.loss = loss; this.time = 0;
    this.up = Array(nodes).fill(true); this.cuts = new Set(); this.wire = [];
    this.nodes = Array.from({ length: nodes }, (_, id) => new Raft(id, nodes, this.random, this.options));
    this.waiting = []; this.confirmed = []; this.lost = new Set(); this.elections = 0; this.sent = 0; this.known = 0; this.events = [];
  }
  log(text, kind = '') { this.events.unshift({ time: this.time, text, kind }); this.events.length = Math.min(this.events.length, 40); }
  leader() {
    let best = null;
    this.nodes.forEach((n, i) => { if (this.up[i] && n.role === 'leader' && (!best || n.term > best.term)) best = n; });
    return best;
  }
  crash(i) { if (this.up[i]) { this.up[i] = false; this.log(`Server ${i + 1} crashed`, 'bad'); } }
  restart(i) {
    if (this.up[i]) return;
    this.up[i] = true; this.nodes[i] = new Raft(i, this.nodes.length, this.random, this.options, this.nodes[i].saved());
    this.log(`Server ${i + 1} is back`, 'good');
  }
  cut(a, b, on = !this.cuts.has(key(a, b))) { if (on) this.cuts.add(key(a, b)); else this.cuts.delete(key(a, b)); }
  isCut(a, b) { return this.cuts.has(key(a, b)); }
  split(group) {
    this.cuts.clear();
    for (let a = 0; a < this.nodes.length; a++) for (let b = a + 1; b < this.nodes.length; b++) if (group.includes(a) !== group.includes(b)) this.cut(a, b, true);
  }
  heal() { this.cuts.clear(); this.nodes.forEach((_, i) => this.restart(i)); }
  write(value) {
    const leader = this.leader();
    if (!leader) return false;
    this.waiting.push({ value, index: leader.propose(value), term: leader.term, node: leader.id });
    this.sent += 1;
    return true;
  }

  tick() {
    this.time += 1;
    const landed = this.wire.filter((m) => m.at <= this.time);
    this.wire = this.wire.filter((m) => m.at > this.time);
    for (const m of landed) if (!m.lost && this.up[m.to] && !this.isCut(m.from, m.to)) this.nodes[m.to].step(m);
    this.nodes.forEach((node, i) => {
      if (!this.up[i]) return;
      node.tick();
      for (const m of node.take()) this.wire.push({ ...m, sent: this.time, at: this.time + this.delay + Math.floor(this.random() * this.delay), lost: this.random() < this.loss });
      if (node.role === 'leader' && node.term > this.known) { this.known = node.term; this.elections += 1; this.log(`Server ${i + 1} won the election for term ${node.term}`, 'lead'); }
    });
    this.referee();
  }
  referee() {
    this.waiting = this.waiting.filter((w) => {
      const node = this.nodes[w.node];
      if (node.last < w.index || node.termAt(w.index) !== w.term) return false; // replaced before it was confirmed
      if (!this.up[w.node] || node.commit < w.index) return true;
      this.confirmed.push(w);
      return false;
    });
    // A confirmed write is lost once any live server has committed something else in its place.
    for (const w of this.confirmed) {
      if (this.lost.has(w.index)) continue;
      if (this.nodes.some((n) => n.commit >= w.index && n.termAt(w.index) !== w.term)) { this.lost.add(w.index); this.log(`Confirmed write ${w.value} was erased`, 'bad'); }
    }
  }
}

// One random act of sabotage.
export function sabotage(cluster) {
  const r = cluster.random, n = cluster.nodes.length, down = cluster.up.map((u, i) => (u ? -1 : i)).filter((i) => i >= 0), roll = r(), leader = cluster.leader();
  if (down.length && (down.length >= 2 || roll < 0.35)) cluster.restart(down[Math.floor(r() * down.length)]);
  else if (roll < 0.6 && leader) cluster.crash(leader.id);
  else if (roll < 0.75) cluster.crash(Math.floor(r() * n));
  else if (roll < 0.9) { const a = Math.floor(r() * n); cluster.split([a, (a + 1 + Math.floor(r() * (n - 1))) % n]); cluster.log('The network split in two', 'bad'); } else { cluster.cuts.clear(); cluster.log('The network is whole again', 'good'); }
}
