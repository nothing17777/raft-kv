// Checks the JavaScript cluster behind the live page. Run with: node --test tests/web_test.mjs
import test from 'node:test';
import assert from 'node:assert/strict';
import { Cluster, sabotage } from '../docs/raft.js';

function run(seed, broken) {
  const c = new Cluster({ seed, loss: 0.1, election: 20, heartbeat: 5, delay: 2 });
  c.options.voteForAnyone = broken;
  for (let t = 1; t <= 1600; t++) {
    if (t % 7 === 0) c.write(t);
    if (t % 45 === 0) sabotage(c);
    c.tick();
    const leaders = c.nodes.filter((n, i) => c.up[i] && n.role === 'leader').map((n) => n.term);
    assert.equal(new Set(leaders).size, leaders.length, 'two leaders in one term');
  }
  return c;
}

test('no confirmed write is lost in 600 sabotaged runs, and each cluster recovers', () => {
  let confirmed = 0;
  for (let seed = 1; seed <= 600; seed++) {
    const c = run(seed, false);
    assert.equal(c.lost.size, 0, `seed ${seed}`);
    c.heal(); c.loss = 0;
    for (let t = 0; t < 300; t++) c.tick();
    const before = c.confirmed.length;
    assert.ok(c.write('after'), `seed ${seed} has a leader again`);
    for (let t = 0; t < 60; t++) c.tick();
    assert.equal(c.confirmed.length, before + 1);
    assert.equal(new Set(c.nodes.map((n) => JSON.stringify(n.log.slice(0, n.commit)))).size, 1);
    confirmed += c.confirmed.length;
  }
  console.log(`${confirmed} confirmed writes, 0 lost`);
});

test('turning off the vote rule loses writes, so the referee works', () => {
  let bad = 0;
  for (let seed = 1; seed <= 60; seed++) if (run(seed, true).lost.size) bad += 1;
  console.log(`${bad} of 60 runs lost writes without the rule`);
  assert.ok(bad > 5);
});
