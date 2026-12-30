import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mergeFrames, STALE_FRAME_MS } from '../src/services/telemetry/telemetryMerge.ts';

const NOW = 1_000_000;

function node(id: string, status: string, extra: Record<string, unknown> = {}) {
  return { id, name: `Broker-${id.toUpperCase()}`, status, throughputMBps: 0, produceRate: 0, consumeRate: 0,
    commitIndex: 100, lastApplied: 100, color: '#fff', x: 0, y: 0, ...extra } as any;
}
function frame(self: any, peers: any[], term = 3, metrics: Record<string, unknown> = {}) {
  return {
    nodes: [self, ...peers],
    metrics: { totalThroughputMB: 0, produceThroughputMB: 0, consumeThroughputMB: 0, produceRate: 0, consumeRate: 0, errorRate: 0,
      produceLatencyMs: 0, consumeLatencyMs: 0, activeProducers: 0, activeConsumers: 0, totalConnections: 0, health: 'OPTIMAL',
      term, commitIndex: 100, lastApplied: 100, followerSync: 100, globalOffset: 0, topicCount: 0, logSegments: 0, cachedMessages: 0,
      throughputHistory: [], consumeHistory: [], errorHistory: [], ...metrics },
    latencies: { alphaBeta: 0, betaGamma: 0, raftRpcMs: 0 },
    events: [],
  } as any;
}
const rec = (f: any, ageMs = 0) => ({ frame: f, receivedAt: NOW - ageMs });
const byId = (s: any) => Object.fromEntries(s.nodes.map((n: any) => [n.id, n]));

// What the leader (b1) reports about its peers, as the broker now sends it.
const leaderFrame = (reach: Record<string, boolean>) => frame(node('b1', 'LEADER'), [
  node('b2', 'FOLLOWER', { replicationLag: reach.b2 ? 0 : -1, reachable: reach.b2, lastContactMs: reach.b2 ? 100 : 9000 }),
  node('b3', 'FOLLOWER', { replicationLag: reach.b3 ? 0 : -1, reachable: reach.b3, lastContactMs: reach.b3 ? 100 : 9000 }),
]);
// What a follower reports: its peers are listed but it knows nothing about them.
const followerFrame = (id: string, leaderId: string, others: string[], term = 3) => frame(node(id, 'FOLLOWER'),
  others.map(o => node(o, o === leaderId ? 'LEADER' : 'FOLLOWER')), term);

test('a healthy cluster shows the leader and two live followers', () => {
  const s = mergeFrames([rec(leaderFrame({ b2: true, b3: true })), rec(followerFrame('b2', 'b1', ['b1', 'b3'])), rec(followerFrame('b3', 'b1', ['b1', 'b2']))], NOW);
  const n = byId(s);
  assert.equal(n.b1.status, 'LEADER');
  assert.equal(n.b2.status, 'FOLLOWER');
  assert.equal(n.b3.status, 'FOLLOWER');
  assert.ok(s.nodes.every((x: any) => (x.replicationLag ?? 0) >= 0), 'nobody is reported offline');
});

test('a follower the leader cannot reach is shown offline, even though its last frame is gone', () => {
  const s = mergeFrames([rec(leaderFrame({ b2: true, b3: false })), rec(followerFrame('b2', 'b1', ['b1', 'b3']))], NOW);
  const n = byId(s);
  assert.equal(n.b3.status, 'OFFLINE');
  assert.equal(n.b3.replicationLag, -1);
  assert.equal(n.b2.status, 'FOLLOWER');
});

test('a dead follower that still has a fresh-looking socket is not offline, but the leader\'s word on reachability is kept', () => {
  // b3's own telemetry is fine (process alive) but the leader cannot reach it over Raft.
  const s = mergeFrames([rec(leaderFrame({ b2: true, b3: false })), rec(followerFrame('b3', 'b1', ['b1', 'b2']))], NOW);
  assert.equal(byId(s).b3.replicationLag, -1);
});

test('during an election (no leader frame) a live follower is not drawn offline because of what another follower guesses', () => {
  // Old brokers made followers report every peer as lag=-1, commit 0.
  const bogus = (id: string, others: string[]) => frame(node(id, 'FOLLOWER'), others.map(o => node(o, 'FOLLOWER', { replicationLag: -1, commitIndex: 0 })), 4);
  const s = mergeFrames([rec(bogus('b2', ['b1', 'b3'])), rec(bogus('b3', ['b1', 'b2']))], NOW);
  const n = byId(s);
  assert.equal(n.b2.status, 'FOLLOWER');
  assert.equal(n.b3.status, 'FOLLOWER');
  assert.notEqual(n.b2.replicationLag, -1);
  assert.equal(n.b1.status, 'OFFLINE', 'the broker nobody is hearing from');
});

test('a dead leader is not shown as the leader just because the followers still list it as one', () => {
  const s = mergeFrames([rec(followerFrame('b2', 'b1', ['b1', 'b3'], 4)), rec(followerFrame('b3', 'b1', ['b1', 'b2'], 4))], NOW);
  assert.equal(byId(s).b1.status, 'OFFLINE');
  assert.equal(s.nodes.filter((x: any) => x.status === 'LEADER').length, 0);
});

test('the new leader is shown as leader and the old leader\'s ghost frame is not', () => {
  const oldLeader = frame(node('b1', 'LEADER'), [node('b2', 'FOLLOWER'), node('b3', 'FOLLOWER')], 3); // still says LEADER, older term
  const newLeader = frame(node('b2', 'LEADER'), [node('b1', 'FOLLOWER', { replicationLag: 0, reachable: true }), node('b3', 'FOLLOWER', { replicationLag: 0, reachable: true })], 4);
  const s = mergeFrames([rec(oldLeader), rec(newLeader), rec(followerFrame('b3', 'b2', ['b1', 'b2'], 4))], NOW);
  const leaders = s.nodes.filter((x: any) => x.status === 'LEADER').map((x: any) => x.id);
  assert.deepEqual(leaders, ['b2']);
  assert.equal(s.metrics.term, 4);
});

test('a frame that stopped arriving does not stay on screen as live', () => {
  const s = mergeFrames([rec(leaderFrame({ b2: true, b3: true }), STALE_FRAME_MS + 1), rec(followerFrame('b2', 'b1', ['b1', 'b3']))], NOW);
  const n = byId(s);
  assert.equal(n.b1.status, 'OFFLINE', 'the leader went silent');
  assert.equal(s.nodes.filter((x: any) => x.status === 'LEADER').length, 0);
});

test('two sockets delivering the same broker count once', () => {
  const s = mergeFrames([rec(leaderFrame({ b2: true, b3: true })), rec(leaderFrame({ b2: true, b3: true }), 400), rec(followerFrame('b2', 'b1', ['b1', 'b3'])), rec(followerFrame('b3', 'b1', ['b1', 'b2']))], NOW);
  assert.equal(s.nodes.length, 3);
});

test('a broker back after a restart is shown alive once it answers', () => {
  const s = mergeFrames([rec(leaderFrame({ b2: true, b3: true })), rec(followerFrame('b3', 'b1', ['b1', 'b2']))], NOW);
  assert.equal(byId(s).b2.status, 'FOLLOWER');
  assert.notEqual(byId(s).b2.replicationLag, -1);
});

test('no frames at all gives an empty, critical view', () => {
  const s = mergeFrames([], NOW);
  assert.equal(s.nodes.length, 0);
  assert.equal(s.metrics.health, 'CRITICAL');
});

test('events from different brokers that happen to share an id are all kept', () => {
  const ev = (id: string, message: string, t: number) => ({ id, timestamp: t, type: 'ELECTION', message, severity: 'info' });
  const a = leaderFrame({ b2: true, b3: true }); a.events = [ev('evt-1', 'b1 became leader', 30)];
  const b = followerFrame('b2', 'b1', ['b1', 'b3']); b.events = [ev('evt-1', 'b2 voted', 20), ev('evt-2', 'b2 saw leader', 25)];
  const s = mergeFrames([rec(a), rec(b)], NOW);
  assert.equal(s.events.length, 3);
  assert.equal(new Set(s.events.map((e: any) => e.id)).size, 3, 'ids stay unique for React keys');
  assert.deepEqual(s.events.map((e: any) => e.message), ['b1 became leader', 'b2 saw leader', 'b2 voted']);
});

test('consumption served by followers is counted: traffic is summed across brokers', () => {
  const lead = leaderFrame({ b2: true, b3: true });
  Object.assign(lead.metrics, { produceRate: 1000, consumeRate: 10, consumeThroughputMB: 0.1, totalThroughputMB: 1.1, produceThroughputMB: 1,
    activeProducers: 4, activeConsumers: 1, totalConnections: 7, consumeLatencyMs: 2, consumeHistory: [1, 1, 1], throughputHistory: [5, 5, 5] });
  const fol = followerFrame('b2', 'b1', ['b1', 'b3']);
  Object.assign(fol.metrics, { produceRate: 0, consumeRate: 40, consumeThroughputMB: 0.4, totalThroughputMB: 0.4, produceThroughputMB: 0,
    activeProducers: 0, activeConsumers: 3, totalConnections: 5, consumeLatencyMs: 12, consumeHistory: [4, 4, 4], throughputHistory: [2, 2, 2] });
  const s = mergeFrames([rec(lead), rec(fol)], NOW);
  assert.equal(s.metrics.produceRate, 1000);
  assert.equal(s.metrics.consumeRate, 50);
  assert.equal(s.metrics.activeProducers, 4);
  assert.equal(s.metrics.activeConsumers, 4);
  assert.equal(s.metrics.totalConnections, 12);
  assert.ok(Math.abs(s.metrics.consumeThroughputMB - 0.5) < 1e-9);
  assert.deepEqual(s.metrics.consumeHistory, [5, 5, 5]);
  assert.deepEqual(s.metrics.throughputHistory, [7, 7, 7]);
  assert.ok(Math.abs(s.metrics.consumeLatencyMs - 10) < 1e-9, 'weighted by how much each broker consumed: (2*10+12*40)/50');
  assert.equal(s.metrics.term, 3, 'cluster state still comes from the leader');
});

test('histories of different lengths line up on the newest sample', () => {
  const lead = leaderFrame({ b2: true, b3: true }); lead.metrics.consumeHistory = [1, 2, 3, 4];
  const fol = followerFrame('b2', 'b1', ['b1', 'b3']); fol.metrics.consumeHistory = [10, 10];
  assert.deepEqual(mergeFrames([rec(lead), rec(fol)], NOW).metrics.consumeHistory, [1, 2, 13, 14]);
});

test('a cluster of five is shown as five nodes, each in its own place', () => {
  const ids = ['b1', 'b2', 'b3', 'b4', 'b5'];
  const lead = frame(node('b1', 'LEADER'), ids.slice(1).map(id => node(id, 'FOLLOWER', { replicationLag: 0, reachable: true })));
  const s = mergeFrames([rec(lead), ...ids.slice(1).map(id => rec(followerFrame(id, 'b1', ids.filter(x => x !== id))))], NOW);
  assert.equal(s.nodes.length, 5);
  assert.equal(new Set(s.nodes.map((n: any) => `${n.x},${n.y}`)).size, 5, 'no two nodes share a position');
  assert.ok(s.nodes.every((n: any) => n.status !== 'OFFLINE'));
});

test('ten nodes sort in numeric order', () => {
  const ids = ['b1', 'b2', 'b10'];
  const lead = frame(node('b1', 'LEADER'), ['b2', 'b10'].map(id => node(id, 'FOLLOWER', { replicationLag: 0, reachable: true })));
  const s = mergeFrames([rec(lead), rec(followerFrame('b2', 'b1', ['b1', 'b10'])), rec(followerFrame('b10', 'b1', ['b1', 'b2']))], NOW);
  assert.deepEqual(s.nodes.map((n: any) => n.id), ids);
});

test('a broker the leader vouches for but we get no feed from is marked, not shown as an ordinary one', () => {
  const s = mergeFrames([rec(leaderFrame({ b2: true, b3: true })), rec(followerFrame('b2', 'b1', ['b1', 'b3']))], NOW);
  assert.equal(byId(s).b3.status, 'FOLLOWER');
  assert.equal(byId(s).b3.noTelemetry, true);
  assert.equal(byId(s).b2.noTelemetry, undefined);
  assert.equal(byId(s).b1.noTelemetry, undefined);
});
