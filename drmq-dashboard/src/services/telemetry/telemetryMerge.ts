import type { TelemetryState, BrokerNode, ClusterMetrics, Latencies } from '../../types/telemetry';

/** A frame older than this is not shown as live: the broker (or the link to it) has gone quiet. Brokers send every 1 s. */
export const STALE_FRAME_MS = 5000;

export interface FrameRecord {
  frame: TelemetryState;
  receivedAt: number;
}

const POSITIONS = [
  { x: 500, y: 200 },  // top-centre  (usually leader in steady state)
  { x: 200, y: 500 },  // bottom-left
  { x: 800, y: 500 },  // bottom-right
];
/** 1-3 nodes keep the familiar triangle; more are spread evenly on a circle, the first at the top. */
export function layout(count: number): { x: number; y: number }[] {
  if (count <= POSITIONS.length) return POSITIONS.slice(0, count);
  return Array.from({ length: count }, (_, i) => {
    const angle = -Math.PI / 2 + (2 * Math.PI * i) / count;
    return { x: Math.round(500 + 300 * Math.cos(angle)), y: Math.round(350 + 220 * Math.sin(angle)) };
  });
}
const OFFLINE_COLOR = '#52525b';
const LAG_FULL_SCALE = 1000;

/** Element-wise sum of several rolling histories, aligned at the newest sample. */
function sumHistories(histories: (number[] | undefined)[]): number[] {
  const present = histories.filter((h): h is number[] => Array.isArray(h) && h.length > 0);
  if (present.length === 0) return [];
  const len = Math.max(...present.map(h => h.length));
  const out = new Array<number>(len).fill(0);
  for (const h of present) {
    const offset = len - h.length;
    for (let i = 0; i < h.length; i++) out[offset + i] += h[i];
  }
  return out;
}

export function normalizeMetrics(m: ClusterMetrics): ClusterMetrics {
  return {
    ...m,
    throughputHistory: m.throughputHistory ?? [],
    consumeHistory: m.consumeHistory ?? [],
    errorHistory: m.errorHistory ?? [],
  };
}

function emptyState(): TelemetryState {
  return {
    nodes: [],
    metrics: {
      totalThroughputMB: 0, produceThroughputMB: 0, consumeThroughputMB: 0,
      produceRate: 0, consumeRate: 0, errorRate: 0, produceLatencyMs: 0, consumeLatencyMs: 0,
      activeProducers: 0, activeConsumers: 0, totalConnections: 0,
      health: 'CRITICAL', term: 0, commitIndex: 0, lastApplied: 0, followerSync: 0,
      globalOffset: 0, topicCount: 0, logSegments: 0, cachedMessages: 0,
      throughputHistory: [], consumeHistory: [], errorHistory: [],
    },
    latencies: { alphaBeta: 0, betaGamma: 0, raftRpcMs: 0 },
    events: [],
  };
}

/** The id of the broker that produced a frame: its own entry is always first in `nodes`. */
export function frameBrokerId(frame: TelemetryState): string | undefined {
  return frame.nodes?.[0]?.id;
}

/**
 * Merge the latest frame of every broker into one cluster view.
 *
 *  - Frames older than STALE_FRAME_MS are ignored, and if several sockets deliver the same broker only its newest
 *    frame counts.
 *  - Only the leader knows how its peers are doing. Per-peer facts (lag, reachability) are taken from the leader's
 *    frame alone and are never filled in from a follower's, which cannot know them.
 *  - A broker is offline when the leader cannot reach it, or when nobody has told us anything fresh about it.
 */
export function mergeFrames(records: FrameRecord[], now: number): TelemetryState {
  // 1. freshest frame per broker
  const byBroker = new Map<string, FrameRecord>();
  for (const r of records) {
    const id = frameBrokerId(r.frame);
    if (id === undefined || now - r.receivedAt > STALE_FRAME_MS) continue;
    const prev = byBroker.get(id);
    if (!prev || r.receivedAt > prev.receivedAt) byBroker.set(id, r);
  }
  const frames = Array.from(byBroker.values()).map(r => r.frame);
  if (frames.length === 0) return emptyState();

  // 2. the leader: a frame that reports itself LEADER in the highest term. An older-term LEADER is a stale ghost.
  const maxTerm = Math.max(...frames.map(f => f.metrics.term ?? 0));
  const leaderFrame = frames.find(f => f.nodes[0]?.status === 'LEADER' && (f.metrics.term ?? 0) === maxTerm);
  const authoritative = leaderFrame ?? frames.find(f => (f.metrics.term ?? 0) === maxTerm) ?? frames[0];

  // 3. nodes
  const nodeMap = new Map<string, BrokerNode>();
  if (leaderFrame) {
    for (const node of leaderFrame.nodes) nodeMap.set(node.id, { ...node });
  }
  // Peers we only know from followers' lists: names and addresses are fine, but status and replication are not.
  for (const f of frames) {
    for (const node of f.nodes) {
      if (nodeMap.has(node.id)) continue;
      const { replicationLag: _l, reachable: _r, lastContactMs: _c, commitIndex: _ci, lastApplied: _la, ...rest } = node;
      nodeMap.set(node.id, { ...rest, commitIndex: 0, lastApplied: 0, status: 'OFFLINE' } as BrokerNode);
    }
  }
  // Each broker's own report is the best word on itself.
  for (const f of frames) {
    const local = f.nodes[0];
    const existing = nodeMap.get(local.id);
    const stale = local.status === 'LEADER' && (f.metrics.term ?? 0) < maxTerm;
    const merged: BrokerNode = { ...(existing ?? {}), ...local } as BrokerNode;
    if (stale) { merged.status = 'FOLLOWER'; merged.color = '#a855f7'; }
    // A follower's own entry has no lag, and the leader's value must not be overwritten by nothing.
    if (existing && local.replicationLag === undefined && existing.replicationLag !== undefined) {
      merged.replicationLag = existing.replicationLag;
    }
    nodeMap.set(local.id, merged);
  }
  // The leader says it cannot reach this peer.
  for (const node of nodeMap.values()) {
    if (leaderFrame && node.reachable === false) {
      node.replicationLag = -1;
      if (!byBroker.has(node.id)) { node.status = 'OFFLINE'; node.color = OFFLINE_COLOR; }
    }
  }
  // Nobody fresh vouches for it.
  for (const node of nodeMap.values()) {
    const vouched = byBroker.has(node.id) || (leaderFrame !== undefined && node.reachable === true);
    if (!vouched) {
      node.status = 'OFFLINE';
      node.color = OFFLINE_COLOR;
      node.replicationLag = -1;
    }
  }

  // Alive as far as the leader can tell, but the dashboard has no feed of its own from it (for example the address the
  // brokers advertise for it is not reachable from here). Say so instead of drawing a broker we cannot see as ordinary.
  for (const node of nodeMap.values()) {
    if (node.status !== 'OFFLINE' && !byBroker.has(node.id)) node.noTelemetry = true;
  }

  const sorted = Array.from(nodeMap.values()).sort((a, b) => a.id.localeCompare(b.id, undefined, { numeric: true }));
  const spots = layout(sorted.length);
  const nodes: BrokerNode[] = sorted.map((node, i) => ({ ...node, ...spots[i] }));

  // 4. metrics and latencies come from the leader
  const metrics: ClusterMetrics = normalizeMetrics(authoritative.metrics);
  if (leaderFrame) {
    const leaderCommit = metrics.commitIndex;
    if (leaderCommit > 0 && nodes.length > 1) {
      const reachableFollowers = nodes.filter(n => n.status !== 'LEADER' && n.status !== 'OFFLINE' && n.id !== frameBrokerId(leaderFrame));
      if (reachableFollowers.length > 0) {
        const maxLag = Math.max(...reachableFollowers.map(n => Math.max(0, leaderCommit - (n.commitIndex ?? 0))));
        metrics.followerSync = Math.max(0, Math.min(100, Math.round(100 - (maxLag / LAG_FULL_SCALE) * 100)));
      } else {
        metrics.followerSync = nodes.some(n => n.status === 'OFFLINE') ? 0 : 100;
      }
    }
  }
  const latencies: Latencies = authoritative.latencies;

  // Traffic is cluster-wide: writes land on the leader but reads are also served by followers, so the leader's counters
  // alone understate consumption. Each broker counts only what it handled itself, so the sum has no double counting.
  const sum = (pick: (m: ClusterMetrics) => number | undefined) => frames.reduce((acc, f) => acc + (pick(f.metrics) ?? 0), 0);
  metrics.produceRate = sum(m => m.produceRate);
  metrics.consumeRate = sum(m => m.consumeRate);
  metrics.errorRate = sum(m => m.errorRate);
  metrics.produceThroughputMB = sum(m => m.produceThroughputMB);
  metrics.consumeThroughputMB = sum(m => m.consumeThroughputMB);
  metrics.totalThroughputMB = sum(m => m.totalThroughputMB);
  metrics.activeProducers = sum(m => m.activeProducers);
  metrics.activeConsumers = sum(m => m.activeConsumers);
  metrics.totalConnections = sum(m => m.totalConnections);
  metrics.throughputHistory = sumHistories(frames.map(f => f.metrics.throughputHistory));
  metrics.consumeHistory = sumHistories(frames.map(f => f.metrics.consumeHistory));
  metrics.errorHistory = sumHistories(frames.map(f => f.metrics.errorHistory));
  const consumeWeight = metrics.consumeRate;
  if (consumeWeight > 0) {
    metrics.consumeLatencyMs = frames.reduce((acc, f) => acc + (f.metrics.consumeLatencyMs ?? 0) * (f.metrics.consumeRate ?? 0), 0) / consumeWeight;
  }

  // 5. events from every broker
  // Every broker numbers its own events from 1 ("evt-1"), so the id alone collides across brokers and one broker's
  // event would silently replace another's. Qualify it with the broker that reported it.
  const eventMap = new Map<string, any>();
  for (const f of frames) {
    const reporter = frameBrokerId(f);
    for (const evt of (f.events ?? [])) {
      const id = `${reporter}:${evt.id}`;
      eventMap.set(id, { ...evt, id });
    }
  }
  const events = Array.from(eventMap.values()).sort((a, b) => b.timestamp - a.timestamp).slice(0, 50);

  return { nodes, metrics, latencies, events };
}
