import { test, mock } from 'node:test';
import assert from 'node:assert/strict';

// A WebSocket stand-in: the configured address connects and delivers one frame; any other address never connects.
const created: string[] = [];
class FakeWebSocket {
  static CONNECTING = 0; static OPEN = 1; static CLOSING = 2; static CLOSED = 3;
  readyState = 0;
  onopen: any; onmessage: any; onerror: any; onclose: any;
  url: string;
  constructor(url: string) {
    this.url = url;
    created.push(url);
    queueMicrotask(() => {
      if (url === 'ws://configured:1') {
        this.readyState = 1;
        this.onopen?.();
        this.onmessage?.({ data: JSON.stringify(frame()) });
      } else {
        this.readyState = 3;
        this.onerror?.();
        this.onclose?.();
      }
    });
  }
  close() { this.readyState = 3; }
}

function frame() {
  const node = (id: string, status: string, extra: object = {}) => ({ id, name: id, status, throughputMBps: 0, produceRate: 0, consumeRate: 0, commitIndex: 1, lastApplied: 1, color: '#fff', x: 0, y: 0, ...extra });
  return {
    nodes: [node('b1', 'LEADER', { wsUrl: 'ws://configured:1' }), node('b2', 'FOLLOWER', { replicationLag: 0, reachable: true, wsUrl: 'ws://container-b2:9999' })],
    metrics: { term: 1, health: 'OPTIMAL', commitIndex: 1, throughputHistory: [], consumeHistory: [], errorHistory: [] },
    latencies: { alphaBeta: 0, betaGamma: 0, raftRpcMs: 0 }, events: [],
  };
}

test('an advertised address that never connects is abandoned after a few tries, and the configured one keeps working', async () => {
  (globalThis as any).WebSocket = FakeWebSocket;
  mock.timers.enable({ apis: ['setTimeout', 'setInterval', 'Date'] });
  const { WebSocketTelemetryProvider } = await import('../src/services/telemetry/WebSocketTelemetryProvider.ts');
  const states: any[] = [];
  const quiet = console.log; console.log = () => {}; console.warn = () => {};
  const p = new WebSocketTelemetryProvider(['ws://configured:1']);
  p.connect(s => states.push(s), () => {});
  for (let i = 0; i < 400; i++) {            // 400 simulated seconds
    mock.timers.tick(1000);
    await Promise.resolve();
  }
  p.disconnect();
  console.log = quiet;
  mock.timers.reset();

  const attempts = created.filter(u => u === 'ws://container-b2:9999').length;
  assert.ok(attempts >= 1, 'it should have tried the advertised address');
  assert.ok(attempts <= 5, `it kept trying an address that never connected: ${attempts} attempts`);
  assert.ok(states.length > 0, 'the configured address still delivers');
});
