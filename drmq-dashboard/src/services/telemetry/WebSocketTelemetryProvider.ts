import type { TelemetryProvider, TelemetryCallback, TelemetryState } from '../../types/telemetry';
import { mergeFrames, frameBrokerId, STALE_FRAME_MS, type FrameRecord } from './telemetryMerge.ts';

/** A socket that is open but has delivered nothing for this long is treated as dead and replaced. */
const SILENT_SOCKET_MS = 8000;
/** An advertised (not user-configured) address that never once connected is abandoned after this many tries. */
const MAX_DISCOVERY_FAILURES = 5;
const TICK_MS = 1000;
const RECONNECT_BASE_MS = 2000;
const RECONNECT_MAX_MS = 8000;

/**
 * Connects to ALL broker nodes simultaneously.
 *
 * Each broker knows its own metrics best (especially the leader, which has all the produce/consume traffic). This
 * provider fans out to every URL, keeps each broker's latest telemetry frame, and merges them (see telemetryMerge.ts)
 * into one coherent state. A once-a-second tick drops frames that have gone stale, replaces sockets that have gone
 * silent, and re-publishes the view so that a broker that stops talking disappears from it instead of freezing it.
 */
export class WebSocketTelemetryProvider implements TelemetryProvider {
  private urls: string[];
  private sockets: Map<string, WebSocket | null> = new Map();
  private reconnectTimers: Map<string, ReturnType<typeof setTimeout>> = new Map();
  private reconnectAttempts: Map<string, number> = new Map();
  private records: Map<string, FrameRecord> = new Map();
  /** Peer WebSocket URLs advertised in frames, by broker id, to connect to when nobody is delivering that broker. */
  private advertised: Map<string, string> = new Map();
  /** Addresses we opened on a broker's say-so rather than the user's, and how many tries in a row never connected. */
  private discovered: Set<string> = new Set();
  private discoveryFailures: Map<string, number> = new Map();
  private onDataCallback: TelemetryCallback | null = null;
  private onErrorCallback?: import('../../types/telemetry').TelemetryErrorCallback;
  private stopped = false;
  private tickTimer: ReturnType<typeof setInterval> | null = null;

  constructor(urls: string[]) {
    this.urls = urls;
  }

  connect(onData: TelemetryCallback, onError?: import('../../types/telemetry').TelemetryErrorCallback): void {
    this.stopped = false;
    this.onDataCallback = onData;
    this.onErrorCallback = onError;
    for (const url of this.urls) {
      this.openSocket(url);
    }
    if (this.tickTimer) clearInterval(this.tickTimer);
    this.tickTimer = setInterval(() => this.tick(), TICK_MS);

    // Retry-aware connection check: don't show timeout error if sockets are
    // still actively handshaking (CONNECTING). Only give up after 15s total.
    const startTime = Date.now();
    const checkConnection = () => {
      if (this.stopped) return;
      const sockets = Array.from(this.sockets.values());
      const anyOpen = sockets.some(s => s && s.readyState === WebSocket.OPEN);
      if (anyOpen) return; // At least one connected — all good

      const anyConnecting = sockets.some(s => s && s.readyState === WebSocket.CONNECTING);
      if (anyConnecting && Date.now() - startTime < 15000) {
        // Still handshaking — check again in 2s instead of giving up
        setTimeout(checkConnection, 2000);
        return;
      }

      // All sockets are closed/null or we've waited 15s — show error
      if (this.onErrorCallback) {
        this.onErrorCallback('Connection timeout. Check if brokers are running.');
      }
    };
    setTimeout(checkConnection, 5000);
  }

  disconnect(): void {
    this.stopped = true;
    if (this.tickTimer) clearInterval(this.tickTimer);
    this.tickTimer = null;
    for (const timer of this.reconnectTimers.values()) clearTimeout(timer);
    this.reconnectTimers.clear();
    for (const ws of this.sockets.values()) ws?.close();
    this.sockets.clear();
  }

  // ── private ────────────────────────────────────────────────────────────────

  private publish(): void {
    if (this.onDataCallback && this.records.size > 0) {
      this.onDataCallback(mergeFrames(Array.from(this.records.values()), Date.now()));
    }
  }

  private tick(): void {
    if (this.stopped) return;
    const now = Date.now();

    // Replace sockets that claim to be open but have delivered nothing: a half-open connection (sleeping laptop,
    // dropped network) can look open for minutes, and its last frame would otherwise stay on screen as if live.
    for (const [url, ws] of this.sockets) {
      if (!ws || ws.readyState !== WebSocket.OPEN) continue;
      const rec = this.records.get(url);
      if (rec && now - rec.receivedAt > SILENT_SOCKET_MS) {
        console.warn(`[DRMQ] No telemetry from ${url} for ${SILENT_SOCKET_MS} ms; reconnecting`);
        this.recycle(url, ws);
      }
    }

    // Connect to a peer the user did not configure only if nobody is delivering that broker already. (Connecting to
    // every advertised address opened a second socket to each broker whenever the address spelling differed.)
    const covered = new Set<string>();
    for (const rec of this.records.values()) {
      const id = frameBrokerId(rec.frame);
      if (id !== undefined && now - rec.receivedAt <= STALE_FRAME_MS) covered.add(id);
    }
    for (const [id, wsUrl] of this.advertised) {
      if (covered.has(id)) continue;
      const target = this.localizeHost(wsUrl);
      if (!this.sockets.has(target)) {
        console.log(`[DRMQ] Auto-discovered peer ${id} at ${target}, connecting...`);
        this.discovered.add(target);
        this.openSocket(target);
      }
    }

    this.publish();
  }

  /** Brokers advertise "localhost" when they run on the dashboard's own machine; from another host that means us. */
  private localizeHost(wsUrl: string): string {
    try {
      const parsed = new URL(wsUrl);
      if (parsed.hostname === 'localhost' && typeof window !== 'undefined' && window.location.hostname && window.location.hostname !== 'localhost') {
        parsed.hostname = window.location.hostname;
        return parsed.toString().replace(/\/$/, '');
      }
    } catch (_) { /* keep as is */ }
    return wsUrl;
  }

  private recycle(url: string, ws: WebSocket): void {
    // Detach first so the late close event of this socket cannot clobber its replacement.
    ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
    try { ws.close(); } catch (_) { /* already gone */ }
    if (this.sockets.get(url) === ws) {
      this.sockets.set(url, null);
      this.records.delete(url);
      this.publish();
      this.scheduleReconnect(url);
    }
  }

  private openSocket(url: string): void {
    if (this.stopped) return;

    // Cancel any pending reconnect for this URL to prevent duplicate timers
    const existingTimer = this.reconnectTimers.get(url);
    if (existingTimer) {
      clearTimeout(existingTimer);
      this.reconnectTimers.delete(url);
    }

    console.log(`[DRMQ] Connecting to ${url}…`);
    try {
      const ws = new WebSocket(url);
      this.sockets.set(url, ws);
      let opened = false;

      ws.onopen = () => {
        opened = true;
        console.log(`[DRMQ] Connected: ${url}`);
        this.reconnectAttempts.set(url, 0);
        this.discoveryFailures.set(url, 0);
      };

      ws.onmessage = (event) => {
        if (!this.onDataCallback) return;
        try {
          const frame = JSON.parse(event.data) as TelemetryState;
          this.records.set(url, { frame, receivedAt: Date.now() });

          // Remember the peers this broker advertises; tick() connects to any nobody is delivering.
          if (frame.nodes && Array.isArray(frame.nodes)) {
            for (const node of frame.nodes) {
              if (node.wsUrl) this.advertised.set(node.id, node.wsUrl);
            }
          }
          this.publish();
        } catch (e) {
          console.error('[DRMQ] Failed to parse telemetry', e);
        }
      };

      ws.onerror = () => console.warn(`[DRMQ] Socket error on ${url}`);

      ws.onclose = () => {
        console.log(`[DRMQ] Disconnected: ${url}`);

        // Guard: only clear if THIS socket is still the current one for this URL.
        // A reconnect may have already replaced us with a newer WebSocket instance.
        if (this.sockets.get(url) === ws) {
          this.sockets.set(url, null);
          this.records.delete(url);

          // Immediately re-merge with surviving nodes so the dashboard doesn't
          // freeze on the dead leader's last telemetry snapshot.
          this.publish();

          if (!this.stopped && this.onErrorCallback && Array.from(this.sockets.values()).every(s => !s || s.readyState !== WebSocket.OPEN)) {
            this.onErrorCallback('Cluster offline. Retrying connection...');
          }
          if (this.discovered.has(url) && !opened) {
            const failures = (this.discoveryFailures.get(url) ?? 0) + 1;
            this.discoveryFailures.set(url, failures);
            if (failures >= MAX_DISCOVERY_FAILURES) {
              console.warn(`[DRMQ] Giving up on advertised address ${url}: it never connected. Add the broker's reachable address to the dashboard URL list (?ws=) to see its live feed.`);
              return;
            }
          }
          this.scheduleReconnect(url);
        }
        // else: a newer socket already took over — do nothing
      };
    } catch (e) {
      console.error(`[DRMQ] Cannot create WebSocket for ${url}`, e);
      this.scheduleReconnect(url);
    }
  }

  private scheduleReconnect(url: string): void {
    if (this.stopped) return;
    // Back off while a broker stays away, so a long outage is not a reconnect storm.
    const attempt = this.reconnectAttempts.get(url) ?? 0;
    this.reconnectAttempts.set(url, attempt + 1);
    const delay = Math.min(RECONNECT_MAX_MS, RECONNECT_BASE_MS * Math.pow(1.5, Math.min(attempt, 6)));
    const timer = setTimeout(() => this.openSocket(url), delay);
    this.reconnectTimers.set(url, timer);
  }
}
