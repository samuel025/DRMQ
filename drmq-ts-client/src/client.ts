import * as net from 'net';
import * as tls from 'tls';
import {
  AuthRequest,
  AuthResponse,
  MessageEnvelope,
  MessageType,
  ProduceRequest,
  ProduceResponse,
  ConsumeRequest,
  ConsumeResponse,
  StoredMessage,
  CommitOffsetRequest,
  CommitOffsetResponse,
  FetchOffsetRequest,
  FetchOffsetResponse,
  NackRequest,
  NackResponse,
  ProduceBatchRequest,
  ProduceBatchRequest_BatchEntry,
  ProduceBatchResponse,
  SearchOffsetByTimeRequest,
  SearchOffsetByTimeResponse,
  AtomicProduceRequest,
  AtomicProduceResponse,
  ErrorCode
} from './messages';

export class DRMQConnectionError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'DRMQConnectionError';
  }
}

/** The broker refused the token. Every broker will refuse the same token, so connecting is not retried. */
export class DRMQAuthenticationError extends DRMQConnectionError {
  constructor(message: string) {
    super(message);
    this.name = 'DRMQAuthenticationError';
  }
}

export interface DRMQSecurityOptions {
  /**
   * Turns on TLS. These are passed to tls.connect, for example { ca: fs.readFileSync('ca.pem') } to trust a
   * private CA or a self-signed certificate. The broker's certificate must be valid for the host you connect to.
   */
  tls?: tls.ConnectionOptions;
  /** The shared secret for a broker started with --auth-token. */
  authToken?: string;
}

export class DRMQClient {
  protected bootstrapServers: { host: string; port: number }[];
  protected currentServerIndex: number;
  protected host: string;
  protected port: number;
  protected socket: net.Socket | null = null;
  private responseQueue: Map<string, (data: Buffer) => void> = new Map();
  private nextCorrelationId: bigint = 1n;
  private receiveBuffer: Buffer = Buffer.alloc(0);
  protected maxRetries = 5;
  private tlsOptions?: tls.ConnectionOptions;
  private authToken?: string;

  constructor(bootstrapServers: string, security: DRMQSecurityOptions = {}) {
    this.tlsOptions = security.tls;
    this.authToken = security.authToken || undefined;
    this.bootstrapServers = bootstrapServers.split(',').map(s => {
      const [host, port] = s.trim().split(':');
      return { host, port: parseInt(port, 10) };
    });
    this.currentServerIndex = Math.floor(Math.random() * this.bootstrapServers.length);
    this.host = this.bootstrapServers[this.currentServerIndex].host;
    this.port = this.bootstrapServers[this.currentServerIndex].port;
  }

  public async connect(): Promise<void> {
    await this.ensureConnected();
  }

  protected async ensureConnected(): Promise<void> {
    if (this.socket) return;

    let lastError: Error | null = null;
    const totalAttempts = this.maxRetries * Math.max(1, this.bootstrapServers.length);

    for (let attempt = 0; attempt < totalAttempts; attempt++) {
      try {
        await new Promise<void>((resolve, reject) => {
          if (this.tlsOptions) {
            this.socket = tls.connect({ servername: this.host, ...this.tlsOptions, host: this.host, port: this.port }, () => {
              resolve();
            });
            this.socket.setTimeout(5000);
          } else {
            this.socket = new net.Socket();
            this.socket.setTimeout(5000);
            this.socket.connect(this.port, this.host, () => {
              resolve();
            });
          }

          this.socket.on('data', (data) => this.handleData(data as Buffer));
          
          this.socket.on('error', (err) => {
            if (!this.socket?.connecting) this.close();
            reject(err);
          });
          
          this.socket.on('close', () => {
            this.socket = null;
          });

          this.socket.on('timeout', () => {
            this.close();
            reject(new Error("Connection timeout"));
          });
        });
        if (this.authToken) {
          await this.authenticate();
        }
        return; 
      } catch (err) {
        if (err instanceof DRMQAuthenticationError) {
          this.closeConnection();
          throw err;
        }
        lastError = err as Error;
        this.closeConnection();
        this.rotateServer();
        await new Promise(res => setTimeout(res, 500));
      }
    }
    throw new DRMQConnectionError(`Failed to connect after ${totalAttempts} attempts. Last error: ${lastError?.message}`);
  }

  /** Sends the token as the first message, as a broker with --auth-token requires. */
  private async authenticate(): Promise<void> {
    let response: AuthResponse;
    try {
      const payload = await this.exchange(MessageType.AUTH_REQUEST, AuthRequest.encode(AuthRequest.create({ token: this.authToken })).finish());
      response = AuthResponse.decode(payload);
    } catch (err) {
      throw new DRMQAuthenticationError(`Authentication failed: ${(err as Error).message}`);
    }
    if (!response.success) {
      throw new DRMQAuthenticationError(`Authentication failed: ${response.errorMessage || 'invalid token'}`);
    }
  }

  protected rotateServer(): void {
    if (this.bootstrapServers.length <= 1) return;
    this.currentServerIndex = (this.currentServerIndex + 1) % this.bootstrapServers.length;
    this.host = this.bootstrapServers[this.currentServerIndex].host;
    this.port = this.bootstrapServers[this.currentServerIndex].port;
  }

  protected async reconnect(): Promise<void> {
    this.closeConnection();
    this.rotateServer();
    await this.ensureConnected();
  }

  protected async tryRedirectToLeader(errorMessage: string | undefined | null): Promise<boolean> {
    if (!errorMessage || !errorMessage.startsWith("NOT_LEADER:")) {
      return false;
    }
    
    const leaderInfo = errorMessage.substring("NOT_LEADER:".length);
    if (leaderInfo !== "UNKNOWN") {
      const parts = leaderInfo.split(":");
      if (parts.length === 2) {
        this.host = parts[0];
        this.port = parseInt(parts[1], 10);
        this.closeConnection();
        await this.ensureConnected();
        return true;
      }
    }
    
    await this.reconnect();
    return true;
  }

  protected closeConnection(): void {
    if (this.socket) {
      this.socket.destroy();
      this.socket = null;
    }
    this.responseQueue.forEach(resolve => resolve(Buffer.alloc(0)));
    this.responseQueue.clear();
    this.receiveBuffer = Buffer.alloc(0);
  }

  public close(): void {
    this.closeConnection();
  }

  private handleData(data: Buffer): void {
    this.receiveBuffer = Buffer.concat([this.receiveBuffer, data]);

    while (this.receiveBuffer.length >= 4) {
      const length = this.receiveBuffer.readUInt32BE(0);
      
      if (this.receiveBuffer.length >= 4 + length) {
        const frameData = this.receiveBuffer.subarray(4, 4 + length);
        this.receiveBuffer = this.receiveBuffer.subarray(4 + length);
        
        try {
          const respEnvelope = MessageEnvelope.decode(frameData);
          const correlationIdStr = respEnvelope.correlationId.toString();
          const resolve = this.responseQueue.get(correlationIdStr);
          if (resolve) {
            this.responseQueue.delete(correlationIdStr);
            resolve(frameData);
          }
        } catch (e) {
          // Ignore invalid frames
        }
      } else {
        break;
      }
    }
  }

  protected async sendEnvelope(msgType: MessageType, payload: Uint8Array): Promise<Uint8Array> {
    await this.ensureConnected();
    return this.exchange(msgType, payload);
  }

  /** Sends one framed message on the current socket and waits for its reply. Does not connect. */
  private exchange(msgType: MessageType, payload: Uint8Array): Promise<Uint8Array> {
    const correlationId = this.nextCorrelationId++;
    const correlationIdStr = correlationId.toString();

    const envelope = MessageEnvelope.create({
      type: msgType,
      payload: Buffer.from(payload),
      correlationId: correlationIdStr as any
    });
    const envelopeBytes = MessageEnvelope.encode(envelope).finish();

    const lengthPrefix = Buffer.alloc(4);
    lengthPrefix.writeUInt32BE(envelopeBytes.length, 0);

    return new Promise((resolve, reject) => {
      if (!this.socket) return reject(new Error('Socket disconnected'));
      
      this.responseQueue.set(correlationIdStr, (frameData: Buffer) => {
        if (frameData.length === 0) {
          reject(new Error("Connection closed while waiting for response"));
          return;
        }
        try {
          const respEnvelope = MessageEnvelope.decode(frameData);
          resolve(respEnvelope.payload);
        } catch (e) {
          reject(e);
        }
      });

      this.socket.write(Buffer.concat([lengthPrefix, envelopeBytes]), (err) => {
        if (err) {
          this.responseQueue.delete(correlationIdStr);
          reject(err);
        }
      });
    });
  }
}

export interface SendResult {
  success: boolean;
  offset: number;
  errorMessage?: string;
}

interface PendingMessage {
  payload: Uint8Array;
  key?: string;
  timestamp: number;
  resolve: (res: SendResult) => void;
  reject: (err: Error) => void;
  derived?: { producerId: bigint; sequence: number };
}

const FNV_OFFSET = 0xcbf29ce484222325n;
const FNV_PRIME = 0x100000001b3n;
const MASK_64 = 0xffffffffffffffffn;

export function derivedProducerId(sourceId: string): bigint {
  let h = FNV_OFFSET;
  for (const b of Buffer.from(sourceId, "utf8")) {
    h ^= BigInt(b);
    h = (h * FNV_PRIME) & MASK_64;
  }
  h |= 1n << 63n;
  return BigInt.asIntN(64, h);
}

class RefusedError extends Error {}

function newProducerId(): number {
  let id = 0;
  while (id === 0) id = Math.floor(Math.random() * Number.MAX_SAFE_INTEGER);
  return id;
}

export class DRMQProducer extends DRMQClient {
  public idempotent = true;
  public deliveryTimeoutMs = 30000;
  private producerId = newProducerId();
  private atomicProducerId = newProducerId();
  private nextSeq: Map<string, number> = new Map();
  private nextAtomicSeq = 1;
  private accumulator: Map<string, PendingMessage[]> = new Map();
  private sendTimer: NodeJS.Timeout | null = null;
  private isClosed = false;

  public async send(topic: string, payload: Uint8Array, key?: string): Promise<SendResult> {
    if (this.isClosed) throw new Error("Producer is closed");
    
    return new Promise((resolve, reject) => {
      if (!this.accumulator.has(topic)) {
        this.accumulator.set(topic, []);
      }
      this.accumulator.get(topic)!.push({
        payload: new Uint8Array(payload),
        key,
        timestamp: Date.now(),
        resolve,
        reject
      });

      if (!this.sendTimer) {
        this.sendTimer = setTimeout(() => this.flush(), 5);
      }
    });
  }

  public async sendDerived(topic: string, payload: Uint8Array, key: string | undefined, sourceId: string, sourceOffset: number): Promise<SendResult> {
    if (this.isClosed) throw new Error("Producer is closed");
    if (!Number.isSafeInteger(sourceOffset) || sourceOffset < 0) {
      throw new Error("sourceOffset must be a non-negative safe integer");
    }
    const derived = { producerId: derivedProducerId(sourceId), sequence: sourceOffset + 1 };

    return new Promise((resolve, reject) => {
      if (!this.accumulator.has(topic)) {
        this.accumulator.set(topic, []);
      }
      this.accumulator.get(topic)!.push({
        payload: new Uint8Array(payload),
        key,
        timestamp: Date.now(),
        resolve,
        reject,
        derived
      });

      if (!this.sendTimer) {
        this.sendTimer = setTimeout(() => this.flush(), 5);
      }
    });
  }

  private async flush() {
    this.sendTimer = null;
    const batches = this.accumulator;
    this.accumulator = new Map();

    for (const [topic, batch] of batches.entries()) {
      this.sendBatchWithRetry(topic, batch).catch(e => {
        batch.forEach(pm => pm.reject(e));
      });
    }
  }

  private async sendBatchWithRetry(topic: string, batch: PendingMessage[]) {
    const perEntry = batch.some(pm => pm.derived !== undefined);
    const req = ProduceBatchRequest.create({
      topic,
      entries: batch.map(pm => {
        const entry: ProduceBatchRequest_BatchEntry = {
          payload: Buffer.from(pm.payload),
          key: pm.key,
          clientTimestamp: pm.timestamp,
          producerId: 0,
          sequence: 0
        };
        if (pm.derived) {
          entry.producerId = pm.derived.producerId as unknown as number;
          entry.sequence = pm.derived.sequence;
        } else if (perEntry && this.idempotent) {
          const seq = this.nextSeq.get(topic) ?? 1;
          this.nextSeq.set(topic, seq + 1);
          entry.producerId = this.producerId;
          entry.sequence = seq;
        }
        return entry;
      })
    });
    if (this.idempotent && !perEntry) {
      const first = this.nextSeq.get(topic) ?? 1;
      this.nextSeq.set(topic, first + batch.length);
      req.producerId = this.producerId;
      req.firstSequence = first;
    }

    const envelopeBytes = ProduceBatchRequest.encode(req).finish();
    const deliveryTimeoutMs = this.deliveryTimeoutMs;
    const startMs = Date.now();
    let currentBackoffMs = 100;

    while (true) {
      if (Date.now() - startMs > deliveryTimeoutMs) {
        break;
      }

      try {
        await this.ensureConnected();
        const respBytes = await this.sendEnvelope(MessageType.PRODUCE_BATCH_REQUEST, envelopeBytes);
        const resp = ProduceBatchResponse.decode(respBytes);

        if (resp.success) {
          let baseOffset = Number(resp.baseOffset);
          batch.forEach((pm, i) => pm.resolve({ success: true, offset: baseOffset + i }));
          return;
        } else {
          const errorMsg = resp.errorMessage;
          if (resp.errorCode === ErrorCode.NOT_LEADER) {
            const leaderAddr = errorMsg && errorMsg.startsWith("NOT_LEADER:") 
                ? errorMsg.substring("NOT_LEADER:".length) 
                : "UNKNOWN";
            if (leaderAddr !== "UNKNOWN") {
              const parts = leaderAddr.split(":");
              if (parts.length === 2) {
                this.host = parts[0];
                this.port = parseInt(parts[1], 10);
                super.closeConnection();
                await this.ensureConnected();
                continue;
              }
            }
            super.closeConnection();
            this.rotateServer();
          } else if (errorMsg && (errorMsg.includes("timed out") || errorMsg.includes("Lost leadership") || errorMsg.includes("Raft batch proposal"))) {
            super.closeConnection();
            this.rotateServer();
          } else {
            batch.forEach(pm => pm.resolve({ success: false, offset: -1, errorMessage: errorMsg }));
            return;
          }
        }
      } catch (e) {
        super.closeConnection();
        this.rotateServer();
      }

      await new Promise(res => setTimeout(res, currentBackoffMs));
      currentBackoffMs = Math.min(2000, currentBackoffMs * 2);
    }

    throw new Error("Failed to send batch: timeout exhausted");
  }

  public async sendAtomic(topicMessages: Record<string, Uint8Array>): Promise<Record<string, number>> {
    if (this.isClosed) throw new Error("Producer is closed");

    const topics = Object.keys(topicMessages);
    if (topics.length < 2) {
      throw new Error("sendAtomic() requires at least 2 topics");
    }

    const req = AtomicProduceRequest.create({
      slices: topics.map(topic => ({
        topic,
        entries: [{
          payload: Buffer.from(topicMessages[topic]),
          clientTimestamp: Date.now()
        }]
      }))
    });

    if (this.idempotent) {
      req.producerId = this.atomicProducerId;
      req.sequence = this.nextAtomicSeq++;
    }

    const envelopeBytes = AtomicProduceRequest.encode(req).finish();
    const deliveryTimeoutMs = this.deliveryTimeoutMs;
    const startMs = Date.now();
    let currentBackoffMs = 100;

    while (true) {
      if (Date.now() - startMs > deliveryTimeoutMs) {
        break;
      }

      try {
        await this.ensureConnected();
        const respBytes = await this.sendEnvelope(MessageType.ATOMIC_PRODUCE_REQUEST, envelopeBytes);
        const resp = AtomicProduceResponse.decode(respBytes);

        if (resp.success) {
          const result: Record<string, number> = {};
          for (const [k, v] of Object.entries(resp.baseOffsets)) {
            result[k] = Number(v);
          }
          return result;
        } else {
          const errorMsg = resp.errorMessage;
          if (resp.errorCode === ErrorCode.NOT_LEADER || (errorMsg && errorMsg.startsWith("NOT_LEADER:"))) {
            const leaderAddr = errorMsg && errorMsg.startsWith("NOT_LEADER:") 
                ? errorMsg.substring("NOT_LEADER:".length) 
                : "UNKNOWN";
            if (leaderAddr !== "UNKNOWN") {
              const parts = leaderAddr.split(":");
              if (parts.length === 2) {
                this.host = parts[0];
                this.port = parseInt(parts[1], 10);
                super.closeConnection();
                await this.ensureConnected();
                continue;
              }
            }
            super.closeConnection();
            this.rotateServer();
          } else if (errorMsg && (errorMsg.includes("timed out") || errorMsg.includes("Lost leadership") || errorMsg.includes("Raft batch proposal"))) {
            super.closeConnection();
            this.rotateServer();
          } else {
            throw new RefusedError(`Failed to send atomic batch: ${errorMsg}`);
          }
        }
      } catch (e) {
        if (e instanceof RefusedError) throw e;
        super.closeConnection();
        this.rotateServer();
      }

      await new Promise(res => setTimeout(res, currentBackoffMs));
      currentBackoffMs = Math.min(2000, currentBackoffMs * 2);
    }

    throw new Error("Failed to send atomic batch: timeout exhausted");
  }

  public close() {
    this.isClosed = true;
    if (this.sendTimer) clearTimeout(this.sendTimer);
    super.close();
  }
}

export class DRMQConsumer extends DRMQClient {
  private groupId?: string;
  private consumerId: string;
  private subscriptions: string[] = [];
  private localOffsets: Record<string, number> = {};
  public autoCommit: boolean = false;
  private groupMode: boolean;

  constructor(bootstrapServers: string, groupId?: string, consumerId: string = 'ts-consumer-1', security: DRMQSecurityOptions = {}) {
    super(bootstrapServers, security);
    this.groupId = groupId;
    this.consumerId = consumerId;
    this.groupMode = groupId !== undefined;
  }

  public async subscribe(topic: string, fromOffset?: number): Promise<void> {
    if (!this.subscriptions.includes(topic)) {
      this.subscriptions.push(topic);
    }
    
    if (this.groupMode) {
      this.localOffsets[topic] = -1; // Broker manages it
    } else {
      if (fromOffset !== undefined) {
        this.localOffsets[topic] = fromOffset;
      } else {
        this.localOffsets[topic] = await this.fetchOffset(topic);
      }
    }
  }

  public async seekByTime(topic: string, timestamp: number): Promise<void> {
    if (!this.subscriptions.includes(topic)) {
      this.subscriptions.push(topic);
    }
    
    for (let attempt = 0; attempt < this.maxRetries; attempt++) {
      try {
        await this.ensureConnected();
        
        const req = SearchOffsetByTimeRequest.create({
          topic,
          timestamp
        });

        const respBytes = await this.sendEnvelope(
          MessageType.SEARCH_OFFSET_BY_TIME_REQUEST,
          SearchOffsetByTimeRequest.encode(req).finish()
        );

        const resp = SearchOffsetByTimeResponse.decode(respBytes);
        
        if (resp.success) {
          if (resp.offset >= 0) {
            this.localOffsets[topic] = resp.offset;
            if (this.groupMode) {
              await this.commit(topic, resp.offset, false);
            }
          }
          return;
        } else if (await this.tryRedirectToLeader(resp.errorMessage)) {
          continue;
        } else {
          throw new DRMQConnectionError(`Seek by time failed: ${resp.errorMessage}`);
        }
      } catch (err) {
        if (err instanceof DRMQConnectionError && err.message.includes("Seek by time failed")) {
          throw err;
        }
        await this.reconnect();
      }
    }
    throw new DRMQConnectionError(`Failed to seek offset by time after ${this.maxRetries} attempts`);
  }

  public async poll(maxMessages: number = 100, timeoutMs: number = 1000): Promise<StoredMessage[]> {
    for (let attempt = 0; attempt < this.maxRetries; attempt++) {
      try {
        await this.ensureConnected();
        const allMessages: StoredMessage[] = [];

        for (const topic of this.subscriptions) {
          const req = ConsumeRequest.create({
            topic,
            maxMessages,
            timeoutMs
          });

          if (this.groupMode) {
            req.consumerGroup = this.groupId;
            req.consumerId = this.consumerId;
          } else {
            req.fromOffset = this.localOffsets[topic] || 0;
          }

          const respBytes = await this.sendEnvelope(
            MessageType.CONSUME_REQUEST,
            ConsumeRequest.encode(req).finish()
          );

          const resp = ConsumeResponse.decode(respBytes);
          
          if (resp.success) {
            if (resp.messages.length > 0) {
              allMessages.push(...resp.messages);
              const nextOffset = resp.messages[resp.messages.length - 1].offset + 1;
              this.localOffsets[topic] = nextOffset;
              
              if (this.autoCommit && this.groupMode) {
                await this.commit(topic, nextOffset);
              }
            }
          } else if (await this.tryRedirectToLeader(resp.errorMessage)) {
             throw new Error("Redirected to leader"); // Break loop to retry from outer layer
          }
        }

        return allMessages;
      } catch (err) {
        await this.reconnect();
      }
    }
    throw new DRMQConnectionError(`Failed to poll messages after ${this.maxRetries} attempts`);
  }

  private async fetchOffset(topic: string): Promise<number> {
    for (let attempt = 0; attempt < this.maxRetries; attempt++) {
      try {
        await this.ensureConnected();
        const req = FetchOffsetRequest.create({
          consumerGroup: this.groupId || "single-mode-external",
          topic
        });
        
        const respBytes = await this.sendEnvelope(
          MessageType.FETCH_OFFSET_REQUEST,
          FetchOffsetRequest.encode(req).finish()
        );
        
        const resp = FetchOffsetResponse.decode(respBytes);
        
        if (!resp.success && await this.tryRedirectToLeader(resp.errorMessage)) {
          continue;
        }
        
        return Math.max(0, resp.offset);
      } catch (err) {
        await this.reconnect();
      }
    }
    return 0;
  }

  /**
   * Commit an offset. With acknowledge=true (the default) the commit names this consumer and the broker checks it
   * against the leases it granted, rejecting it with LEASE_LOST if there is none. acknowledge=false sets the
   * group's offset directly (used by seeks).
   */
  public async commit(topic: string, nextOffset: number, acknowledge: boolean = true): Promise<void> {
    if (!this.groupMode) {
      throw new Error("Commit offset is only supported in consumer group mode (in single mode, offsets are managed locally by the client)");
    }
    for (let attempt = 0; attempt < this.maxRetries; attempt++) {
      try {
        await this.ensureConnected();
        const req = CommitOffsetRequest.create({
          consumerGroup: this.groupId || "single-mode-external",
          topic,
          offset: nextOffset,
          consumerId: this.groupMode && acknowledge ? this.consumerId : undefined
        });

        const respBytes = await this.sendEnvelope(
          MessageType.COMMIT_OFFSET_REQUEST,
          CommitOffsetRequest.encode(req).finish()
        );

        const resp = CommitOffsetResponse.decode(respBytes);
        
        if (resp.success) {
          this.localOffsets[topic] = nextOffset;
          return;
        } else if (await this.tryRedirectToLeader(resp.errorMessage)) {
          continue;
        }
      } catch (err) {
        await this.reconnect();
      }
    }
  }

  public async nack(topic: string, offset: number): Promise<boolean> {
    if (!this.groupMode) {
      throw new Error("NACK is only supported in consumer group mode");
    }

    for (let attempt = 0; attempt < this.maxRetries; attempt++) {
      try {
        await this.ensureConnected();
        const req = NackRequest.create({
          consumerGroup: this.groupId || "single-mode-external",
          topic,
          offset,
          consumerId: this.groupMode ? this.consumerId : undefined
        });

        const respBytes = await this.sendEnvelope(
          MessageType.NACK_REQUEST,
          NackRequest.encode(req).finish()
        );

        const resp = NackResponse.decode(respBytes);
        
        if (resp.success) {
          return resp.routedToDlq;
        } else if (await this.tryRedirectToLeader(resp.errorMessage)) {
          continue;
        } else {
          throw new DRMQConnectionError(`NACK failed: ${resp.errorMessage}`);
        }
      } catch (err) {
        if (err instanceof DRMQConnectionError && err.message.includes("NACK failed")) {
          throw err;
        }
        await this.reconnect();
      }
    }
    throw new DRMQConnectionError(`Failed to nack message after ${this.maxRetries} attempts`);
  }
}
