import socket
import ssl
import struct
import time
import random
import threading
import concurrent.futures
import logging
from typing import List, Optional

logger = logging.getLogger(__name__)

import messages_pb2 as pb

class DRMQConnectionError(Exception):
    """Raised when the client cannot connect to the broker."""
    pass

class DRMQAuthenticationError(DRMQConnectionError):
    """The broker refused the token. Every broker will refuse the same token, so connecting is not retried."""
    pass

class DRMQClient:
    """Base class for TCP connection and Protobuf framing.

    ssl_context: pass an ssl.SSLContext (for example ssl.create_default_context(cafile="ca.pem")) to use TLS. The
        broker's certificate must be valid for the host you connect to.
    auth_token: the shared secret for a broker started with --auth-token.
    """
    
    def __init__(self, bootstrap_servers: str, ssl_context: Optional[ssl.SSLContext] = None, auth_token: Optional[str] = None):
        self.ssl_context = ssl_context
        self.auth_token = auth_token or None
        # bootstrap_servers is a comma-separated string like "localhost:9092,localhost:9093"
        self.bootstrap_servers = [s.strip().split(':') for s in bootstrap_servers.split(',')]
        self.current_server_index = random.randint(0, len(self.bootstrap_servers) - 1)
        self.host = self.bootstrap_servers[self.current_server_index][0]
        self.port = int(self.bootstrap_servers[self.current_server_index][1])
        self.sock: Optional[socket.socket] = None
        self.max_retries = 5
        self.sock_lock = threading.RLock()

    def connect(self):
        self._ensure_connected()

    def _ensure_connected(self):
        if self.sock is not None:
            return

        last_exception = None
        total_attempts = self.max_retries * max(1, len(self.bootstrap_servers))

        for _ in range(total_attempts):
            try:
                self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.sock.settimeout(5.0)
                self.sock.connect((self.host, self.port))
                if self.ssl_context is not None:
                    self.sock = self.ssl_context.wrap_socket(self.sock, server_hostname=self.host)
                if self.auth_token:
                    self._authenticate()
                return
            except DRMQAuthenticationError:
                self.close()
                raise
            except Exception as e:
                last_exception = e
                self.close()
                self._rotate_server()
                time.sleep(0.5)
                    
        raise DRMQConnectionError(f"Failed to connect after {total_attempts} attempts. Last error: {last_exception}")

    def _authenticate(self):
        """Sends the token as the first message, as a broker with --auth-token requires."""
        request = pb.AuthRequest()
        request.token = self.auth_token
        envelope = pb.MessageEnvelope()
        envelope.type = pb.MessageType.AUTH_REQUEST
        envelope.payload = request.SerializeToString()
        data = envelope.SerializeToString()
        self.sock.sendall(struct.pack('>I', len(data)) + data)

        length_bytes = self._recv_exactly(4)
        if not length_bytes:
            raise DRMQAuthenticationError("Authentication failed: the broker closed the connection")
        length = struct.unpack('>I', length_bytes)[0]
        if length > 1024 * 1024:
            raise DRMQAuthenticationError("Authentication failed: unexpected reply from the broker")
        reply = pb.MessageEnvelope()
        reply.ParseFromString(self._recv_exactly(length))
        if reply.type != pb.MessageType.AUTH_RESPONSE:
            raise DRMQAuthenticationError("Authentication failed: the broker does not support authentication")
        response = pb.AuthResponse()
        response.ParseFromString(reply.payload)
        if not response.success:
            raise DRMQAuthenticationError("Authentication failed: " + (response.error_message or "invalid token"))

    def _rotate_server(self):
        if len(self.bootstrap_servers) <= 1:
            return
        self.current_server_index = (self.current_server_index + 1) % len(self.bootstrap_servers)
        self.host = self.bootstrap_servers[self.current_server_index][0]
        self.port = int(self.bootstrap_servers[self.current_server_index][1])

    def _reconnect(self):
        self.close()
        self._rotate_server()
        self._ensure_connected()

    def _try_redirect_to_leader(self, error_message: str) -> bool:
        if not error_message or not error_message.startswith("NOT_LEADER:"):
            return False
        
        leader_info = error_message[len("NOT_LEADER:"):]
        if leader_info != "UNKNOWN":
            parts = leader_info.split(":")
            if len(parts) == 2:
                self.host = parts[0]
                self.port = int(parts[1])
                self.close()
                self._ensure_connected()
                return True
        
        self._reconnect()
        return True

    def close(self):
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None

    def _send_envelope(self, msg_type: int, payload_bytes: bytes) -> bytes:
        """Wraps a payload in an envelope, frames it, and sends it, returning the raw response bytes."""
        with self.sock_lock:
            self._ensure_connected()
    
            envelope = pb.MessageEnvelope()
            envelope.type = msg_type
            envelope.payload = payload_bytes
            envelope_bytes = envelope.SerializeToString()
    
            length_prefix = struct.pack('>I', len(envelope_bytes))
            
            self.sock.sendall(length_prefix + envelope_bytes)
    
            resp_len_bytes = self._recv_exactly(4)
            if not resp_len_bytes:
                raise ConnectionError("Broker closed connection")
            resp_len = struct.unpack('>I', resp_len_bytes)[0]
    
            resp_envelope_bytes = self._recv_exactly(resp_len)
            resp_envelope = pb.MessageEnvelope()
            resp_envelope.ParseFromString(resp_envelope_bytes)
            
            return resp_envelope.payload

    def _recv_exactly(self, n: int) -> bytes:
        """Helper to read exactly n bytes from the TCP stream."""
        data = bytearray()
        while len(data) < n:
            packet = self.sock.recv(n - len(data))
            if not packet:
                return None
            data.extend(packet)
        return bytes(data)


class SendResult:
    def __init__(self, success: bool, offset: int = -1, error_message: str = ""):
        self.success = success
        self.offset = offset
        self.error_message = error_message

class PendingMessage:
    def __init__(self, payload: bytes, key: Optional[str], timestamp: int):
        self.payload = payload
        self.key = key
        self.timestamp = timestamp
        self.future = concurrent.futures.Future()
        self.producer_id = 0
        self.sequence = 0
        self.derived = False

class DRMQProducer(DRMQClient):
    """Client for producing messages to the DRMQ cluster with asynchronous batching."""
    
    MAX_ACCUMULATOR_MESSAGES = 100000
    MAX_BATCH_MESSAGES = 10000
    MAX_PAYLOAD_BYTES = 10 * 1024 * 1024

    def __init__(self, bootstrap_servers: str, ssl_context: Optional[ssl.SSLContext] = None, auth_token: Optional[str] = None,
                 idempotent: bool = True, delivery_timeout_ms: int = 30000):
        super().__init__(bootstrap_servers, ssl_context=ssl_context, auth_token=auth_token)
        self.idempotent = idempotent
        self.delivery_timeout_ms = delivery_timeout_ms
        self._seq_lock = threading.Lock()
        self._producer_id = self._new_producer_id()
        self._atomic_producer_id = self._new_producer_id()
        self._next_seq = {}
        self._next_atomic_seq = 1
        self.accumulator = []
        self.accum_lock = threading.Lock()
        self.running = True
        self.send_thread = threading.Thread(target=self._sender_loop, daemon=True, name="drmq-producer-sender")
        self.send_thread.start()

    @staticmethod
    def _new_producer_id() -> int:
        import random
        while True:
            pid = random.SystemRandom().randint(1, 2 ** 63 - 1)
            if pid != 0:
                return pid

    @staticmethod
    def derived_producer_id(source_id: str) -> int:
        h = 0xcbf29ce484222325
        for b in source_id.encode("utf-8"):
            h ^= b
            h = (h * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
        h |= 1 << 63
        return h - (1 << 64) if h >= (1 << 63) else h

    def send_derived(self, topic: str, payload: bytes, key: Optional[str], source_id: str, source_offset: int) -> concurrent.futures.Future:
        pm = PendingMessage(payload, key, int(time.time() * 1000))
        if not self.running:
            pm.future.set_exception(Exception("Producer is closed"))
            return pm.future
        if source_offset < 0:
            pm.future.set_exception(ValueError("source_offset must not be negative"))
            return pm.future
        pm.producer_id = self.derived_producer_id(source_id)
        pm.sequence = source_offset + 1
        pm.derived = True
        with self.accum_lock:
            if len(self.accumulator) >= self.MAX_ACCUMULATOR_MESSAGES:
                pm.future.set_exception(Exception("Producer accumulator is full"))
                return pm.future
            self.accumulator.append((topic, pm))
        return pm.future

    def _stamp_entries(self, topic: str, batch):
        with self._seq_lock:
            for pm in batch:
                if pm.sequence == 0 and self.idempotent:
                    seq = self._next_seq.get(topic, 1)
                    self._next_seq[topic] = seq + 1
                    pm.producer_id = self._producer_id
                    pm.sequence = seq

    def _stamp_batch(self, req, topic: str, count: int):
        with self._seq_lock:
            first = self._next_seq.get(topic, 1)
            self._next_seq[topic] = first + count
            req.producer_id = self._producer_id
            req.first_sequence = first

    def _stamp_atomic(self, req):
        with self._seq_lock:
            req.producer_id = self._atomic_producer_id
            req.sequence = self._next_atomic_seq
            self._next_atomic_seq += 1

    def send(self, topic: str, payload: bytes, key: Optional[str] = None) -> concurrent.futures.Future:
        """Enqueues a message for batching and returns a Future."""
        pm = PendingMessage(payload, key, int(time.time() * 1000))
        if not self.running:
            pm.future.set_exception(Exception("Producer is closed"))
            return pm.future

        with self.accum_lock:
            if len(self.accumulator) >= self.MAX_ACCUMULATOR_MESSAGES:
                pm.future.set_exception(Exception("Producer accumulator is full"))
                return pm.future
            self.accumulator.append((topic, pm))
        return pm.future
        
    def _sender_loop(self):
        while self.running:
            batches = {}
            with self.accum_lock:
                new_acc = []
                for topic, pm in self.accumulator:
                    if topic not in batches:
                        batches[topic] = {"msgs": [], "bytes": 0}
                    b = batches[topic]
                    if len(b["msgs"]) < self.MAX_BATCH_MESSAGES and b["bytes"] + len(pm.payload) <= self.MAX_PAYLOAD_BYTES:
                        b["msgs"].append(pm)
                        b["bytes"] += len(pm.payload)
                    else:
                        new_acc.append((topic, pm))
                self.accumulator = new_acc
            
            if not batches:
                time.sleep(0.005) # 5ms linger
                continue
                
            for topic, batch_data in batches.items():
                self._send_batch_with_retry(topic, batch_data["msgs"])

    def _send_batch_with_retry(self, topic: str, batch: List[PendingMessage]):
        try:
            req = pb.ProduceBatchRequest()
            req.topic = topic
            per_entry = any(pm.derived for pm in batch)
            if per_entry:
                self._stamp_entries(topic, batch)
            for pm in batch:
                entry = req.entries.add()
                entry.payload = pm.payload
                entry.client_timestamp = pm.timestamp
                if pm.key is not None:
                    entry.key = pm.key
                if per_entry and pm.sequence != 0:
                    entry.producer_id = pm.producer_id
                    entry.sequence = pm.sequence
            if self.idempotent and not per_entry:
                self._stamp_batch(req, topic, len(batch))

            envelope_bytes = req.SerializeToString()
        except Exception as e:
            for pm in batch:
                pm.future.set_exception(e)
            return

        delivery_timeout_ms = self.delivery_timeout_ms
        start_ms = int(time.time() * 1000)
        current_backoff_ms = 100
        
        while True:
            if not self.running:
                for pm in batch:
                    pm.future.set_exception(Exception("Producer closed during retry"))
                return
                
            if int(time.time() * 1000) - start_ms > delivery_timeout_ms:
                break
                
            try:
                self._ensure_connected()
                resp_payload = self._send_envelope(pb.MessageType.PRODUCE_BATCH_REQUEST, envelope_bytes)
                
                resp = pb.ProduceBatchResponse()
                resp.ParseFromString(resp_payload)
                
                if resp.success:
                    base_offset = resp.base_offset
                    for i, pm in enumerate(batch):
                        pm.future.set_result(SendResult(True, base_offset + i))
                    return
                else:
                    error_code = resp.error_code
                    error_msg = resp.error_message
                    if error_code == pb.ErrorCode.NOT_LEADER:
                        leader_addr = error_msg[len("NOT_LEADER:"):] if error_msg and error_msg.startswith("NOT_LEADER:") else "UNKNOWN"
                        if leader_addr != "UNKNOWN":
                            parts = leader_addr.split(":")
                            if len(parts) == 2:
                                self.host = parts[0]
                                self.port = int(parts[1])
                                super().close()
                                self._ensure_connected()
                                continue
                        super().close()
                        self._rotate_server()
                    elif error_msg and ("timed out" in error_msg or "Lost leadership" in error_msg or "Raft batch proposal" in error_msg):
                        super().close()
                        self._rotate_server()
                    else:
                        for pm in batch:
                            pm.future.set_result(SendResult(False, -1, error_msg))
                        return
            except Exception as e:
                logger.warning("Network error during batch send, retrying (%s): %s",
                               "the broker ignores a message it already stored" if self.idempotent else "may duplicate the message", e)
                super().close()
                self._rotate_server()
                
            time.sleep(current_backoff_ms / 1000.0)
            current_backoff_ms = min(2000, current_backoff_ms * 2)
            
        for pm in batch:
            pm.future.set_exception(Exception("Failed to send batch: timeout exhausted"))

    def send_atomic(self, topic_messages: dict) -> concurrent.futures.Future:
        """
        Atomically sends messages to multiple topics in a single Raft entry.
        topic_messages: a dict mapping topic name to payload bytes.
        """
        future = concurrent.futures.Future()
        if len(topic_messages) < 2:
            future.set_exception(ValueError("send_atomic() requires at least 2 topics"))
            return future

        def _do_send():
            try:
                req = pb.AtomicProduceRequest()
                for topic, payload in topic_messages.items():
                    slice = req.slices.add()
                    slice.topic = topic
                    entry = slice.entries.add()
                    entry.payload = payload
                    entry.client_timestamp = int(time.time() * 1000)
                if self.idempotent:
                    self._stamp_atomic(req)

                envelope_bytes = req.SerializeToString()
            except Exception as e:
                future.set_exception(e)
                return

            delivery_timeout_ms = self.delivery_timeout_ms
            start_ms = int(time.time() * 1000)
            current_backoff_ms = 100

            while True:
                if not self.running:
                    future.set_exception(Exception("Producer closed during retry"))
                    return

                if int(time.time() * 1000) - start_ms > delivery_timeout_ms:
                    break

                try:
                    self._ensure_connected()
                    resp_payload = self._send_envelope(pb.MessageType.ATOMIC_PRODUCE_REQUEST, envelope_bytes)
                    
                    resp = pb.AtomicProduceResponse()
                    resp.ParseFromString(resp_payload)

                    if resp.success:
                        future.set_result(dict(resp.base_offsets))
                        return
                    else:
                        error_code = resp.error_code
                        error_msg = resp.error_message
                        if error_code == pb.ErrorCode.NOT_LEADER or (error_msg and error_msg.startswith("NOT_LEADER")):
                            leader_addr = error_msg[len("NOT_LEADER:"):] if error_msg and error_msg.startswith("NOT_LEADER:") else "UNKNOWN"
                            if leader_addr != "UNKNOWN":
                                parts = leader_addr.split(":")
                                if len(parts) == 2:
                                    self.host = parts[0]
                                    self.port = int(parts[1])
                                    super(DRMQProducer, self).close()
                                    self._ensure_connected()
                                    continue
                            super(DRMQProducer, self).close()
                            self._rotate_server()
                        elif error_msg and ("timed out" in error_msg or "Lost leadership" in error_msg or "Raft batch proposal" in error_msg):
                            super(DRMQProducer, self).close()
                            self._rotate_server()
                        else:
                            future.set_exception(Exception(f"Failed to send atomic batch: {error_msg}"))
                            return
                except Exception as e:
                    logger.warning("Network error during atomic send: %s", e)
                    super(DRMQProducer, self).close()
                    self._rotate_server()
                    
                time.sleep(current_backoff_ms / 1000.0)
                current_backoff_ms = min(2000, current_backoff_ms * 2)

            future.set_exception(Exception("Failed to send atomic batch: timeout exhausted"))

        threading.Thread(target=_do_send, daemon=True, name="drmq-producer-atomic-sender").start()
        return future

    def close(self):
        self.running = False
        if self.send_thread and self.send_thread.is_alive():
            self.send_thread.join(timeout=5.0)
            
        with self.accum_lock:
            for topic, pm in self.accumulator:
                pm.future.set_exception(Exception("Producer closed before send"))
            self.accumulator.clear()
            
        super().close()


class DRMQConsumer(DRMQClient):
    """Client for consuming messages from the DRMQ cluster."""
    
    def __init__(self, bootstrap_servers: str, group_id: Optional[str] = None, consumer_id: str = "py-consumer-1",
                 ssl_context: Optional[ssl.SSLContext] = None, auth_token: Optional[str] = None):
        super().__init__(bootstrap_servers, ssl_context=ssl_context, auth_token=auth_token)
        self.group_id = group_id
        self.consumer_id = consumer_id
        self.subscriptions = []
        self.local_offsets = {}
        self.auto_commit = False
        self.group_mode = group_id is not None

    def subscribe(self, topic: str, from_offset: Optional[int] = None):
        """Subscribe to a topic. Fetches committed offset from broker if needed."""
        if topic not in self.subscriptions:
            self.subscriptions.append(topic)

        if self.group_mode:
            self.local_offsets[topic] = -1 # Broker manages it
        else:
            if from_offset is not None:
                self.local_offsets[topic] = from_offset
            else:
                self.local_offsets[topic] = self._fetch_offset(topic)

    def seek_by_time(self, topic: str, timestamp: int):
        """
        Subscribe to a topic, starting from the first message at or after the given timestamp.
        Overrides the current offset for the topic.
        """
        if topic not in self.subscriptions:
            self.subscriptions.append(topic)
            
        for _ in range(self.max_retries):
            try:
                self._ensure_connected()
                req = pb.SearchOffsetByTimeRequest()
                req.topic = topic
                req.timestamp = timestamp
                
                resp_payload = self._send_envelope(pb.MessageType.SEARCH_OFFSET_BY_TIME_REQUEST, req.SerializeToString())
                resp = pb.SearchOffsetByTimeResponse()
                resp.ParseFromString(resp_payload)
                
                if resp.success:
                    if resp.offset >= 0:
                        self.local_offsets[topic] = resp.offset
                        if self.group_mode:
                            self.commit(topic, resp.offset, acknowledge=False)
                        logger.info(f"Subscribed to topic '{topic}' from time-based offset {resp.offset}")
                    else:
                        logger.warning(f"Could not find any offset for topic '{topic}' at or after timestamp {timestamp}")
                    return
                elif self._try_redirect_to_leader(resp.error_message):
                    continue
                else:
                    raise DRMQConnectionError(f"Seek by time failed: {resp.error_message}")
            except Exception as e:
                if isinstance(e, DRMQConnectionError) and "Seek by time failed" in str(e):
                    raise
                self._reconnect()
                
        raise DRMQConnectionError(f"Failed to seek offset by time after {self.max_retries} attempts")

    def poll(self, max_messages: int = 100, timeout_ms: int = 1000) -> List[pb.StoredMessage]:
        """Poll the broker for new messages across all subscribed topics."""
        for _ in range(self.max_retries):
            try:
                self._ensure_connected()
                all_messages = []
                
                for topic in self.subscriptions:
                    req = pb.ConsumeRequest()
                    req.topic = topic
                    req.max_messages = max_messages
                    req.timeout_ms = timeout_ms
                    
                    if self.group_mode:
                        req.consumer_group = self.group_id
                        req.consumer_id = self.consumer_id
                    else:
                        req.from_offset = self.local_offsets.get(topic, 0)

                    resp_payload = self._send_envelope(pb.MessageType.CONSUME_REQUEST, req.SerializeToString())
                    resp = pb.ConsumeResponse()
                    resp.ParseFromString(resp_payload)
                    
                    if resp.success:
                        all_messages.extend(resp.messages)
                        if resp.messages:
                            next_offset = resp.messages[-1].offset + 1
                            self.local_offsets[topic] = next_offset
                            if self.auto_commit and self.group_mode:
                                self.commit(topic, next_offset)
                    elif self._try_redirect_to_leader(resp.error_message):
                        # Break and retry the entire poll loop on the new leader
                        raise ConnectionError("Redirected to leader")
                    else:
                        print(f"POLL ERROR from broker: {resp.error_message}")
                        raise DRMQConnectionError(f"Poll failed: {resp.error_message}")

                return all_messages
            except Exception:
                self._reconnect()
                
        raise DRMQConnectionError(f"Failed to poll messages after {self.max_retries} attempts")

    def _fetch_offset(self, topic: str) -> int:
        for _ in range(self.max_retries):
            try:
                self._ensure_connected()
                req = pb.FetchOffsetRequest()
                req.consumer_group = self.group_id or "single-mode-external"
                req.topic = topic
                
                resp_payload = self._send_envelope(pb.MessageType.FETCH_OFFSET_REQUEST, req.SerializeToString())
                resp = pb.FetchOffsetResponse()
                resp.ParseFromString(resp_payload)
                
                if not resp.success and self._try_redirect_to_leader(resp.error_message):
                    continue

                return max(0, resp.offset)
            except Exception:
                self._reconnect()
                
        return 0

    def commit(self, topic: str, offset: int, acknowledge: bool = True):
        """Commit an offset back to the broker.

        acknowledge=True (the default) names this consumer, so the broker checks the commit against the leases it
        granted and rejects it with LEASE_LOST if there is none. acknowledge=False sets the group's offset
        directly (used by seeks)."""
        if not self.group_mode:
            raise RuntimeError("Commit offset is only supported in consumer group mode (in single mode, offsets are managed locally by the client)")
        for _ in range(self.max_retries):
            try:
                self._ensure_connected()
                req = pb.CommitOffsetRequest()
                req.consumer_group = self.group_id or "single-mode-external"
                req.topic = topic
                req.offset = offset
                if self.group_mode and acknowledge:
                    req.consumer_id = self.consumer_id
                
                resp_payload = self._send_envelope(pb.MessageType.COMMIT_OFFSET_REQUEST, req.SerializeToString())
                resp = pb.CommitOffsetResponse()
                resp.ParseFromString(resp_payload)
                
                if resp.success:
                    self.local_offsets[topic] = offset
                    return
                elif self._try_redirect_to_leader(resp.error_message):
                    continue
                    
            except Exception:
                self._reconnect()

    def nack(self, topic: str, offset: int) -> bool:
        """
        Explicitly reject (NACK) an offset back to the broker.
        Returns True if the message was routed to the DLQ, False if it was requeued.
        """
        if not self.group_mode:
            raise RuntimeError("NACK is only supported in consumer group mode")
            
        for _ in range(self.max_retries):
            try:
                self._ensure_connected()
                req = pb.NackRequest()
                req.consumer_group = self.group_id or "single-mode-external"
                req.topic = topic
                req.offset = offset
                if self.group_mode:
                    req.consumer_id = self.consumer_id
                
                resp_payload = self._send_envelope(pb.MessageType.NACK_REQUEST, req.SerializeToString())
                resp = pb.NackResponse()
                resp.ParseFromString(resp_payload)
                
                if resp.success:
                    return resp.routed_to_dlq
                elif self._try_redirect_to_leader(resp.error_message):
                    continue
                else:
                    raise DRMQConnectionError(f"NACK failed: {resp.error_message}")
                    
            except Exception as e:
                if isinstance(e, DRMQConnectionError) and "NACK failed" in str(e):
                    raise
                self._reconnect()
        raise DRMQConnectionError(f"Failed to nack message after {self.max_retries} attempts")

# ==========================================
# Example Usage 
# ==========================================
if __name__ == "__main__":
    servers = "localhost:9092,localhost:9093"
    
    # 1. Producer Example
    print("--- Testing Producer ---")
    producer = DRMQProducer(servers)
    try:
        producer.connect()
        res = producer.send("python-topic", b"Hello from Python!").result()
        if res.success:
            print(f"Message sent successfully at offset {res.offset}")
        else:
            print(f"Failed to send: {res.error_message}")
            
        print("\n--- Testing Atomic Producer ---")
        batch = {
            "python-topic-1": b"Atomic message 1",
            "python-topic-2": b"Atomic message 2"
        }
        atomic_res = producer.send_atomic(batch).result(timeout=10)
        print(f"Atomic commit successful! Base offsets: {atomic_res}")
        
    except Exception as e:
        print(f"Producer error: {e}")
    finally:
        producer.close()

    # 2. Consumer Example (Group Mode)
    print("\n--- Testing Consumer ---")
    consumer = DRMQConsumer(servers, group_id="python-workers")
    consumer.auto_commit = True  # Enable auto-commit!
    try:
        consumer.connect()
        consumer.subscribe("python-topic")
        
        print("Polling for messages...")
        messages = consumer.poll(max_messages=10, timeout_ms=5000)
        for msg in messages:
            print(f"Received (offset {msg.offset}): {msg.payload.decode('utf-8')}")
            
    except Exception as e:
        print(f"Consumer error: {e}")
    finally:
        consumer.close()
