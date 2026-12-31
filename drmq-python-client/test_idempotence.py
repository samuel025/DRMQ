"""
Checks, against a stand-in broker, that the producer numbers its messages and that a resend carries the same numbers.

    python -m unittest test_idempotence
"""
import socket
import struct
import threading
import unittest

import messages_pb2 as pb
from drmq_client import DRMQProducer, PendingMessage


class FakeBroker:
    """Answers produce requests; fails the first `fail_first` of them with a retriable error."""

    def __init__(self, fail_first=0, always_fail=False):
        self.fail_first = fail_first
        self.always_fail = always_fail
        self.requests = []
        self.entries = []
        self.srv = socket.socket()
        self.srv.bind(("127.0.0.1", 0))
        self.srv.listen(5)
        self.port = self.srv.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                conn, _ = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _read(self, conn, n):
        data = b""
        while len(data) < n:
            chunk = conn.recv(n - len(data))
            if not chunk:
                return None
            data += chunk
        return data

    def _serve(self, conn):
        while True:
            head = self._read(conn, 4)
            if not head:
                return
            env = pb.MessageEnvelope()
            env.ParseFromString(self._read(conn, struct.unpack(">I", head)[0]))
            if env.type == pb.MessageType.PRODUCE_BATCH_REQUEST:
                req = pb.ProduceBatchRequest()
                req.ParseFromString(env.payload)
                self.requests.append(("batch", req.producer_id, req.first_sequence))
                self.entries.append([(e.producer_id, e.sequence) for e in req.entries])
                resp = pb.ProduceBatchResponse(success=True, base_offset=0, count=len(req.entries))
                if self.always_fail or len(self.requests) <= self.fail_first:
                    resp = pb.ProduceBatchResponse(success=False, error_message="Raft batch proposal timed out; entry may still commit",
                                                   error_code=pb.ErrorCode.UNKNOWN_ERROR)
                out_type = pb.MessageType.PRODUCE_BATCH_RESPONSE
            elif env.type == pb.MessageType.ATOMIC_PRODUCE_REQUEST:
                req = pb.AtomicProduceRequest()
                req.ParseFromString(env.payload)
                self.requests.append(("atomic", req.producer_id, req.sequence))
                resp = pb.AtomicProduceResponse(success=True)
                for sl in req.slices:
                    resp.base_offsets[sl.topic] = 0
                if len(self.requests) <= self.fail_first:
                    resp = pb.AtomicProduceResponse(success=False, error_message="Raft batch proposal timed out; entry may still commit")
                out_type = pb.MessageType.ATOMIC_PRODUCE_RESPONSE
            else:
                return
            out = pb.MessageEnvelope(type=out_type, payload=resp.SerializeToString(), correlation_id=env.correlation_id)
            data = out.SerializeToString()
            conn.sendall(struct.pack(">I", len(data)) + data)

    def close(self):
        self.srv.close()


class IdempotenceTest(unittest.TestCase):
    def test_derived_producer_id_matches_the_java_client(self):
        expected = {
            "billing:orders": -7165562714835557733,
            "pipe-group:pipe-in": -330570195072257899,
            "a": -5808556873153909620,
            "": -3750763034362895579,
            "\u00fcn\u00ef:\u00a9": -4700164551221607007,
        }
        for source, want in expected.items():
            self.assertEqual(DRMQProducer.derived_producer_id(source), want, source)

    def test_send_derived_numbers_the_output_by_the_input_offset(self):
        broker = FakeBroker()
        producer = DRMQProducer(f"127.0.0.1:{broker.port}")
        try:
            self.assertTrue(producer.send_derived("out", b"x", None, "billing:orders", 41).result(timeout=15).success)
            self.assertEqual(broker.entries[0], [(DRMQProducer.derived_producer_id("billing:orders"), 42)])
            self.assertEqual(broker.requests[0][1:], (0, 0))
        finally:
            producer.close()
            broker.close()

    def test_send_derived_resend_keeps_the_same_stamp(self):
        broker = FakeBroker(fail_first=1)
        producer = DRMQProducer(f"127.0.0.1:{broker.port}")
        try:
            self.assertTrue(producer.send_derived("out", b"x", None, "src", 7).result(timeout=15).success)
            self.assertEqual(len(broker.entries), 2)
            self.assertEqual(broker.entries[0], broker.entries[1])
            self.assertEqual(broker.entries[0][0][1], 8)
        finally:
            producer.close()
            broker.close()

    def test_plain_messages_beside_derived_ones_are_still_numbered(self):
        broker = FakeBroker()
        producer = DRMQProducer(f"127.0.0.1:{broker.port}")
        try:
            derived = PendingMessage(b"d", None, 0)
            derived.producer_id, derived.sequence, derived.derived = DRMQProducer.derived_producer_id("src"), 4, True
            plain = PendingMessage(b"p", None, 0)
            producer._send_batch_with_retry("out", [derived, plain])
            self.assertEqual(len(broker.entries), 1)
            first, second = broker.entries[0]
            self.assertEqual(first, (DRMQProducer.derived_producer_id("src"), 4))
            self.assertGreater(second[0], 0)
            self.assertEqual(second[1], 1)
            self.assertEqual(broker.requests[0][1:], (0, 0))
        finally:
            producer.close()
            broker.close()

    def test_send_derived_rejects_a_negative_offset(self):
        broker = FakeBroker()
        producer = DRMQProducer(f"127.0.0.1:{broker.port}")
        try:
            with self.assertRaises(ValueError):
                producer.send_derived("out", b"x", None, "src", -1).result(timeout=5)
        finally:
            producer.close()
            broker.close()

    def test_a_resend_carries_the_same_producer_id_and_sequence(self):
        broker = FakeBroker(fail_first=1)
        producer = DRMQProducer(f"127.0.0.1:{broker.port}")
        try:
            result = producer.send("t", b"hello").result(timeout=15)
            self.assertTrue(result.success)
            self.assertEqual(len(broker.requests), 2)
            first, second = broker.requests
            self.assertNotEqual(first[1], 0)
            self.assertEqual(first[2], 1)
            self.assertEqual(first, second, "the resend must carry the same numbers")
        finally:
            producer.close()
            broker.close()

    def test_messages_are_numbered_in_order_per_topic(self):
        broker = FakeBroker()
        producer = DRMQProducer(f"127.0.0.1:{broker.port}")
        try:
            for _ in range(3):
                producer.send("t", b"m").result(timeout=15)
            seqs = [r[2] for r in broker.requests]
            ids = {r[1] for r in broker.requests}
            self.assertEqual(seqs, [1, 2, 3])
            self.assertEqual(len(ids), 1)
        finally:
            producer.close()
            broker.close()

    def test_an_atomic_resend_carries_the_same_numbers_under_its_own_id(self):
        broker = FakeBroker(fail_first=1)
        producer = DRMQProducer(f"127.0.0.1:{broker.port}")
        try:
            producer.send_atomic({"a": b"1", "b": b"2"}).result(timeout=15)
            first, second = broker.requests[0], broker.requests[1]
            self.assertEqual(first, second)
            self.assertNotEqual(first[1], 0)
            producer.send("t", b"m").result(timeout=15)
            self.assertNotEqual(broker.requests[-1][1], first[1], "atomic and ordinary sends use different ids")
        finally:
            producer.close()
            broker.close()

    def test_disabled_sends_no_numbers(self):
        broker = FakeBroker()
        producer = DRMQProducer(f"127.0.0.1:{broker.port}", idempotent=False)
        try:
            producer.send("t", b"m").result(timeout=15)
            self.assertEqual(broker.requests[0][1:], (0, 0))
        finally:
            producer.close()
            broker.close()

    def test_the_broker_error_reaches_the_caller_after_the_delivery_timeout(self):
        broker = FakeBroker(always_fail=True)
        producer = DRMQProducer(f"127.0.0.1:{broker.port}", delivery_timeout_ms=600)
        try:
            with self.assertRaises(Exception):
                producer.send("t", b"m").result(timeout=15)
        finally:
            producer.close()
            broker.close()


if __name__ == "__main__":
    unittest.main()
