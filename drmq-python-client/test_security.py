"""
Runs the real broker (the shaded jar from `./mvnw package`) with TLS and a token and checks the Python client
against it. Skipped when the jar or java is not available.

    python -m unittest test_security
"""
import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
import unittest

from drmq_client import DRMQAuthenticationError, DRMQConnectionError, DRMQConsumer, DRMQProducer

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
JAR = os.path.join(ROOT, "drmq-broker", "target", "drmq-broker.jar")
TLS_DIR = os.path.join(ROOT, "drmq-integration-tests", "src", "test", "resources", "tls")
CERT = os.path.join(TLS_DIR, "server-cert.pem")
KEY = os.path.join(TLS_DIR, "server-key.pem")
PORT = 19994
TOKEN = "s3cret-token"


@unittest.skipUnless(shutil.which("java") and os.path.exists(JAR), "needs java and the broker jar")
class SecurityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="drmq-py-sec-")
        cls.log = open(os.path.join(cls.dir, "broker.log"), "w")
        cls.broker = subprocess.Popen(
            ["java", "-jar", JAR, "--port", str(PORT), "--data-dir", os.path.join(cls.dir, "data"),
             "--metrics-disabled", "--tls-cert", CERT, "--tls-key", KEY, "--auth-token", TOKEN],
            stdout=cls.log, stderr=subprocess.STDOUT)
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                socket.create_connection(("localhost", PORT), timeout=1).close()
                return
            except OSError:
                time.sleep(0.2)
        cls.tearDownClass()
        raise RuntimeError("broker did not start")

    @classmethod
    def tearDownClass(cls):
        cls.broker.terminate()
        try:
            cls.broker.wait(timeout=10)
        except subprocess.TimeoutExpired:
            cls.broker.kill()
        cls.log.close()
        shutil.rmtree(cls.dir, ignore_errors=True)

    def trusting(self):
        return ssl.create_default_context(cafile=CERT)

    def test_right_token_over_tls_produces_and_consumes(self):
        topic = "py-sec-%d" % int(time.time() * 1000)
        producer = DRMQProducer("localhost:%d" % PORT, ssl_context=self.trusting(), auth_token=TOKEN)
        try:
            producer.connect()
            producer.send(topic, b"hello").result(timeout=20)
        finally:
            producer.close()
        consumer = DRMQConsumer("localhost:%d" % PORT, group_id=None, ssl_context=self.trusting(), auth_token=TOKEN)
        try:
            consumer.connect()
            consumer.subscribe(topic, 0)
            messages = []
            for _ in range(10):
                messages += consumer.poll(10, 500)
                if messages:
                    break
            self.assertEqual([b"hello"], [m.payload for m in messages])
        finally:
            consumer.close()

    def test_wrong_token_is_refused_without_retrying(self):
        consumer = DRMQConsumer("localhost:%d" % PORT, group_id=None, ssl_context=self.trusting(), auth_token="nope")
        started = time.time()
        with self.assertRaises(DRMQAuthenticationError):
            consumer.connect()
        self.assertLess(time.time() - started, 5, "a refused token should fail at once, not after the retry loop")
        consumer.close()

    def test_no_token_cannot_use_the_broker(self):
        consumer = DRMQConsumer("localhost:%d" % PORT, group_id=None, ssl_context=self.trusting())
        consumer.max_retries = 1
        try:
            consumer.connect()  # TLS works, but the broker closes the connection on the first real request
            with self.assertRaises(Exception):
                consumer.subscribe("t", 0)
                consumer.poll(1, 200)
        finally:
            consumer.close()

    def test_a_client_that_does_not_trust_the_certificate_refuses_to_connect(self):
        consumer = DRMQConsumer("localhost:%d" % PORT, group_id=None, ssl_context=ssl.create_default_context(), auth_token=TOKEN)
        consumer.max_retries = 1
        with self.assertRaises(DRMQConnectionError):
            consumer.connect()
        consumer.close()


if __name__ == "__main__":
    unittest.main()
