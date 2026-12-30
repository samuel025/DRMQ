// Runs the real broker (the shaded jar from `./mvnw package`) with TLS and a token and checks the TypeScript client
// against it. Skipped when the jar or java is not available.
//
//   npm test
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn, spawnSync } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');

const { DRMQProducer, DRMQConsumer, DRMQAuthenticationError, DRMQConnectionError } = require('../dist/client');

const ROOT = path.resolve(__dirname, '..', '..');
const JAR = path.join(ROOT, 'drmq-broker', 'target', 'drmq-broker.jar');
const TLS_DIR = path.join(ROOT, 'drmq-integration-tests', 'src', 'test', 'resources', 'tls');
const CERT = path.join(TLS_DIR, 'server-cert.pem');
const KEY = path.join(TLS_DIR, 'server-key.pem');
const PORT = 19993;
const TOKEN = 's3cret-token';

const hasJava = spawnSync('java', ['-version']).status === 0;
const skip = !(hasJava && fs.existsSync(JAR)) ? 'needs java and the broker jar' : false;

let broker;
let dir;

function waitForPort(port, timeoutMs) {
  const end = Date.now() + timeoutMs;
  return new Promise((resolve, reject) => {
    const attempt = () => {
      const s = net.connect(port, 'localhost');
      s.once('connect', () => { s.destroy(); resolve(); });
      s.once('error', () => {
        s.destroy();
        if (Date.now() > end) reject(new Error('broker did not start'));
        else setTimeout(attempt, 200);
      });
    };
    attempt();
  });
}

before(async () => {
  if (skip) return;
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'drmq-ts-sec-'));
  broker = spawn('java', ['-jar', JAR, '--port', String(PORT), '--data-dir', path.join(dir, 'data'),
    '--metrics-disabled', '--tls-cert', CERT, '--tls-key', KEY, '--auth-token', TOKEN], { stdio: 'ignore' });
  await waitForPort(PORT, 30000);
});

after(() => {
  if (broker) broker.kill();
  if (dir) fs.rmSync(dir, { recursive: true, force: true });
});

const trusting = () => ({ ca: fs.readFileSync(CERT) });

test('the right token over TLS produces and consumes', { skip }, async () => {
  const topic = 'ts-sec-' + Date.now();
  const producer = new DRMQProducer(`localhost:${PORT}`, { tls: trusting(), authToken: TOKEN });
  try {
    await producer.connect();
    const result = await producer.send(topic, Buffer.from('hello'));
    assert.equal(result.success, true);
  } finally {
    producer.close();
  }

  const consumer = new DRMQConsumer(`localhost:${PORT}`, undefined, 'c1', { tls: trusting(), authToken: TOKEN });
  try {
    await consumer.connect();
    await consumer.subscribe(topic, 0);
    let messages = [];
    for (let i = 0; i < 10 && messages.length === 0; i++) {
      messages = await consumer.poll(10, 500);
    }
    assert.deepEqual(messages.map((m) => Buffer.from(m.payload).toString()), ['hello']);
  } finally {
    consumer.close();
  }
});

test('a wrong token is refused at once, without retrying', { skip }, async () => {
  const consumer = new DRMQConsumer(`localhost:${PORT}`, undefined, 'c2', { tls: trusting(), authToken: 'nope' });
  const started = Date.now();
  await assert.rejects(() => consumer.connect(), DRMQAuthenticationError);
  assert.ok(Date.now() - started < 5000, 'a refused token should not go through the retry loop');
  consumer.close();
});

test('a client that does not trust the certificate refuses to connect', { skip }, async () => {
  const consumer = new DRMQConsumer(`localhost:${PORT}`, undefined, 'c3', { tls: {}, authToken: TOKEN });
  consumer.maxRetries = 1;
  await assert.rejects(() => consumer.connect(), DRMQConnectionError);
  consumer.close();
});
