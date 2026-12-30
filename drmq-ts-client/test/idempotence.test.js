// Checks, against a stand-in broker, that the producer numbers its messages and that a resend carries the same numbers.
//
//   npm test
const { test } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');

const { DRMQProducer } = require('../dist/client');
const m = require('../dist/messages');

/** Answers produce requests; the first `failFirst` get a retriable error. */
function fakeBroker({ failFirst = 0, alwaysFail = false } = {}) {
  const requests = [];
  const server = net.createServer((socket) => {
    let buf = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) break;
        const env = m.MessageEnvelope.decode(buf.subarray(4, 4 + len));
        buf = buf.subarray(4 + len);
        let respType, respBytes;
        if (env.type === m.MessageType.PRODUCE_BATCH_REQUEST) {
          const req = m.ProduceBatchRequest.decode(env.payload);
          requests.push({ kind: 'batch', producerId: Number(req.producerId), seq: Number(req.firstSequence) });
          const fail = alwaysFail || requests.length <= failFirst;
          respType = m.MessageType.PRODUCE_BATCH_RESPONSE;
          respBytes = m.ProduceBatchResponse.encode(fail
            ? { success: false, baseOffset: 0, count: 0, errorMessage: 'Raft batch proposal timed out; entry may still commit', errorCode: m.ErrorCode.UNKNOWN_ERROR }
            : { success: true, baseOffset: 0, count: req.entries.length, errorMessage: '', errorCode: m.ErrorCode.NONE }).finish();
        } else if (env.type === m.MessageType.ATOMIC_PRODUCE_REQUEST) {
          const req = m.AtomicProduceRequest.decode(env.payload);
          requests.push({ kind: 'atomic', producerId: Number(req.producerId), seq: Number(req.sequence) });
          const fail = requests.length <= failFirst;
          const baseOffsets = {};
          for (const s of req.slices) baseOffsets[s.topic] = 0;
          respType = m.MessageType.ATOMIC_PRODUCE_RESPONSE;
          respBytes = m.AtomicProduceResponse.encode(fail
            ? { success: false, baseOffsets: {}, errorMessage: 'Raft batch proposal timed out; entry may still commit', errorCode: m.ErrorCode.UNKNOWN_ERROR }
            : { success: true, baseOffsets, errorMessage: '', errorCode: m.ErrorCode.NONE }).finish();
        } else {
          return;
        }
        const out = m.MessageEnvelope.encode({ type: respType, payload: respBytes, correlationId: env.correlationId }).finish();
        const prefix = Buffer.alloc(4);
        prefix.writeUInt32BE(out.length, 0);
        socket.write(Buffer.concat([prefix, out]));
      }
    });
  });
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve({ server, requests, port: server.address().port })));
}

async function withProducer(opts, fn, configure = () => {}) {
  const broker = await fakeBroker(opts);
  const producer = new DRMQProducer(`127.0.0.1:${broker.port}`);
  configure(producer);
  try {
    await fn(producer, broker.requests);
  } finally {
    producer.close();
    broker.server.close();
  }
}

test('a resend carries the same producer id and sequence', async () => {
  await withProducer({ failFirst: 1 }, async (producer, requests) => {
    const res = await producer.send('t', Buffer.from('hello'));
    assert.equal(res.success, true);
    assert.equal(requests.length, 2);
    assert.notEqual(requests[0].producerId, 0);
    assert.equal(requests[0].seq, 1);
    assert.deepEqual(requests[0], requests[1], 'the resend must carry the same numbers');
  });
});

test('messages are numbered in order per topic under one id', async () => {
  await withProducer({}, async (producer, requests) => {
    for (let i = 0; i < 3; i++) await producer.send('t', Buffer.from('m'));
    assert.deepEqual(requests.map((r) => r.seq), [1, 2, 3]);
    assert.equal(new Set(requests.map((r) => r.producerId)).size, 1);
  });
});

test('an atomic resend carries the same numbers, under a different id from ordinary sends', async () => {
  await withProducer({ failFirst: 1 }, async (producer, requests) => {
    await producer.sendAtomic({ a: Buffer.from('1'), b: Buffer.from('2') });
    assert.deepEqual(requests[0], requests[1]);
    await producer.send('t', Buffer.from('m'));
    assert.notEqual(requests[requests.length - 1].producerId, requests[0].producerId);
  });
});

test('idempotent = false sends no numbers', async () => {
  await withProducer({}, async (producer, requests) => {
    await producer.send('t', Buffer.from('m'));
    assert.equal(requests[0].producerId, 0);
    assert.equal(requests[0].seq, 0);
  }, (p) => { p.idempotent = false; });
});

test('the broker error reaches the caller after the delivery timeout', async () => {
  await withProducer({ alwaysFail: true }, async (producer) => {
    await assert.rejects(producer.send('t', Buffer.from('m')));
  }, (p) => { p.deliveryTimeoutMs = 600; });
});
