// Checks, against a stand-in broker, that the producer numbers its messages and that a resend carries the same numbers.
//
//   npm test
const { test } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');

const { DRMQProducer, derivedProducerId } = require('../dist/client');
const { BinaryReader } = require('@bufbuild/protobuf/wire');
const m = require('../dist/messages');

function decodeBatchRaw(bytes) {
  const reader = new BinaryReader(bytes);
  const out = { producerId: 0n, firstSequence: 0n, entries: [] };
  while (reader.pos < reader.len) {
    const [field, wire] = reader.tag();
    if (field === 2) {
      const entryReader = new BinaryReader(reader.bytes());
      const entry = { producerId: 0n, sequence: 0n };
      while (entryReader.pos < entryReader.len) {
        const [f, w] = entryReader.tag();
        if (f === 4) entry.producerId = entryReader.int64();
        else if (f === 5) entry.sequence = entryReader.int64();
        else entryReader.skip(w);
      }
      out.entries.push(entry);
    } else if (field === 3) out.producerId = reader.int64();
    else if (field === 4) out.firstSequence = reader.int64();
    else reader.skip(wire);
  }
  return out;
}

/** Answers produce requests; the first `failFirst` get a retriable error. */
function fakeBroker({ failFirst = 0, alwaysFail = false } = {}) {
  const requests = [];
  const entries = [];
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
          const req = decodeBatchRaw(env.payload);
          entries.push(req.entries);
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
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve({ server, requests, entries, port: server.address().port })));
}

async function withProducer(opts, fn, configure = () => {}) {
  const broker = await fakeBroker(opts);
  const producer = new DRMQProducer(`127.0.0.1:${broker.port}`);
  configure(producer);
  try {
    await fn(producer, broker.requests, broker.entries);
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

test('the derived producer id matches the Java client', () => {
  const expected = {
    'billing:orders': -7165562714835557733n,
    'pipe-group:pipe-in': -330570195072257899n,
    'a': -5808556873153909620n,
    '': -3750763034362895579n,
    '\u00fcn\u00ef:\u00a9': -4700164551221607007n,
  };
  for (const [source, want] of Object.entries(expected)) {
    assert.equal(derivedProducerId(source), want, source);
  }
});

test('sendDerived numbers the output by the input offset', async () => {
  await withProducer({}, async (producer, requests, entries) => {
    const res = await producer.sendDerived('out', Buffer.from('x'), undefined, 'billing:orders', 41);
    assert.equal(res.success, true);
    assert.deepEqual(entries[0], [{ producerId: derivedProducerId('billing:orders'), sequence: 42n }]);
    assert.equal(requests[0].producerId, 0);
    assert.equal(requests[0].seq, 0);
  });
});

test('a sendDerived resend keeps the same stamp', async () => {
  await withProducer({ failFirst: 1 }, async (producer, requests, entries) => {
    const res = await producer.sendDerived('out', Buffer.from('x'), undefined, 'src', 7);
    assert.equal(res.success, true);
    assert.equal(entries.length, 2);
    assert.deepEqual(entries[0], entries[1]);
    assert.equal(entries[0][0].sequence, 8n);
  });
});

test('plain messages beside derived ones are still numbered', async () => {
  await withProducer({}, async (producer, requests, entries) => {
    const results = await Promise.all([
      producer.sendDerived('out', Buffer.from('d'), undefined, 'src', 3),
      producer.send('out', Buffer.from('p')),
    ]);
    assert.ok(results.every((r) => r.success));
    assert.equal(entries.length, 1);
    const [first, second] = entries[0];
    assert.deepEqual(first, { producerId: derivedProducerId('src'), sequence: 4n });
    assert.ok(second.producerId > 0n);
    assert.equal(second.sequence, 1n);
    assert.equal(requests[0].producerId, 0);
  });
});

test('sendDerived refuses a negative offset', async () => {
  await withProducer({}, async (producer) => {
    await assert.rejects(producer.sendDerived('out', Buffer.from('x'), undefined, 'src', -1));
  });
});
