import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import { MongoLogStorage, WriterFenced } from '../src/index.ts';
import { conversation, ctx, entry, put, readLog, startMongo, texts } from './helpers.ts';

let mongo: Awaited<ReturnType<typeof startMongo>>;
before(async () => { mongo = await startMongo(); });
after(async () => { await mongo.stop(); });

const count = (db: ReturnType<typeof mongo.db>) => db.collection('pi_batches').countDocuments({ sessionId: 's' });

describe('deferred mode', () => {
  it('commits stay in memory; flush writes them all in one go', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', mode: 'deferred' });
    await put(a, conversation());
    for (let i = 0; i < 10; i++) await put(a, await entry(a, `e${i}`));
    assert.equal(await count(db), 0);
    assert.equal(a.pendingBatches, 11);
    assert.equal((await texts(a)).length, 10, 'reads see memory');
    await a.flush();
    assert.equal(await count(db), 11);
    assert.equal(a.pendingBatches, 0);
    await put(a, await entry(a, 'last'));
    await a.close(ctx); // close flushes
    const b = await MongoLogStorage.open({ db, sessionId: 's' });
    assert.deepEqual(await texts(b), [...Array.from({ length: 10 }, (_, i) => `e${i}`), 'last']);
    assert.equal((await readLog(db, 's')).seqs.length, 12);
  });

  it('a crash before flush loses what was not flushed, and only that', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', mode: 'deferred', leaseMs: 300, leaseRenewMs: 0 });
    await put(a, conversation());
    await put(a, await entry(a, 'flushed'));
    await a.flush();
    await put(a, await entry(a, 'lost-1'));
    await put(a, await entry(a, 'lost-2'));
    // the pod dies here: no flush, no close
    const b = await MongoLogStorage.open({ db, sessionId: 's', acquireTimeoutMs: 3000 });
    assert.deepEqual(await texts(b), ['flushed']);
    await assert.rejects(a.flush(), WriterFenced); // a zombie cannot write its tail later
    assert.deepEqual(await texts(await MongoLogStorage.open({ db, sessionId: 's', force: true })), ['flushed']);
  });

  it('flush by a replaced writer is fenced and writes nothing', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', mode: 'deferred' });
    await put(a, conversation());
    await put(a, await entry(a, 'mine'));
    await MongoLogStorage.open({ db, sessionId: 's', force: true });
    await assert.rejects(a.flush(), WriterFenced);
    assert.equal(await count(db), 0);
  });

  it('a refused batch is reported and is not kept', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', mode: 'deferred' });
    await put(a, conversation());
    const r = await a.commit([conversation()], () => assert.fail('no receipt for a refused batch'), ctx); // the root conversation exists
    assert.equal(r.kind, 'refused');
    assert.equal(a.pendingBatches, 1);
  });
});
