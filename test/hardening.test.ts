import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import { MongoClient } from 'mongodb';
import { MongoLogStorage, StoragePoisoned, WriterFenced } from '../src/index.ts';
import { conversation, ctx, entry, put, readLog, startMongo } from './helpers.ts';

let mongo: Awaited<ReturnType<typeof startMongo>>;
before(async () => { mongo = await startMongo(); });
after(async () => { await mongo.stop(); });

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const MB = 1024 * 1024;

describe('deferred close never drops pending batches silently', () => {
  it('renew tick saw the takeover: flush is StoragePoisoned(cause WriterFenced), close throws WriterFenced', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', mode: 'deferred', leaseRenewMs: 30 });
    await put(a, conversation());
    await put(a, await entry(a, 'unflushed'));
    await MongoLogStorage.open({ db, sessionId: 's', force: true });
    await sleep(300); // several renew ticks: the failure is set before close()
    await assert.rejects(a.flush(), (e: unknown) => e instanceof StoragePoisoned && e.cause instanceof WriterFenced);
    await assert.rejects(a.close(ctx), WriterFenced);
    assert.equal(await db.collection('pi_batches').countDocuments({ sessionId: 's' }), 0);
  });

  it('close() throws WriterFenced when the renew tick saw the takeover and flush was never called', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', mode: 'deferred', leaseRenewMs: 30 });
    await put(a, conversation());
    await put(a, await entry(a, 'unflushed'));
    await MongoLogStorage.open({ db, sessionId: 's', force: true });
    await sleep(300);
    await assert.rejects(a.close(ctx), WriterFenced);
  });

  it('a failed flush keeps the tail; close() then throws StoragePoisoned', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', mode: 'deferred', leaseRenewMs: 0 });
    await put(a, conversation());
    await db.collection('pi_batches').insertOne({ sessionId: 's', seq: 1, part: 0, parts: 1, epoch: 0, at: new Date(), data: null });
    await assert.rejects(a.flush(), /E11000|duplicate/i);
    assert.equal(a.pendingBatches, 1);
    await assert.rejects(a.close(ctx), StoragePoisoned);
  });

  it('nothing pending after a failure: close() stays quiet', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', mode: 'deferred', leaseRenewMs: 30 });
    await put(a, conversation());
    await a.flush();
    await MongoLogStorage.open({ db, sessionId: 's', force: true });
    await sleep(300);
    await a.close(ctx);
  });
});

describe('fence terms and the unique index', () => {
  it('a foreign bump of lastSeq between turns fences the next commit and writes nothing', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', leaseRenewMs: 0 });
    await put(a, conversation());
    await put(a, await entry(a, 'one'));
    await db.collection<{ _id: string }>('pi_sessions').updateOne({ _id: 's' }, { $set: { lastSeq: 7 } }); // same epoch, log moved
    await assert.rejects(async () => put(a, await entry(a, 'two')), WriterFenced);
    assert.deepEqual((await readLog(db, 's')).seqs, [1, 2]);
    assert.equal((await db.collection<{ _id: string; lastSeq: number }>('pi_sessions').findOne({ _id: 's' }))!.lastSeq, 7, 'session counter untouched');
  });

  it('open creates the unique {sessionId, seq, part} index and the database refuses a duplicate', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', leaseRenewMs: 0 });
    await put(a, conversation());
    const idx = (await db.collection('pi_batches').listIndexes().toArray()).find((i) => JSON.stringify(i.key) === '{"sessionId":1,"seq":1,"part":1}');
    assert.equal(idx?.unique, true);
    const doc = { sessionId: 's', seq: 1, part: 0, parts: 1, epoch: 9, at: new Date(), data: null };
    await assert.rejects(db.collection('pi_batches').insertOne(doc), /E11000/);
  });
});

describe('receipts come after the commit', () => {
  it('the receipt callback runs after commitTransaction succeeded', async () => {
    const db = mongo.db();
    const mc = await MongoClient.connect(mongo.uri, { monitorCommands: true });
    const events: string[] = [];
    mc.on('commandSucceeded', (ev: { commandName: string }) => { if (ev.commandName === 'commitTransaction') events.push('committed'); });
    const a = await MongoLogStorage.open({ db: mc.db(db.databaseName), sessionId: 's', leaseRenewMs: 0 });
    await a.commit([conversation()], () => events.push('receipt'), ctx);
    await a.commit([await entry(a, 'x')], () => events.push('receipt'), ctx);
    await a.close(ctx);
    await mc.close();
    assert.deepEqual(events, ['committed', 'receipt', 'committed', 'receipt']);
  });
});

describe('a multi-part batch is atomic', () => {
  it('failure on part 2 rolls back parts 0 and 1 and leaves lastSeq alone', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 'p', partBytes: MB, leaseRenewMs: 0 });
    await put(a, conversation());
    await db.collection('pi_batches').insertOne({ sessionId: 'p', seq: 2, part: 2, parts: 99, epoch: 0, at: new Date(), data: null }); // clash on the third part
    await assert.rejects(async () => put(a, await entry(a, 'q'.repeat(3 * MB))), /E11000|duplicate/i);
    const left = await db.collection('pi_batches').find({ sessionId: 'p', seq: 2 }).toArray();
    assert.deepEqual(left.map((d) => d.part), [2], 'only the planted document: parts 0 and 1 rolled back');
    assert.equal((await db.collection<{ _id: string; lastSeq: number }>('pi_sessions').findOne({ _id: 'p' }))!.lastSeq, 1);
  });
});
