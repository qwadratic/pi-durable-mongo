import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import { BatchTooLarge, MongoLogStorage, StoragePoisoned } from '../src/index.ts';
import { conversation, ctx, entry, put, readLog, startMongo, texts } from './helpers.ts';

let mongo: Awaited<ReturnType<typeof startMongo>>;
before(async () => { mongo = await startMongo(); });
after(async () => { await mongo.stop(); });

const MB = 1024 * 1024;

describe('large batches (Mongo documents stop at 16 MB)', () => {
  it('a 30 MB batch is cut into parts, replays whole, and each part fits a document', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's' });
    await put(a, conversation());
    const big = 'y'.repeat(30 * MB);
    await put(a, await entry(a, big));
    await put(a, await entry(a, 'after'));
    await a.close(ctx);
    const { seqs, docs } = await readLog(db, 's');
    assert.deepEqual(seqs, [1, 2, 3]);
    assert.equal(docs.filter((d) => d.seq === 2).length, 3, '30 MB in 12 MB parts');
    const b = await MongoLogStorage.open({ db, sessionId: 's' });
    assert.deepEqual((await texts(b)).map((t) => t.length), [30 * MB, 5]);
  });

  it('a batch over maxBatchBytes is refused with BatchTooLarge, nothing is written, reopen works', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', maxBatchBytes: 1 * MB });
    await put(a, conversation());
    await put(a, await entry(a, 'small'));
    await assert.rejects(async () => put(a, await entry(a, 'z'.repeat(2 * MB))), (e: unknown) => e instanceof BatchTooLarge && /over maxBatchBytes 1048576/.test(e.message));
    await assert.rejects(a.mintId(), StoragePoisoned);
    await a.close(ctx);
    assert.equal((await readLog(db, 's')).seqs.length, 2);
    const b = await MongoLogStorage.open({ db, sessionId: 's' });
    assert.deepEqual(await texts(b), ['small']);
  });
});
