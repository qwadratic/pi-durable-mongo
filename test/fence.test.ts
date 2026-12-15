import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { after, before, describe, it } from 'node:test';
import { MongoLogStorage, SessionLeaseHeld, StoragePoisoned, WriterFenced } from '../src/index.ts';
import { conversation, ctx, entry, put, readLog, startMongo, texts } from './helpers.ts';

let mongo: Awaited<ReturnType<typeof startMongo>>;
before(async () => { mongo = await startMongo(); });
after(async () => { await mongo.stop(); });

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('fence', () => {
  it('a writer that was replaced cannot append, even before the new writer wrote', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's', writerId: 'A' });
    await put(a, conversation());
    await put(a, await entry(a, 'a1'));
    const b = await MongoLogStorage.open({ db, sessionId: 's', writerId: 'B', force: true });
    assert.equal(b.epoch, a.epoch + 1);
    assert.deepEqual(await texts(b), ['a1']);
    await assert.rejects(async () => put(a, await entry(a, 'a2-after-fence')), WriterFenced);
    await assert.rejects(a.mintId(), StoragePoisoned); // poisoned: every later call fails
    await put(b, await entry(b, 'b1'));
    const c = await MongoLogStorage.open({ db, sessionId: 's', writerId: 'C', force: true });
    assert.deepEqual(await texts(c), ['a1', 'b1']);
    assert.equal((await readLog(db, 's')).seqs.length, 3);
  });

  it('mintId stays above every stored id after reopen', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's' });
    await put(a, conversation());
    const ids: string[] = [];
    for (let i = 0; i < 5; i++) { const w = await entry(a, `e${i}`); ids.push((w[0] as unknown as { value: { id: string } }).value.id); await put(a, w); }
    await a.close(ctx);
    const b = await MongoLogStorage.open({ db, sessionId: 's' });
    const num = (id: unknown) => BigInt(String(id).replace(/\D/g, ''));
    const next = num(await b.mintId());
    assert.ok(ids.every((id) => next > num(id)), `${next} above ${ids}`);
  });

  it('a session is also cut off at the log level: a gap in the stored log is LogCorrupt', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's' });
    await put(a, conversation());
    await put(a, await entry(a, 'x'));
    await put(a, await entry(a, 'y'));
    await a.close(ctx);
    await db.collection('pi_batches').deleteOne({ sessionId: 's', seq: 2 });
    await assert.rejects(MongoLogStorage.open({ db, sessionId: 's' }), { name: 'LogCorrupt' });
  });
});

describe('lease', () => {
  it('a live lease blocks open; close hands it back', async () => {
    const db = mongo.db();
    const a = await MongoLogStorage.open({ db, sessionId: 's' });
    await assert.rejects(MongoLogStorage.open({ db, sessionId: 's' }), SessionLeaseHeld);
    await a.close(ctx);
    await (await MongoLogStorage.open({ db, sessionId: 's' })).close(ctx);
  });

  it('eight pods race for one fresh session: exactly one wins', async () => {
    const db = mongo.db();
    const r = await Promise.allSettled(Array.from({ length: 8 }, (_, i) => MongoLogStorage.open({ db, sessionId: 'race', writerId: `p${i}` })));
    assert.equal(r.filter((x) => x.status === 'fulfilled').length, 1);
    for (const x of r) if (x.status === 'rejected') assert.ok(x.reason instanceof SessionLeaseHeld, String(x.reason));
  });

  it('renewal keeps the lease past leaseMs; a dead writer loses it after leaseMs', async () => {
    const db = mongo.db();
    const live = await MongoLogStorage.open({ db, sessionId: 'live', leaseMs: 600, leaseRenewMs: 100 });
    await sleep(1500);
    await assert.rejects(MongoLogStorage.open({ db, sessionId: 'live' }), SessionLeaseHeld);
    await live.close(ctx);

    const dead = await MongoLogStorage.open({ db, sessionId: 'dead', leaseMs: 400, leaseRenewMs: 0 }); // a pod that froze: no renewal, no close
    await put(dead, conversation());
    await assert.rejects(MongoLogStorage.open({ db, sessionId: 'dead' }), SessionLeaseHeld);
    const next = await MongoLogStorage.open({ db, sessionId: 'dead', acquireTimeoutMs: 3000 }); // waits for the expiry
    assert.equal(next.epoch, dead.epoch + 1);
    await assert.rejects(async () => put(dead, await entry(dead, 'zombie')), WriterFenced);
    await put(next, await entry(next, 'alive'));
    assert.deepEqual(await texts(next), ['alive']);
    await readLog(db, 'dead');
  });

  it('two writers in one process, taking turns by force: no gaps, no duplicates, every receipt is in the log', async () => {
    const db = mongo.db();
    const receipts: number[] = [];
    const run = async (writerId: string, rounds: number) => {
      for (let i = 0; i < rounds; i++) {
        const st = await MongoLogStorage.open({ db, sessionId: 'turns', writerId, force: true });
        try {
          for (let j = 0; j < 25; j++) { // until fenced, or 25 batches
            const r = await st.commit([await entry(st, `${writerId}-${i}-${j}`)], (_i, seq) => receipts.push(seq), ctx).catch((e: unknown) => e);
            if (r instanceof Error) { assert.ok(r instanceof WriterFenced, String(r)); break; }
          }
        } finally { await st.close(ctx).catch(() => undefined); }
      }
    };
    await Promise.all([run('A', 4), run('B', 4)]);
    const { seqs } = await readLog(db, 'turns');
    assert.deepEqual([...receipts].sort((a, b) => a - b), seqs);
  });

  it('two processes: the old writer is fenced, its receipts are in the log, the log is whole', async () => {
    const db = mongo.db();
    const child = spawn(process.execPath, ['--experimental-strip-types', 'test/child-writer.ts', mongo.uri, db.databaseName, 'proc'], { stdio: ['ignore', 'pipe', 'inherit'] });
    let out = '';
    child.stdout.on('data', (d: Buffer) => { out += d.toString(); });
    const exited = new Promise<number | null>((r) => child.on('exit', r));
    while ((out.match(/receipt/g) ?? []).length < 5) await sleep(20);
    const b = await MongoLogStorage.open({ db, sessionId: 'proc', writerId: 'parent', force: true });
    assert.equal(await exited, 0, out);
    assert.match(out, /FENCED/);
    await put(b, await entry(b, 'parent'));
    const { seqs } = await readLog(db, 'proc');
    const childSeqs = [...out.matchAll(/receipt (\d+)/g)].map((m) => Number(m[1]));
    assert.ok(childSeqs.every((s) => seqs.includes(s)), 'every receipt of the child is durable');
    assert.equal((await texts(b)).at(-1), 'parent');
    assert.ok(seqs.length >= 6);
  });
});
