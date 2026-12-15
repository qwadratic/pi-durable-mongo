// Local numbers on a single-node replica set from mongodb-memory-server. Not production: no network, no replication lag.
import { MongoClient } from 'mongodb';
import { MongoMemoryReplSet } from 'mongodb-memory-server';
import { ROOT_CONVERSATION_ID, type StorageWrite } from '@earendil-works/pi-durable';
import { commitWrites } from '@earendil-works/pi-durable/testing';
import { MongoLogStorage } from '../src/index.ts';

const ctx = {} as Parameters<MongoLogStorage['close']>[0];
const rs = process.env.MONGO_URI ? undefined : await MongoMemoryReplSet.create({ replSet: { count: 1 } });
const client = await MongoClient.connect(process.env.MONGO_URI ?? rs!.getUri());
const q = (a: number[], p: number) => a.toSorted((x, y) => x - y)[Math.min(a.length - 1, Math.floor(a.length * p))]!;
const ms = (n: number) => n.toFixed(1);

// A turn: one batch with a user and an assistant message of about 2 KB each.
async function turn(st: MongoLogStorage, i: number): Promise<StorageWrite[]> {
  const w = [];
  for (const who of ['user', 'assistant']) w.push({ type: 'entry', value: { id: await st.mintId(), conversationId: ROOT_CONVERSATION_ID, kind: 'message', text: `${who} ${i} ${'x'.repeat(2000)}` } });
  return w as unknown as StorageWrite[];
}

console.log(`node ${process.version}, mongod ${(await client.db().admin().serverInfo()).version}, ${process.arch}`);
console.log('| turns | mode | commit p50 ms | commit p95 ms | write total ms | open+replay ms |');
console.log('|---|---|---|---|---|---|');
for (const turns of [200, 2000]) {
  for (const mode of ['immediate', 'deferred'] as const) {
    const db = client.db(`bench_${turns}_${mode}`);
    await db.dropDatabase();
    const st = await MongoLogStorage.open({ db, sessionId: 's', mode });
    await commitWrites(st, [{ type: 'conversation', value: { id: ROOT_CONVERSATION_ID } }] as unknown as StorageWrite[], ctx);
    const lat: number[] = [];
    const t0 = performance.now();
    for (let i = 0; i < turns; i++) {
      const w = await turn(st, i);
      const t = performance.now();
      await commitWrites(st, w, ctx);
      lat.push(performance.now() - t);
    }
    await st.close(ctx); // deferred: this is the flush
    const total = performance.now() - t0;
    const t1 = performance.now();
    const again = await MongoLogStorage.open({ db, sessionId: 's' });
    const open = performance.now() - t1;
    await again.close(ctx);
    console.log(`| ${turns} | ${mode} | ${ms(q(lat, 0.5))} | ${ms(q(lat, 0.95))} | ${ms(total)} | ${ms(open)} |`);
  }
}
await client.close();
await rs?.stop();
