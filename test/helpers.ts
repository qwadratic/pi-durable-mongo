import assert from 'node:assert/strict';
import { MongoClient, type Db } from 'mongodb';
import { MongoMemoryReplSet } from 'mongodb-memory-server';
import { ROOT_CONVERSATION_ID, type Storage, type StorageWrite } from '@earendil-works/pi-durable';
import { commitWrites } from '@earendil-works/pi-durable/testing';

export const ctx = {} as Parameters<Storage['close']>[0];

export async function startMongo() {
  const rs = await MongoMemoryReplSet.create({ replSet: { count: 1 } });
  const client = await MongoClient.connect(rs.getUri());
  let n = 0;
  return {
    uri: rs.getUri(),
    client,
    /** A fresh database per call. */
    db: (): Db => client.db(`t_${process.pid}_${n++}`),
    stop: async () => { await client.close(); await rs.stop(); },
  };
}

export const conversation = (): StorageWrite[] => [{ type: 'conversation', value: { id: ROOT_CONVERSATION_ID } } as unknown as StorageWrite];

export async function entry(st: Storage, text: string): Promise<StorageWrite[]> {
  const id = await st.mintId();
  return [{ type: 'entry', value: { id, conversationId: ROOT_CONVERSATION_ID, kind: 'message', text } } as unknown as StorageWrite];
}

export const put = (st: Storage, writes: StorageWrite[]) => commitWrites(st, writes, ctx);

/** The log of one session as stored: asserts seq 1..n, each once, all parts present. */
export async function readLog(db: Db, sessionId: string, batches = 'pi_batches') {
  const docs = await db.collection(batches).find({ sessionId }).sort({ seq: 1, part: 1 }).toArray();
  const seqs: number[] = [];
  for (const d of docs) {
    if (d.part === 0) seqs.push(d.seq);
    assert.equal(d.seq, seqs.at(-1), 'part follows its own seq');
  }
  assert.deepEqual(seqs, seqs.map((_, i) => i + 1), 'log has no gaps and no duplicates');
  return { seqs, docs };
}

export async function texts(st: Storage): Promise<string[]> {
  const page = await st.scanEntries({ conversationId: ROOT_CONVERSATION_ID, order: 'ascending' } as never, 1000, undefined, ctx);
  return page.items.map((e) => (e as unknown as { text: string }).text);
}
