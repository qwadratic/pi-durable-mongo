// A second "pod": writes until it is fenced, prints each receipt, exits 0 after FENCED.
import { MongoClient } from 'mongodb';
import { MongoLogStorage, WriterFenced } from '../src/index.ts';
import { conversation, ctx, entry, put } from './helpers.ts';

const [uri, dbName, sessionId] = process.argv.slice(2) as [string, string, string];
const client = await MongoClient.connect(uri);
const st = await MongoLogStorage.open({ db: client.db(dbName), sessionId, writerId: 'child' });
await put(st, conversation());
console.log('receipt 1');
for (let i = 0; ; i++) {
  try {
    await st.commit([await entry(st, `child-${i}`)], (_i, seq) => console.log(`receipt ${seq}`), ctx);
  } catch (e) {
    console.log(e instanceof WriterFenced ? 'FENCED' : `ERROR ${String(e)}`);
    await client.close();
    process.exit(e instanceof WriterFenced ? 0 : 1);
  }
  await new Promise((r) => setTimeout(r, 10));
}
