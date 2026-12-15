import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import { createStorageConformance } from '@earendil-works/pi-durable/testing';
import { MongoLogStorage } from '../src/index.ts';
import { ctx, startMongo } from './helpers.ts';

const assertions = {
  ok: (v: unknown, m?: string) => assert.ok(v, m),
  strictEqual: (a: unknown, b: unknown) => assert.strictEqual(a, b),
  deepEqual: (a: unknown, b: unknown) => assert.deepStrictEqual(a, b),
  partialDeepEqual: (a: unknown, b: unknown) => assert.partialDeepStrictEqual(a, b),
  greaterThan: (a: number, b: number) => assert.ok(a > b, `${a} > ${b}`),
  rejects: (p: Promise<unknown>, msg: string) => assert.rejects(p, (e: unknown) => String((e as Error)?.message ?? e).includes(msg)),
};

let mongo: Awaited<ReturnType<typeof startMongo>>;
before(async () => { mongo = await startMongo(); });
after(async () => { await mongo.stop(); });

for (const mode of ['immediate', 'deferred'] as const) {
  describe(`conformance (${mode})`, () => {
    const cases = createStorageConformance({
      assertions,
      withStorage: async (use) => {
        const db = mongo.db();
        const st = await MongoLogStorage.open({ db, sessionId: 's1', mode });
        try { await use(st); } finally { await st.close(ctx).catch(() => undefined); await db.dropDatabase(); }
      },
    });
    it('has the 32 cases of pi-durable 1.10', () => assert.equal(cases.length, 32));
    for (const c of cases) it(c.name, () => c.run());
  });
}
