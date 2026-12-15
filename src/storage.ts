import { randomUUID } from 'node:crypto';
import { Binary, type ClientSession, type Collection, type Db } from 'mongodb';
import { MemoryStorage, type CommitResult, type Id, type Seq, type Storage, type StorageWrite } from '@earendil-works/pi-durable';
import { BatchTooLarge, LogCorrupt, SessionLeaseHeld, StoragePoisoned, WriterFenced } from './errors.ts';

type Context = Parameters<Storage['close']>[0];

export interface MongoLogStorageOptions {
  db: Db;
  /** One session is one log. */
  sessionId: string;
  /** Name of this writer in `pi_sessions.owner`. Default: random per open. */
  writerId?: string;
  /**
   * `immediate` (default): a receipt is given only after the batch is in Mongo.
   * `deferred`: commits live in memory; `flush()` and `close()` write them in one transaction.
   * A crash before the flush loses everything since the last flush.
   */
  mode?: 'immediate' | 'deferred';
  /** Lease length in ms (default 30 000). Commits and the renewal timer extend it. */
  leaseMs?: number;
  /** Renewal period in ms (default leaseMs / 3). 0 turns the timer off. */
  leaseRenewMs?: number;
  /** Take the session even if another writer holds a live lease. The old writer is fenced. */
  force?: boolean;
  /** Retry the claim every 100 ms for this long when a live lease blocks it (default 0: fail at once). */
  acquireTimeoutMs?: number;
  /** One batch above this many bytes (JSON) is refused with `BatchTooLarge` (default 64 MiB). */
  maxBatchBytes?: number;
  /** A batch is cut into parts of at most this many bytes, one Mongo document each (default 12 MiB, under the 16 MiB limit). */
  partBytes?: number;
  collections?: { sessions?: string; batches?: string };
}

interface SessionDoc {
  _id: string;
  epoch: number;
  lastSeq: number;
  owner: string;
  leaseUntil: Date;
}
interface BatchDoc {
  sessionId: string;
  seq: number;
  part: number;
  parts: number;
  epoch: number;
  at: Date;
  data: Binary;
}
interface Logged {
  seq: number;
  data: Buffer;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
// Server clock, so pods with skewed clocks agree on the lease. Needs MongoDB 5.0 ($dateAdd).
const leaseExpr = (ms: number) => ({ $dateAdd: { startDate: '$$NOW', unit: 'millisecond', amount: ms } });

const READS = [
  'conversation', 'scanConversations', 'entry', 'findLatestHeadMarker', 'scanEntries', 'task', 'scanTasks',
  'submission', 'scanSubmissions', 'submissionByRequest', 'findDocument', 'document', 'scanDocuments',
] as const;

// eslint-disable-next-line @typescript-eslint/no-unsafe-declaration-merging, @typescript-eslint/no-empty-object-type
export interface MongoLogStorage extends Pick<Storage, (typeof READS)[number]> {}

// eslint-disable-next-line @typescript-eslint/no-unsafe-declaration-merging
export class MongoLogStorage implements Storage {
  /** Open a session: claim it with a new epoch and replay its log into memory. */
  static async open(options: MongoLogStorageOptions): Promise<MongoLogStorage> {
    const { db, sessionId } = options;
    const writerId = options.writerId ?? randomUUID();
    const leaseMs = options.leaseMs ?? 30_000;
    if ((options.partBytes ?? 0) > 15 * 1024 * 1024) throw new RangeError('partBytes must stay under 15 MiB (Mongo document limit is 16 MiB)');
    const sessions = db.collection<SessionDoc>(options.collections?.sessions ?? 'pi_sessions');
    const batches = db.collection<BatchDoc>(options.collections?.batches ?? 'pi_batches');
    await batches.createIndex({ sessionId: 1, seq: 1, part: 1 }, { unique: true });
    await sessions.updateOne({ _id: sessionId }, { $setOnInsert: { epoch: 0, lastSeq: 0, owner: '', leaseUntil: new Date(0) } }, { upsert: true });
    const deadline = Date.now() + (options.acquireTimeoutMs ?? 0);
    for (;;) {
      const claimed = await sessions.findOneAndUpdate(
        { _id: sessionId, ...(options.force ? {} : { $expr: { $or: [{ $lte: ['$leaseUntil', '$$NOW'] }, { $eq: ['$owner', writerId] }] } }) },
        [{ $set: { epoch: { $add: ['$epoch', 1] }, owner: writerId, claimedAt: '$$NOW', leaseUntil: leaseExpr(leaseMs) } }],
        { returnDocument: 'after' },
      );
      if (claimed) {
        const memory = new MemoryStorage();
        try { await replay(batches, sessionId, claimed.lastSeq, memory); } catch (error) {
          await sessions.updateOne({ _id: sessionId, epoch: claimed.epoch }, [{ $set: { leaseUntil: '$$NOW' } }]).catch(() => undefined); // do not hold the lease of a session we cannot read
          throw error;
        }
        return new MongoLogStorage(options, { sessions, batches, writerId, leaseMs, epoch: claimed.epoch, lastSeq: claimed.lastSeq, memory });
      }
      if (Date.now() >= deadline) throw new SessionLeaseHeld(`session ${sessionId} is leased by another writer`, sessionId);
      await sleep(100);
    }
  }

  readonly sessionId: string;
  readonly writerId: string;
  readonly epoch: number;
  readonly mode: 'immediate' | 'deferred';
  private readonly db: Db;
  private readonly sessions: Collection<SessionDoc>;
  private readonly batches: Collection<BatchDoc>;
  private readonly memory: MemoryStorage;
  private readonly leaseMs: number;
  private readonly maxBatchBytes: number;
  private readonly partBytes: number;
  private readonly timer?: NodeJS.Timeout;
  private nextSeq: number;
  private durableSeq: number;
  private pending: Logged[] = [];
  private barrier: Promise<void> = Promise.resolve();
  private failure?: unknown;
  private closed = false;

  private constructor(
    o: MongoLogStorageOptions,
    s: { sessions: Collection<SessionDoc>; batches: Collection<BatchDoc>; writerId: string; leaseMs: number; epoch: number; lastSeq: number; memory: MemoryStorage },
  ) {
    this.db = o.db;
    this.sessionId = o.sessionId;
    this.mode = o.mode ?? 'immediate';
    this.sessions = s.sessions;
    this.batches = s.batches;
    this.writerId = s.writerId;
    this.leaseMs = s.leaseMs;
    this.epoch = s.epoch;
    this.memory = s.memory;
    this.durableSeq = s.lastSeq;
    this.nextSeq = s.lastSeq + 1;
    this.maxBatchBytes = o.maxBatchBytes ?? 64 * 1024 * 1024;
    this.partBytes = o.partBytes ?? 12 * 1024 * 1024;
    const every = o.leaseRenewMs ?? Math.floor(s.leaseMs / 3);
    if (every > 0) this.timer = setInterval(() => void this.renew(), every).unref();
  }

  /** Batches applied in memory and not yet in Mongo (always 0 in `immediate` mode). */
  get pendingBatches(): number {
    return this.pending.length;
  }

  async commit(batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void, _context: Context): Promise<CommitResult> {
    if (this.mode === 'deferred') {
      this.usable();
      const { result, added } = this.apply(batches);
      this.pending.push(...added);
      added.forEach((b, i) => receive(i, b.seq as Seq));
      return result;
    }
    const run = this.barrier.then(async () => {
      this.usable();
      const { result, added } = this.apply(batches);
      await this.persist(added);
      added.forEach((b, i) => receive(i, b.seq as Seq));
      return result;
    });
    this.barrier = run.then(() => undefined, () => undefined);
    return run;
  }

  // Check and apply in memory, one batch after another; stop at the first refusal.
  private apply(batches: readonly (readonly StorageWrite[])[]) {
    const added: Logged[] = [];
    let refused: { error: unknown } | undefined;
    for (const writes of batches) {
      try {
        const prepared = this.memory.prepareCommit(writes, this.nextSeq as Seq);
        const data = Buffer.from(JSON.stringify(prepared.writes));
        if (data.length > this.maxBatchBytes) throw new BatchTooLarge(prepared.seq, data.length, this.maxBatchBytes);
        prepared.apply();
        this.nextSeq = prepared.seq + 1;
        added.push({ seq: prepared.seq, data });
      } catch (error) {
        if (error instanceof BatchTooLarge) { this.failure = error; throw error; }
        refused = { error };
        break;
      }
    }
    const result: CommitResult = refused ? { kind: 'refused', stored: added.length, refused: refused.error } : { kind: 'stored', stored: added.length };
    return { result, added };
  }

  /** Write `logged` (which must follow `durableSeq`) in one transaction; the epoch and lastSeq checks fence old writers. */
  private async persist(logged: Logged[]): Promise<void> {
    if (logged.length === 0) return;
    const from = this.durableSeq;
    const to = logged.at(-1)!.seq;
    const docs: BatchDoc[] = logged.flatMap(({ seq, data }) => {
      const parts = Math.max(1, Math.ceil(data.length / this.partBytes));
      return Array.from({ length: parts }, (_, part) => ({
        sessionId: this.sessionId, seq, part, parts, epoch: this.epoch, at: new Date(),
        data: new Binary(data.subarray(part * this.partBytes, (part + 1) * this.partBytes)),
      }));
    });
    const session: ClientSession = this.db.client.startSession();
    try {
      await session.withTransaction(async () => {
        const r = await this.sessions.updateOne(
          { _id: this.sessionId, epoch: this.epoch, lastSeq: from },
          [{ $set: { lastSeq: to, leaseUntil: leaseExpr(this.leaseMs) } }],
          { session },
        );
        if (r.matchedCount !== 1) throw new WriterFenced(`session ${this.sessionId} was claimed by a newer writer (epoch ${this.epoch})`);
        await this.batches.insertMany(docs, { session });
      });
      this.durableSeq = to;
    } catch (error) {
      this.failure = error;
      throw error;
    } finally {
      await session.endSession();
    }
  }

  /** `deferred` mode: write every pending batch in one transaction. `immediate` mode: wait for commits in flight. */
  flush(): Promise<void> {
    const run = this.barrier.then(async () => {
      this.usable();
      const logged = this.pending;
      this.pending = [];
      try { await this.persist(logged); } catch (error) { this.pending = logged; throw error; }
    });
    this.barrier = run.then(() => undefined, () => undefined);
    return run;
  }

  private async renew(): Promise<void> {
    if (this.closed || this.failure) return;
    try {
      const r = await this.sessions.updateOne({ _id: this.sessionId, epoch: this.epoch }, [{ $set: { leaseUntil: leaseExpr(this.leaseMs) } }]);
      if (r.matchedCount !== 1) this.failure = new WriterFenced(`session ${this.sessionId} was claimed by a newer writer (epoch ${this.epoch})`);
    } catch { /* network blip: the next tick retries, a failed commit is what poisons */ }
  }

  private usable(): void {
    if (this.closed) throw new Error('storage is closed');
    if (this.failure) throw this.failure instanceof StoragePoisoned ? this.failure : new StoragePoisoned('storage failed, reopen the session', { cause: this.failure });
  }

  /** Reads wait for a commit in flight, so they never see what is not durable. */
  async settled(): Promise<void> {
    for (;;) { const b = this.barrier; await b; if (b === this.barrier) break; }
    this.usable();
  }

  async mintId<I extends Id<string>>(): Promise<I> {
    this.usable();
    return this.memory.mintId<I>();
  }

  async close(context: Context): Promise<void> {
    if (this.closed) return;
    await this.barrier;
    let flushError: unknown;
    if (this.mode === 'deferred' && !this.failure) await this.flush().catch((e: unknown) => { flushError = e; });
    // A failure that was set earlier (a fence seen by the renew tick, a failed flush) skips the flush: do not lose the tail silently.
    else if (this.mode === 'deferred' && this.pending.length > 0) {
      flushError = this.failure instanceof WriterFenced ? this.failure : new StoragePoisoned(`close(): ${this.pending.length} unflushed batches were lost, storage had failed`, { cause: this.failure });
    }
    this.closed = true;
    clearInterval(this.timer);
    // Hand the lease back so the next open does not wait; only if the epoch is still ours.
    await this.sessions.updateOne({ _id: this.sessionId, epoch: this.epoch }, [{ $set: { leaseUntil: '$$NOW' } }]).catch(() => undefined);
    await this.memory.close(context);
    if (flushError) throw flushError;
  }
}

for (const m of READS) {
  (MongoLogStorage.prototype as unknown as Record<string, unknown>)[m] = async function (this: MongoLogStorage, ...args: unknown[]) {
    await this.settled();
    return (this as unknown as { memory: Record<string, (...a: unknown[]) => unknown> }).memory[m]!(...args);
  };
}

async function replay(batches: Collection<BatchDoc>, sessionId: string, lastSeq: number, memory: MemoryStorage): Promise<void> {
  let seq = 0;
  let parts: Buffer[] = [];
  for await (const d of batches.find({ sessionId, seq: { $lte: lastSeq } }, { readPreference: 'primary' }).sort({ seq: 1, part: 1 })) {
    if (d.seq !== seq + (parts.length === 0 ? 1 : 0) || d.part !== parts.length) throw new LogCorrupt(`session ${sessionId}: unexpected seq ${d.seq} part ${d.part} after seq ${seq}`);
    seq = d.seq;
    parts.push(Buffer.from(d.data.buffer));
    if (parts.length === d.parts) {
      memory.prepareCommit(JSON.parse(Buffer.concat(parts).toString()) as StorageWrite[], seq as Seq).apply();
      parts = [];
    }
  }
  if (parts.length > 0 || seq !== lastSeq) throw new LogCorrupt(`session ${sessionId}: log ends at seq ${seq}, session says ${lastSeq}`);
}
