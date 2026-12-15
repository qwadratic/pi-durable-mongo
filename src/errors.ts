/** Another writer claimed the session (newer epoch) or the log moved under us. The run on this storage is over; reopen. */
export class WriterFenced extends Error {
  override name = 'WriterFenced';
}

/** A storage call failed once; every later call rejects with this. Reopen the session: replay shows what is durable. */
export class StoragePoisoned extends Error {
  override name = 'StoragePoisoned';
}

/** `open` found a live lease held by another writer. Wait until `leaseUntil`, pass `acquireTimeoutMs`, or `force`. */
export class SessionLeaseHeld extends Error {
  override name = 'SessionLeaseHeld';
  readonly sessionId: string;
  constructor(message: string, sessionId: string) {
    super(message);
    this.sessionId = sessionId;
  }
}

/** One batch is bigger than `maxBatchBytes`. Nothing of it was written; the storage is poisoned. */
export class BatchTooLarge extends Error {
  override name = 'BatchTooLarge';
  readonly seq: number;
  readonly bytes: number;
  readonly limit: number;
  constructor(seq: number, bytes: number, limit: number) {
    super(`batch seq ${seq} is ${bytes} bytes, over maxBatchBytes ${limit}`);
    this.seq = seq;
    this.bytes = bytes;
    this.limit = limit;
  }
}

/** The stored log has a gap, a missing part or a wrong length. */
export class LogCorrupt extends Error {
  override name = 'LogCorrupt';
}
