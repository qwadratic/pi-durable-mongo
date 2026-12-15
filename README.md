# pi-durable-mongo

MongoDB storage for [`@earendil-works/pi-durable`](https://www.npmjs.com/package/@earendil-works/pi-durable). It stores a session as a log of batches, fences old writers by epoch, and works with several pods.

Status: alpha, not published to npm. Tested against pi-durable 1.10.0 and MongoDB 7.0 (replica set).

## Install

```sh
npm install pi-durable-mongo @earendil-works/pi-durable@1.10.0 mongodb
```

Needs Node 22+, MongoDB 5.0+ as a replica set (transactions; `$dateAdd` for the lease), and the same minor version of pi-durable (peer `~1.10.0`). The log stores pi-durable's own write records, so each pi-durable minor needs a conformance run before you upgrade.

## Use

```ts
import { MongoClient } from 'mongodb';
import { MongoLogStorage } from 'pi-durable-mongo';

const client = await MongoClient.connect(process.env.MONGO_URI!);
const storage = await MongoLogStorage.open({
  db: client.db('agents'),
  sessionId: 'run-42',          // one session = one log = one writer at a time
  mode: 'immediate',            // or 'deferred', see below
});
// pass `storage` to Harness.open(storage, ...) as any other Storage
await storage.close(context);   // deferred mode: this writes the memory out
```

`open` claims the session (a new epoch), then replays the stored log into memory. All reads are served from memory. Open one storage per session and keep it for the life of the run.

## Choose a mode

| | `immediate` (default) | `deferred` |
|---|---|---|
| Receipt to pi-durable | after the batch is in Mongo (majority-committed transaction) | at once, from memory |
| Commit latency | one Mongo transaction per commit (local p50 5 to 8 ms) | about 0 ms |
| Pod crash | loses nothing that was receipted | **loses the whole run since the last `flush()`** |
| Mongo writes | one per commit | one transaction per `flush()` / `close()` |
| Use when | a run must survive a crash or be resumed by another pod | a run can be repeated from its input, and you want the log only at the end |

In `deferred` mode pi-durable is told a commit is durable when it is not. That is the point of the mode and its cost. Call `flush()` at points you cannot afford to lose; `close()` flushes. If the pod dies, or another pod takes the session first, the unflushed batches are gone. The fence still applies: a flush by a replaced writer writes nothing and throws `WriterFenced`. If the renewal timer saw the takeover first, `flush()` throws `StoragePoisoned` (its `cause` is the `WriterFenced`), and `close()` throws `WriterFenced`. `close()` also throws `StoragePoisoned` when the storage had failed earlier and unflushed batches remain: it never drops them silently.

## Guarantees

- **Receipts after durable.** In `immediate` mode `receive(index, seq)` runs only after the transaction committed.
- **One writer per session.** `pi_sessions` holds `{_id, epoch, lastSeq, owner, claimedAt, leaseUntil}`. Every write is one transaction that updates the session with the filter `{epoch, lastSeq: <previous>}` and inserts the batches. A writer whose epoch is old, or whose view of `lastSeq` is stale, matches nothing, gets `WriterFenced`, and writes nothing.
- **Log without gaps or duplicates.** `pi_batches` has a unique index on `{sessionId, seq, part}`; `open` checks that seqs run 1..`lastSeq` and throws `LogCorrupt` otherwise.
- **`mintId` is monotonic** across reopen, because replay goes through `MemoryStorage`.
- **Failure poisons.** After any failed commit, flush or detected fence every call rejects with `StoragePoisoned` (or throws the original error). An unknown outcome (connection lost mid-commit) is handled the same way: reopen, and replay shows what is durable.

## Several pods

A pod opens a session with a lease (`leaseMs`, default 30 s, server clock). Commits and a timer (every `leaseMs / 3`) extend it; `close()` releases it.

- `open` while another writer holds a live lease throws `SessionLeaseHeld`. `acquireTimeoutMs` waits for it to run out.
- A dead pod stops renewing; after `leaseMs` another pod opens the session with a higher epoch. If the dead pod wakes up, its next write throws `WriterFenced`.
- `force: true` takes the session at once. Use it only when you know the other writer is dead or must be cut off. The old writer is fenced either way.
- Safety comes from the epoch and `lastSeq` check, not from the lease. The lease only decides who may claim, so a skewed clock can cause an early takeover but not a double writer.

## Limits

- The whole session lives in memory and `open` reads the whole log. See the numbers below. For months-long conversations use a record-per-table backend.
- A batch is stored as JSON in `Binary` parts of at most `partBytes` (12 MiB), inside one transaction, so the 16 MiB document limit does not apply. A batch over `maxBatchBytes` (64 MiB) is refused before anything is written: `BatchTooLarge`, storage poisoned.
- One `flush()` or `close()` in `deferred` mode is one transaction with all pending batches. MongoDB aborts a transaction that runs longer than `transactionLifetimeLimitSeconds` (default 60 s) and keeps the whole write set in the WiredTiger cache. A 150 MB flush took 1.1 to 1.9 s on a local `mongod` 7.0.24 over loopback. **Not checked on a production cluster:** large flushes there may hit the 60 s limit or cache pressure. Flush often if a run produces hundreds of MB.
- Transactions need a replica set. A standalone `mongod` does not work.
- A reopen after a poison waits for the lease unless `close()` ran (it hands the lease back) or you pass `acquireTimeoutMs` or `force`.
- No TTL, no cleanup of old sessions, no read-only open. Delete a session by removing its documents from both collections while no writer is open.
- `writerId` should be unique per process (default: random per open). Two live processes with the same `writerId` may both pass the lease check; the fence still stops one of them at its next write.

## Collections

`pi_sessions` and `pi_batches` (rename with `collections: { sessions, batches }`). The unique index on `pi_batches` is created by `open`.

## Numbers

`npm run bench`: one process, a single-node replica set from `mongodb-memory-server` on the same machine, MongoDB 7.0.24, Node 24, arm64. A turn is one batch with two 2 KB messages. Local loopback, no replication, no network: **not production numbers**.

| turns | mode | commit p50 ms | commit p95 ms | write total ms | open + replay ms |
|---|---|---|---|---|---|
| 200 | immediate | 5.7 | 10.8 | 1274.9 | 41.6 |
| 200 | deferred | 0.0 | 0.1 | 56.6 | 43.3 |
| 2000 | immediate | 5.0 | 10.0 | 11177.3 | 133.2 |
| 2000 | deferred | 0.0 | 0.0 | 313.1 | 114.5 |

## Compared with the Postgres adapter

`@netzlabor/pi-durable-postgres` 0.2.0, checked in December 2026.

| | pi-durable-mongo | @netzlabor/pi-durable-postgres 0.2.0 |
|---|---|---|
| Declared peer | pi-durable `~1.10.0` | `>=1.1.0 <2`, README says validated on 1.0.x/1.1.0 |
| Loads on pi-durable 1.10.0 | yes | **no**: imports `StorageRejected`, which 1.10.0 does not export |
| Conformance | 32/32 on 1.10.0, both modes | 24/24 on pi-durable 1.1.0 (the suite had 24 cases then) |
| Design | log of batches, state in memory | records in tables, queries in SQL |
| Memory | whole session | constant |
| Writers | fenced per session; many sessions, many pods | one owner per database or schema (advisory lock) |
| Crash-safe commit | yes (`immediate`) | yes |

The Postgres run used PostgreSQL 16.15 on the same machine; it is a smoke comparison, not a benchmark. The Postgres adapter is a community package and not a dependency of this one.

## Development

```sh
npm ci
npm run typecheck && npm run lint
npm test            # conformance (both modes), fence, lease, two processes, deferred, large batches
npm run mutation    # removes the epoch check and requires the fence tests to fail
npm run bench
```

The first run downloads a `mongod` binary through `mongodb-memory-server`.

## License

MIT
