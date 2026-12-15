# Changelog

## 0.1.0 (unreleased)

- `MongoLogStorage`: `Storage` for `@earendil-works/pi-durable` 1.10.x on MongoDB. One session is a log of batches; reads come from `MemoryStorage`.
- Writer fencing by epoch and `lastSeq` inside one transaction; lease with renewal and takeover.
- `immediate` mode (receipt after the transaction) and `deferred` mode (`flush()` / `close()`).
- Batches over 12 MiB are cut into parts; batches over `maxBatchBytes` are refused with `BatchTooLarge`.
- Errors: `WriterFenced`, `StoragePoisoned`, `SessionLeaseHeld`, `BatchTooLarge`, `LogCorrupt`.
- Tests: pi-durable conformance (32 cases, both modes), fence, lease, two processes, deferred, large batches, mutation check.
- `close()` in `deferred` mode throws (`WriterFenced`, or `StoragePoisoned` after an earlier failure) when unflushed batches remain, instead of dropping them silently.
