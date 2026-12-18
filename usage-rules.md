# Runic RocksDB usage rules

## Choosing the adapter

`:runic_rocksdb` supplies local durability for a Runic workflow on one host.
The application owns the persistent volume, authorization, scheduling and
recovery policy. A short pure evaluation can use `Runic.Workflow` directly.

## Wiring

- The dependency pins Runic `7c9055dd8f6f187bf42ec404bb57d913f008e02e`. A direct Runic dependency uses the same Git source and ref.
- One `Runic.RocksDB` child owns each directory. Its `:path`, `:name`, `:sync_writes` and `:group_commit` belong on the owner.
- `Runic.Runner` follows the owner under `:rest_for_one` with `store: Runic.RocksDB.Store, store_opts: [database: Jobs.DB]`. A stable name survives restarts.
- RocksDB uses a directory. The original `num_partitions` (default 24) and `id_format` (default `:term`) follow the data across restarts. `:string` is for existing string-keyed databases.
- Raw journal functions take encoded IDs. Direct writes to native handles or reserved Store keys bypass ordering and identity checks. A physical checkpoint copies the entire database.

## Execution and replay

- `Runner.start_workflow/4` creates a new ID. `Runner.resume/3` reopens an existing one. Reapply Worker settings on resume. `:full` is the reference hydration mode.
- `Runner.start_execution/3` acknowledges admission. After `Runner.await_execution/4`, a saved result has `%{status: :saved, pending_events: 0}` in `execution.persistence`. Execution tokens are local to the Worker. `Runner.forget_execution/3` releases completed tokens.
- `Runner.project_saved/3` returns the saved position and a small projection together. Projection functions run in the Worker and must be pure, short and free of calls back to the Worker.
- `checkpoint_strategy` controls journal frequency. `snapshot_strategy` controls recovery acceleration. `atomic_facts: true` combines eligible publications. None of these options substitutes for synchronous disk writes.
- `Store.stream/3` takes an exclusive cursor, total limit and page size. The owner must outlive enumeration. Failure during traversal invalidates the read.

## Retry and ownership

- Direct journal clients use separate IDs. Plain `append/3` records repeated values. A retry of `append_once/4` preserves the original generation, cursor, operation ID and ordered events, even after a timeout.
- A mismatch requires reconciliation. A fresh operation ID after a lost reply can duplicate work. External effects need their own deduplication or reconciliation.
- Deletion advances the generation and retains shared facts. Only trusted, compatible workflow data is safe to decode.
- Explicit `append_many_once/2` coordinates distinct streams on one owner. Mailbox grouping only amortizes writes. Application queues and request sizes remain bounded by the host.

[Getting started](README.md) · [Recovery](https://github.com/zblanco/runic_rocksdb/blob/main/examples/recovery.exs) · [Journal operations](https://github.com/zblanco/runic_rocksdb/blob/main/examples/journal.exs)
