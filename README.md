# Runic RocksDB

**Runic.RocksDB.Store** gives [Runic](https://github.com/zblanco/runic) workflows a local journal that survives process restarts. The database runs inside the application. A workflow can pause after a few steps, release its Worker and later resume from saved events without a separate database service.

It suits embedded workers with many active streams, frequent point reads or large fact values. RocksDB manages compaction and native memory in the same host. The application needs a persistent local directory and budget for both.

## Getting started

Elixir 1.18 or later in the 1.x series. This development version installs from GitHub. The adapter pins [Runic 7c9055d](https://github.com/zblanco/runic/tree/7c9055dd8f6f187bf42ec404bb57d913f008e02e) for the Store callbacks in [PR #57](https://github.com/zblanco/runic/pull/57). An application declaring Runic directly needs the same source and revision.

```elixir
defp deps do
  [
    {:runic, github: "zblanco/runic", ref: "7c9055dd8f6f187bf42ec404bb57d913f008e02e"},
    {:runic_rocksdb, github: "zblanco/runic_rocksdb", branch: "main"}
  ]
end
```

The `:rocksdb` binding builds a native library. A C++ toolchain and CMake are required. On Linux with `/usr/include/liburing.h` the project supplies the linker flag for liburing. `ERLANG_ROCKSDB_BUILDOPTS="-j4" mix deps.compile rocksdb` limits concurrent build jobs.

After `mix deps.get`, the following blocks run in order in a fresh `iex -S mix` session with an unused path. The [recovery example](https://github.com/zblanco/runic_rocksdb/blob/main/examples/recovery.exs) creates its own temporary database.

### 1. The owner and Runner

```elixir
path = "data/journal.rocksdb"
children = [
  {Runic.RocksDB, name: Jobs.DB, path: path},
  {Runic.Runner, name: Jobs.Runner, store: Runic.RocksDB.Store,
   store_opts: [database: Jobs.DB]}
]

{:ok, tree} = Supervisor.start_link(children, strategy: :rest_for_one)
```

`Runic.RocksDB` owns the directory. `Runic.RocksDB.Store` implements [Runic.Runner.Store](https://github.com/zblanco/runic/blob/7c9055dd8f6f187bf42ec404bb57d913f008e02e/lib/runic/runner/store.ex). It receives the owner's name in `store_opts`. Starting the owner first lets `:rest_for_one` restart the downstream Runner with it. In an OTP application these two children belong under the application supervisor. The host decides which IDs to resume.

### 2. A saved result

```elixir
require Runic
alias Runic.{Runner, Workflow}

workflow =
  Workflow.new()
  |> Workflow.add(Runic.step(fn n -> n * 2 end, name: :double))

id = "invoice-42"
opts = [atomic_facts: true, snapshot_strategy: {:after_events, 1}]
{:ok, _worker} = Runner.start_workflow(Jobs.Runner, id, workflow, opts)
{:ok, token} = Runner.start_execution(Jobs.Runner, id, 21)
{:ok, result} = Runner.await_execution(Jobs.Runner, id, token, 10_000)
%{status: :saved, pending_events: 0} = result.persistence
projection = &Workflow.raw_productions(&1, :double)
{:ok, position, [42]} = Runner.project_saved(Jobs.Runner, id, projection)
:ok = Runner.forget_execution(Jobs.Runner, id, token)
```

The execution token tracks one attempt in a live Worker. The workflow ID identifies the durable stream. `project_saved/3` reads a small result and its saved position together. The example sets a one-event threshold to exercise snapshot recovery. Larger thresholds reduce write cost.

### 3. A new owner, same result

```elixir
:ok = Supervisor.stop(tree)
{:ok, reopened} = Supervisor.start_link(children, strategy: :rest_for_one)
{:ok, _worker} = Runner.resume(Jobs.Runner, id, [rehydration: :full] ++ opts)
{:ok, ^position, [42]} = Runner.project_saved(Jobs.Runner, id, projection)
:ok = Supervisor.stop(reopened)
```

The unchanged position confirms that resume read the saved history without appending another input. Runner restores a valid snapshot and replays its suffix, or replays the journal from the beginning.

## What the Store guarantees

A single writer commits ordered event keys, the stream head and a receipt in one native write batch. Each partition has journal, metadata and state column families. Partitions spread keys across families within one database. They share the writer.

| Operation | Semantics |
|---|---|
| `save/3`, `load/2` | Replace and read a workflow log independently of the event stream. |
| `position/2`, `append_once/4` | A position combines a generation and cursor. An exact retry returns the original cursor even after later appends. Plain `append/3` records repetitions. |
| `stream/2`, `stream/3` | Lazy events through the head captured at the call. `after_cursor: 0` is exclusive, `limit: nil` reads to that head, `batch_size` defaults to 128 and is capped at 1,024 events. |
| `save_fact/3`, `save_facts/2`, `load_fact/2` | Store values shared across streams. Identity keys and batch writes are immutable. Legacy untyped single writes can replace values. |
| `publish_snapshot/4`, `load_snapshot/2` | Publication requires a matching generation and nonzero head. `save_snapshot/4` allows an unguarded replacement. |
| `exists?/2`, `delete/2` | A log or positive head indicates existence. Deletion removes history, receipts, log and snapshot, advances the generation and keeps shared facts. |

RocksDB pins a native snapshot when traversal begins and releases it on completion or early halt. Long traversals can retain old files. An empty journal returns `{:error, :not_found}`. An invalid page raises during enumeration. The owner must stay alive throughout the read.

### Direct journal access

Runner manages its own writes. The following example uses an **independent** application stream in a fresh database.

```elixir
{:ok, owner} = Runic.RocksDB.start_link(name: Jobs.DB, path: "data/audit.rocksdb")
alias Runic.RocksDB.Store
alias Runic.Runner.Store.Append

{:ok, state} = Store.init_store(database: Jobs.DB)
{:ok, head} = Store.position("audit", state)
intent = Append.new(head, "received-42")
events = [{:received, 42}]
{:ok, 1} = Store.append_once("audit", events, intent, state)
{:ok, 1} = Store.append_once("audit", events, intent, state)
{:ok, page} = Store.stream("audit", state, after_cursor: 0, limit: 1)
^events = Enum.to_list(page)
:ok = GenServer.stop(owner)
```

After an uncertain reply, the retry uses the original intent and events. A changed batch conflicts. A new operation at an old cursor fails. A deleted generation stays fenced. A receipt covers storage only. External actions still require reconciliation.

Two adapter extensions operate within one owner. [The journal example](https://github.com/zblanco/runic_rocksdb/blob/main/examples/journal.exs) exercises both, including failures.

- `append_many_once/2` commits all new writes to distinct streams together. Each request is `{id, nonempty_events, intent}`. Callers bound the list and bytes. Results follow request order.
- `read_tails/3` returns recent events oldest first per ID, including repeated IDs. `length(ids) * count` is at most 256. Missing streams return an empty tail.

## Configuration by layer

The options below illustrate their placement. The owner groups concurrent writes. The Store locates that owner. Worker options control how frequently work is saved and how values are published.

```elixir
owner_opts = [name: Jobs.DB, path: path, sync_writes: true, group_commit: []]
store_opts = [database: Jobs.DB]
worker_opts = [checkpoint_strategy: :every_cycle, atomic_facts: true]
```

| Layer | Option | Default | Meaning |
|---|---|---|---|
| Owner | `:path` | required | Persistent local directory. One owner per path. |
| Owner | `:name` | unnamed | Stable GenServer name or Registry tuple. |
| Owner | `:start_timeout` | `30_000` | Startup timeout in milliseconds. |
| Owner | `:sync_writes` | `true` | Synchronous WAL writes. Disabling sync risks recent writes on machine failure. |
| Owner | `:group_commit` | `false` | `[]` shares writes among already queued conditional requests. |
| Owner | `:num_partitions` | `24` | Positive count, fixed at creation. One is sufficient for a small journal. |
| Owner | `:db_options` | `%{}` | Native overrides. `state_bloom_filter: true` adds ten-bit-per-key filters to new state files. |
| Owner | `:checkpoint_dir` | `path <> ".checkpoints"` | Parent for physical database checkpoints. |
| Store | `:id_format` | `:term` | Deterministic term encoding. Legacy `:string` uses `to_string/1`. |
| Store | `:database` | required | Live owner name, Registry tuple or PID. A name survives restarts. |
| Worker | `:atomic_facts` | `false` | Combines 1–64 produced facts up to 256 KiB with their append when eligible. |
| Worker | `:snapshot_strategy` | `:never` | `{:after_events, n}` counts acknowledged non-build events. Publication failure leaves a successful append intact. |
| Worker | `:checkpoint_strategy` | `:every_cycle` | `:on_complete`, `{:every_n, n}` and `:manual` reduce intermediate saves and can increase repeat work after failure. |
| Resume | `:rehydration` | `:full` | `:hybrid` and `:lazy` defer selected values. Batch requires full recovery. |

Worker options apply again on resume. The [Runic durability guide](https://github.com/zblanco/runic/blob/7c9055dd8f6f187bf42ec404bb57d913f008e02e/guides/durable-execution.md) describes the full Runner policy surface.

### Write batching

`group_commit: [max_rows: 256, max_bytes: 262_144, max_wait_ms: 0, group_facts: false, observer: nil]` shows the defaults when enabled. Row and byte budgets are positive. Rows count events and facts. Bytes estimate encoded requests. An oversized indivisible request goes alone. The wait range is 0–29,999 ms from admission, plus queue and storage time. An observer PID receives per-flush metrics.

A repeated stream or read flushes the group. Independent callers receive individual outcomes. Only `append_many_once/2` gives callers an explicit all-or-nothing group. `group_facts: true` includes independent immutable writes. `atomic_facts: true` also works without grouping. Ineligible checkpoints save facts first and can leave unreferenced values. A combined write failure never silently switches paths.

### Existing databases

The partition count and ID format are part of the storage layout. A count mismatch fails with `:partition_layout_mismatch`. A nonempty directory without `CURRENT` fails with `:missing_current`. Startup leaves unknown files alone. String mode treats `:job` and `"job"` as the same ID. A missing or incompatible identity marker on existing Runic data requires investigation before replay.

Integer and full identity fact keys keep their original encoding. Other keys use deterministic `fact-term:v1:` encoding. Older readers cannot see these new compound keys. The fallback reads complete legacy displays of atoms, binaries and simple flat tuples. Truncated or ambiguous display keys need the original trusted values. Opening the database performs no fact migration.

`Runic.RocksDB.create_checkpoint/2` copies the **whole database** to a new path. A Runic workflow snapshot covers one stream at one cursor. The raw `Runic.RocksDB.Journal` API uses encoded IDs and native handles. Ordinary applications only need the owner and Store.

## Operating limits

Only trusted, compatible databases are suitable for replay. Persisted terms can contain executable definitions. Each database is a separate ownership boundary. Applications provide tenant authorization, retention, backups and failover. A local receipt cannot deduplicate a provider call.

## Development

```sh
mix deps.get
mix test
mix run examples/recovery.exs
mix run examples/journal.exs
mix docs
```

`mix docs` builds the [usage rules](usage-rules.md) and API reference in HTML, EPUB and Markdown. The local `doc/llms.txt` indexes the pages for coding agents.

Tests load the shared Store and group commit contracts from the pinned Runic dependency. No sibling checkout is needed.

[Usage rules](usage-rules.md) · [Apache-2.0 license](https://github.com/zblanco/runic_rocksdb/blob/main/LICENSE)
