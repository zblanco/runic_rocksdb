# Each run owns a new temporary directory and removes only that directory.
dir = Path.join(System.tmp_dir!(), "runic-" <> Base.url_encode64(:crypto.strong_rand_bytes(12)))
File.mkdir!(dir)
path = Path.join(dir, "journal.rocksdb")

children = [
  {Runic.RocksDB, name: Jobs.DB, path: path},
  {Runic.Runner, name: Jobs.Runner, store: Runic.RocksDB.Store, store_opts: [database: Jobs.DB]}
]

{:ok, first} = Supervisor.start_link(children, strategy: :rest_for_one)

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
{store, state} = Runner.get_store(Jobs.Runner)
{:ok, {cursor, _}} = store.load_snapshot(id, state)
true = cursor == position.cursor
:ok = Supervisor.stop(first)

# The second tree opens the same path with a new owner and Worker.
{:ok, second} = Supervisor.start_link(children, strategy: :rest_for_one)
{:ok, _worker} = Runner.resume(Jobs.Runner, id, [rehydration: :full] ++ opts)
{:ok, ^position, [42]} = Runner.project_saved(Jobs.Runner, id, projection)
IO.inspect(position, label: "Recovered 42 at the same position")
:ok = Supervisor.stop(second)
File.rm_rf!(dir)
