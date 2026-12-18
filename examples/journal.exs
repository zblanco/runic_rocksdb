# Each run owns a new temporary directory and removes only that directory.
dir = Path.join(System.tmp_dir!(), "runic-" <> Base.url_encode64(:crypto.strong_rand_bytes(12)))
File.mkdir!(dir)
path = Path.join(dir, "journal.rocksdb")

{:ok, owner} = Runic.RocksDB.start_link(path: path, name: Jobs.DB, group_commit: [])

alias Runic.RocksDB.Store
alias Runic.Runner.Store.Append

{:ok, state} = Store.init_store(database: Jobs.DB)
{:ok, head} = Store.position("audit", state)
intent = Append.new(head, "received-42")
events = [{:received, 42}]
{:ok, 1} = Store.append_once("audit", events, intent, state)

{:ok, next} = Store.position("audit", state)
{:ok, index} = Store.position("index", state)

requests = [
  {"audit", [{:sent, 42}], Append.new(next, "dispatch-42")},
  {"index", [42], Append.new(index, "dispatch-42")}
]

{:ok, [2, 1]} = Store.append_many_once(requests, state)
{:ok, [2, 1]} = Store.append_many_once(requests, state)

# Lost reply. The original intent returns its own cursor even after the head moves.
{:ok, 1} = Store.append_once("audit", events, intent, state)
{:error, :operation_conflict} = Store.append_once("audit", [:different], intent, state)
{:error, :sequence_mismatch} = Store.append_once("audit", events, Append.new(head), state)

{:ok, page} = Store.stream("audit", state, after_cursor: 1, limit: 1, batch_size: 1)
[{:sent, 42}] = Enum.to_list(page)

{:ok, [{%{cursor: 2}, [{:sent, 42}]}, {%{cursor: 1}, [42]}]} =
  Store.read_tails(["audit", "index"], 1, state)

:ok = Store.delete("audit", state)
{:error, :stale_generation} = Store.append_once("audit", events, intent, state)

IO.puts("Verified retries, two-stream publication, bounded reads and deletion")
:ok = GenServer.stop(owner)
File.rm_rf!(dir)
