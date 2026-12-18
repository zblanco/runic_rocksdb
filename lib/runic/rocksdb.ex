defmodule Runic.RocksDB do
  @moduledoc """
  Database owner for `Runic.RocksDB.Store`. One GenServer serializes native writes across partitioned column families.

  The owner starts before `Runic.Runner`. One local directory belongs to one owner.
  A `:rest_for_one` supervisor restarts the downstream Runner if the owner exits.
  The application selects workflows to resume after a restart.

      children = [
        {Runic.RocksDB, name: Jobs.DB, path: "data/jobs.rocksdb"},
        {Runic.Runner, name: Jobs.Runner, store: Runic.RocksDB.Store,
         store_opts: [database: Jobs.DB]}
      ]

      Supervisor.start_link(children, strategy: :rest_for_one)

  Only trusted, version-compatible databases are suitable for replay. The journal
  can contain executable workflow definitions.

  The raw journal API takes already encoded binary IDs. Application workflows
  use `Runic.RocksDB.Store` instead. Raw writes to Store keys can corrupt replay.
  """
  use GenServer
  alias Runic.Runner.Store.GroupCommit
  require Logger
  alias Runic.RocksDB.Journal
  @default_num_partitions 24
  defstruct [:group, :db, :path, :num_partitions, :sync_writes, :checkpoint_dir]

  @doc "Returns the supervisor child spec keyed by `{Runic.RocksDB, path}` with a 30-second shutdown."
  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :path)},
      start: {__MODULE__, :start_link, [opts]},
      shutdown: 30_000
    }
  end

  @doc """
  Opens the local database and starts its linked owner.

  ## Owner options

    * `:path` — required directory path as a string. Parent directories are created.
    * `:name` — optional GenServer name, including a Registry `:via` tuple.
    * `:start_timeout` — startup timeout in milliseconds, default 30,000.
    * `:sync_writes` — boolean, default `true`. Requests synchronous WAL writes. With `false`, recent acknowledgements may be lost after a machine crash.
    * `:group_commit` — `false` by default. A keyword list enables grouping.
    * `:num_partitions` — positive integer, default 24. Fixed at database creation.
    * `:checkpoint_dir` — parent of automatic database checkpoint paths,
        default `path <> ".checkpoints"`.
    * `:db_options` — map of native overrides, default `%{}`. The adapter
        consumes `:state_bloom_filter` (default `true`) before forwarding
        the remaining keys. See `Runic.RocksDB.Journal.build_partitioned_db_options/2`.

  ## Group commit options

  An empty list groups queued conditional appends without deliberate delay.
  A read, a repeated stream or an unrelated operation flushes pending writes.
  One indivisible oversized request runs alone.

    * `:max_rows` — positive event and fact count, default 256.
    * `:max_bytes` — positive external request byte estimate, default 262,144.
    * `:max_wait_ms` — `0..29_999` from first admission, default 0. Mailbox
      and storage time are additional.
    * `:group_facts` — includes independent immutable fact saves, default `false`.
    * `:observer` — optional PID receiving
      `{Runic.Runner.Store.GroupCommit, owner_pid, metrics}` after each flush.
      Metrics include `:requests`, `:rows`, `:fact_calls`, `:fact_rows`,
      `:bytes`, `:wait_us`, `:split` and `:errors`.
  """
  def start_link(opts) do
    GenServer.start_link(
      __MODULE__,
      opts,
      Keyword.take(opts, [:name]) ++ [timeout: Keyword.get(opts, :start_timeout, 30_000)]
    )
  end

  @doc "Returns a native snapshot for a matching generation. The caller releases it with `:rocksdb.release_snapshot/1`."
  def stream_snapshot(server, id, generation),
    do: GenServer.call(server, {:stream_snapshot, id, generation})

  @doc "Writes Store state and the Runic identity marker together for an encoded stream ID."
  def put_runic_state(server, id, key, value),
    do: GenServer.call(server, {:put_runic_state, id, key, value}, 30_000)

  @doc "Returns `{:ok, %{generation: generation, cursor: head}}` for an encoded stream ID."
  def position(server, id), do: GenServer.call(server, {:position, id})

  @doc "Stores a snapshot only at a matching nonzero head and generation. A mismatch returns `{:error, :stale_snapshot}`."
  def publish_snapshot(server, id, position, snapshot) do
    GenServer.call(server, {:publish_snapshot, id, position, snapshot}, 30_000)
  end

  @spec append(GenServer.server(), String.t(), map(), keyword()) ::
          {:ok, pos_integer()} | {:error, term()}
  @doc """
  Appends one raw entry map and returns `{:ok, sequence}`.

  The owner supplies `:sequence`, `:timestamp` and the database sync policy.
  An optional `:expected_sequence` checks the current head. A receipt-bearing
  `:operation` (a `Runic.Runner.Store.Append`) takes precedence over that
  check. The Store reserves `:runic` for identity markers (default `false`).
  """
  def append(server, workflow_id, entry, opts \\ []) do
    GenServer.call(server, {:append, workflow_id, entry, opts}, 30_000)
  end

  @doc "Appends ordered raw entry maps atomically with the options of `append/4`. Returns the final cursor."
  def append_batch(server, workflow_id, entries, opts \\ []) when is_list(entries) do
    GenServer.call(server, {:append_batch, workflow_id, entries, opts}, 30_000)
  end

  @doc false
  def append_many(server, requests), do: GenServer.call(server, {:append_many, requests}, 30_000)

  @doc false
  def read_tails(server, ids, count),
    do: GenServer.call(server, {:read_tails, ids, count}, 30_000)

  @doc "Reads the inclusive range `first..last` from a native snapshot. A missing sequence fails the read."
  def read_page(server, workflow_id, first, last, snapshot) when first > 0 and last >= first do
    GenServer.call(server, {:read_page, workflow_id, first, last, snapshot}, 30_000)
  end

  @spec append_async(GenServer.server(), String.t(), map(), keyword()) :: :ok
  @doc "Casts a raw entry with the options of `append/4`. A return of `:ok` confirms no database outcome."
  def append_async(server, workflow_id, entry, opts \\ []) do
    GenServer.cast(server, {:append, workflow_id, entry, opts})
  end

  @spec read_stream(GenServer.server(), String.t()) :: {:ok, [map()]} | {:error, term()}
  @doc "Returns `{:ok, entries}` in sequence order, materializing the whole raw stream. Large histories benefit from `Runic.RocksDB.Store.stream/3`."
  def read_stream(server, workflow_id) do
    GenServer.call(server, {:read_stream, workflow_id}, 30_000)
  end

  @doc "Deletes Runic history, receipts, log and snapshot for the encoded ID and advances its generation. Shared facts remain."
  def delete_runic_stream(server, workflow_id) do
    GenServer.call(server, {:delete_runic_stream, workflow_id}, 30_000)
  end

  @doc "Equivalent to `delete_runic_stream/2`. Arbitrary raw state keys remain."
  def delete_workflow(server, workflow_id) do
    GenServer.call(server, {:delete_workflow, workflow_id}, 30_000)
  end

  @doc """
  Gets the current sequence number for a workflow.
  """
  @spec current_sequence(GenServer.server(), String.t()) :: non_neg_integer()
  def current_sequence(server, workflow_id) do
    GenServer.call(server, {:current_sequence, workflow_id})
  end

  @doc false
  def put_facts(server, rows) do
    GenServer.call(server, {:put_facts, rows}, 30_000)
  catch
    :exit, {:timeout, _} -> {:error, :outcome_unknown}
  end

  @doc """
  Puts a materialized state value for a workflow.
  """
  @spec put_state(GenServer.server(), String.t(), String.t(), term()) :: :ok | {:error, term()}
  def put_state(server, workflow_id, key, value) do
    GenServer.call(server, {:put_state, workflow_id, key, value})
  end

  @doc """
  Gets a materialized state value for a workflow.
  """
  @spec get_state(GenServer.server(), String.t(), String.t()) ::
          {:ok, term()} | {:error, :not_found}
  def get_state(server, workflow_id, key) do
    GenServer.call(server, {:get_state, workflow_id, key})
  end

  @doc """
  Deletes a materialized state value for a workflow.
  """
  @spec delete_state(GenServer.server(), String.t(), String.t()) :: :ok | {:error, term()}
  def delete_state(server, workflow_id, key) do
    GenServer.call(server, {:delete_state, workflow_id, key})
  end

  @spec get_snapshot(GenServer.server()) :: {:ok, reference()} | {:error, term()}
  @doc "Returns a native read view. The caller releases it with `:rocksdb.release_snapshot/1` before owner shutdown."
  def get_snapshot(server) do
    GenServer.call(server, :get_snapshot)
  end

  @spec get_db_ref(GenServer.server()) :: {:ok, {reference(), map()}} | {:error, :not_open}
  @doc "Borrows the owner’s native handles for reads only. They become invalid on restart. Only the owner closes them."
  def get_db_ref(server) do
    GenServer.call(server, :get_db_ref)
  end

  @doc """
  Returns partition info for a workflow (for debugging/metrics).
  """
  @spec get_partition_info(GenServer.server(), String.t()) :: map()
  def get_partition_info(server, workflow_id) do
    GenServer.call(server, {:get_partition_info, workflow_id})
  end

  @spec create_checkpoint(GenServer.server(), String.t() | nil) :: :ok | {:error, term()}
  @doc """
  Creates a physical copy of the entire database at a new path.

  The default destination is the configured checkpoint directory plus the
  current Unix second. A unique explicit path avoids collisions. This operation
  is independent of workflow snapshots and blocks the owner while running.
  """
  def create_checkpoint(server, checkpoint_path \\ nil) do
    GenServer.call(server, {:create_checkpoint, checkpoint_path}, 60_000)
  end

  @spec stop(GenServer.server()) :: :ok
  @doc "Stops a standalone owner. A supervisor can restart a permanent child."
  def stop(server) do
    GenServer.stop(server, :normal, 10_000)
  end

  @impl true
  def init(opts) do
    group = GroupCommit.new(Keyword.get(opts, :group_commit, false))
    path = Keyword.fetch!(opts, :path)
    count = Keyword.get(opts, :num_partitions, @default_num_partitions)
    sync = Keyword.get(opts, :sync_writes, true)

    unless is_integer(count) and count > 0 and is_boolean(sync),
      do: raise(ArgumentError, "invalid database options")

    Process.flag(:trap_exit, true)

    case Journal.open_partitioned(path, count, Keyword.get(opts, :db_options, %{})) do
      {:ok, db} ->
        {:ok,
         %__MODULE__{
           db: db,
           group: group,
           path: path,
           num_partitions: count,
           sync_writes: sync,
           checkpoint_dir: Keyword.get(opts, :checkpoint_dir, path <> ".checkpoints")
         }}

      {:error, reason} ->
        {:stop, {:rocksdb_open_failed, %{component: :journal, path: path, reason: reason}}}
    end
  end

  @impl true
  def handle_call({:put_facts, rows}, from, %{group: %GroupCommit{group_facts: true}} = state) do
    group = GroupCommit.enqueue(state.group, {:facts, rows}, from, &write_group(state, &1))
    {:noreply, %{state | group: group}}
  end

  def handle_call({:append_with_facts, request}, from, %{group: %GroupCommit{}} = state) do
    group = GroupCommit.enqueue(state.group, request, from, &write_group(state, &1))
    {:noreply, %{state | group: group}}
  end

  def handle_call({:append_with_facts, request}, _, state) do
    result = with {:ok, [cursor]} <- write_group(state, [request]), do: {:ok, cursor}
    {:reply, result, state}
  end

  def handle_call(
        {:append_batch, id, [_ | _] = entries,
         [runic: true, operation: %Runic.Runner.Store.Append{} = op]},
        from,
        %{group: %GroupCommit{}} = state
      ) do
    group = GroupCommit.enqueue(state.group, {id, entries, op}, from, &write_group(state, &1))
    {:noreply, %{state | group: group}}
  end

  # Reads, deletes, snapshots and explicit atomic batches are FIFO barriers.
  def handle_call(request, from, %{group: %GroupCommit{pending: [_ | _]}} = state) do
    handle_call(request, from, flush(state))
  end

  def handle_call({:position, id}, _from, state) do
    config = Journal.partition_config_for(id, state.num_partitions)
    {:reply, {:ok, Journal.position(state.db, id, config)}, state}
  end

  def handle_call({:stream_snapshot, id, generation}, _, state) do
    config = Journal.partition_config_for(id, state.num_partitions)

    result =
      if Journal.position(state.db, id, config).generation == generation,
        do: Journal.create_snapshot(state.db),
        else: {:error, :stale_generation}

    {:reply, result, state}
  end

  def handle_call({:put_runic_state, id, key, value}, _, state) do
    config = Journal.partition_config_for(id, state.num_partitions)

    {:reply, Journal.put_runic_state(state.db, id, key, value, config, sync: state.sync_writes),
     state}
  end

  def handle_call({:publish_snapshot, id, position, snapshot}, _from, state) do
    config = Journal.partition_config_for(id, state.num_partitions)

    result =
      if position.cursor > 0 and Journal.position(state.db, id, config) == position do
        Journal.put_runic_state(
          state.db,
          id,
          "snapshot",
          {position.cursor, snapshot},
          config,
          sync: state.sync_writes
        )
      else
        {:error, :stale_snapshot}
      end

    {:reply, result, state}
  end

  def handle_call({:append, workflow_id, entry, opts}, _from, state) do
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)

    result =
      Journal.append_to_partition(
        state.db,
        workflow_id,
        entry,
        partition_config,
        Keyword.put(opts, :sync, state.sync_writes)
      )

    {:reply, result, state}
  end

  def handle_call({:append_many, requests}, _, state) do
    result =
      Journal.append_many(state.db, requests, state.num_partitions, sync: state.sync_writes)

    {:reply, result, state}
  end

  def handle_call({:append_batch, workflow_id, entries, opts}, _from, state) do
    config = Journal.partition_config_for(workflow_id, state.num_partitions)
    opts = Keyword.put(opts, :sync, state.sync_writes)

    {:reply, Journal.append_batch_to_partition(state.db, workflow_id, entries, config, opts),
     state}
  end

  def handle_call({:read_tails, ids, count}, _, state) do
    {:reply, Journal.read_tails(state.db, ids, state.num_partitions, count), state}
  end

  def handle_call({:read_page, workflow_id, first, last, snapshot}, _from, state) do
    config = Journal.partition_config_for(workflow_id, state.num_partitions)
    {:reply, Journal.read_page(state.db, workflow_id, config, first, last, snapshot), state}
  end

  def handle_call({:read_stream, workflow_id}, _from, state) do
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)
    result = Journal.read_stream_from_partition(state.db, workflow_id, partition_config)
    {:reply, result, state}
  end

  def handle_call({:current_sequence, workflow_id}, _from, state) do
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)
    result = Journal.current_sequence_from_partition(state.db, workflow_id, partition_config)
    {:reply, result, state}
  end

  def handle_call({:put_facts, rows}, _from, state) do
    config = Journal.partition_config_for("__facts__", state.num_partitions)
    result = Journal.put_facts(state.db, rows, config, sync: state.sync_writes)
    {:reply, result, state}
  end

  def handle_call({:put_state, workflow_id, key, value}, _from, state) do
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)

    result =
      Journal.put_state_in_partition(state.db, workflow_id, key, value, partition_config,
        sync: state.sync_writes
      )

    {:reply, result, state}
  end

  def handle_call({:get_state, workflow_id, key}, _from, state) do
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)
    result = Journal.get_state_from_partition(state.db, workflow_id, key, partition_config)
    {:reply, result, state}
  end

  def handle_call({:delete_state, workflow_id, key}, _from, state) do
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)
    result = Journal.delete_state_from_partition(state.db, workflow_id, key, partition_config)
    {:reply, result, state}
  end

  def handle_call({:delete_runic_stream, id}, _from, state) do
    config = Journal.partition_config_for(id, state.num_partitions)
    {:reply, Journal.delete_runic_stream(state.db, id, config, sync: state.sync_writes), state}
  end

  def handle_call({:delete_workflow, workflow_id}, _from, state) do
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)

    result =
      Journal.delete_runic_stream(state.db, workflow_id, partition_config,
        sync: state.sync_writes
      )

    {:reply, result, state}
  end

  def handle_call(:get_snapshot, _from, state) do
    result = Journal.create_snapshot(state.db)
    {:reply, result, state}
  end

  def handle_call(:get_db_ref, _from, state) do
    if state.db do
      {:reply, {:ok, state.db}, state}
    else
      {:reply, {:error, :not_open}, state}
    end
  end

  def handle_call({:get_partition_info, workflow_id}, _from, state) do
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)

    info = %{
      workflow_id: workflow_id,
      partition: Journal.partition_id(workflow_id, state.num_partitions),
      journals_cf: partition_config.journals_cf,
      state_cf: partition_config.state_cf,
      metadata_cf: partition_config.metadata_cf
    }

    {:reply, info, state}
  end

  def handle_call({:create_checkpoint, checkpoint_path}, _from, state) do
    path = checkpoint_path || default_checkpoint_path(state)
    result = Journal.create_checkpoint(state.db, path)
    {:reply, result, state}
  end

  @impl true
  def handle_cast({:append, workflow_id, entry, opts}, state) do
    state = flush(state)
    partition_config = Journal.partition_config_for(workflow_id, state.num_partitions)

    case Journal.append_to_partition(
           state.db,
           workflow_id,
           entry,
           partition_config,
           Keyword.put(opts, :sync, state.sync_writes)
         ) do
      {:ok, _seq} ->
        :ok

      {:error, reason} ->
        Logger.error("JournalManager: Async append failed for #{workflow_id}: #{inspect(reason)}")
    end

    {:noreply, state}
  end

  @impl true
  def handle_info({:timeout, ref, GroupCommit}, state) do
    group = GroupCommit.timeout(state.group, ref, &write_group(state, &1))
    {:noreply, %{state | group: group}}
  end

  def handle_info(_message, state), do: {:noreply, state}

  defp flush(state), do: %{state | group: GroupCommit.flush(state.group, &write_group(state, &1))}

  defp write_group(state, requests) do
    GroupCommit.combine(requests, fn ops, rows ->
      Journal.append_many(state.db, ops, state.num_partitions, [sync: state.sync_writes], rows)
    end)
  end

  @impl true
  def terminate(_, state), do: Journal.close(state.db)

  defp default_checkpoint_path(state) do
    Path.join(state.checkpoint_dir, to_string(System.system_time(:second)))
  end
end
