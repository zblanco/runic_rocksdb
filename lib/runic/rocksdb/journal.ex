defmodule Runic.RocksDB.Journal do
  @moduledoc """
  Low-level operations on a RocksDB handle and its column families.

  Normal workflows use `Runic.RocksDB.Store`. These primitives take raw
  binary IDs and assume a single serialized writer. Native handles belong
  to the process that opened them. Partition routing depends on a fixed count.

      {:ok, db} = Runic.RocksDB.Journal.open_readonly_partitioned(path, 24)
      try do
        config = Runic.RocksDB.Journal.partition_config_for(encoded_id, 24)
        Runic.RocksDB.Journal.position(db, encoded_id, config)
      after
        Runic.RocksDB.Journal.close(db)
      end
  """
  alias Runic.Runner.Store.Append
  @type db_ref :: {reference(), map()}
  @type workspace_id :: String.t()
  @type workflow_id :: String.t()
  @type sequence :: non_neg_integer()
  @type journal_entry :: %{
          sequence: sequence(),
          type: atom(),
          timestamp: DateTime.t(),
          payload: term()
        }

  @type partition_config :: %{
          num_partitions: pos_integer(),
          journals_cf: String.t(),
          state_cf: String.t(),
          metadata_cf: String.t()
        }

  @default_num_partitions 24

  # ============================================================================
  # Partitioned Database Lifecycle (used by the database owner)
  # ============================================================================

  @doc """
  Opens or creates a local database with one journal, state and metadata family per partition.

  The default count is 24. An existing layout must match. A nonempty directory
  without `CURRENT` fails with `:missing_current`. The options map accepts
  `:state_bloom_filter` (boolean, default `true`) for new state files and
  the native overrides in `build_partitioned_db_options/2`.
  """
  @spec open_partitioned(Path.t(), pos_integer(), map()) :: {:ok, db_ref()} | {:error, term()}
  def open_partitioned(path, num_partitions \\ @default_num_partitions, opts \\ %{}) do
    cf_names = build_partitioned_cf_names(num_partitions)
    {filter?, opts} = Map.pop(opts, :state_bloom_filter, true)
    db_opts = build_partitioned_db_options(num_partitions, opts)

    with :ok <- validate_filter(filter?),
         :ok <- File.mkdir_p(path),
         :ok <- check_layout(path, cf_names) do
      open_with_column_families(path, cf_names, db_opts, filter?)
    end
  end

  # Never try to repair or clear a suspect directory during startup.
  defp check_layout(path, expected) do
    cond do
      File.exists?(Path.join(path, "CURRENT")) ->
        with {:ok, names} <- :rocksdb.list_column_families(to_charlist(path), []) do
          prior =
            names
            |> Enum.map(&to_string/1)
            |> Enum.filter(&Regex.match?(~r/^p[0-9]+_(journals|metadata|state)$/, &1))

          if prior == [] or Enum.sort(prior) == Enum.sort(expected),
            do: :ok,
            else: {:error, :partition_layout_mismatch}
        end

      File.ls(path) == {:ok, []} ->
        :ok

      true ->
        {:error, :missing_current}
    end
  end

  @doc """
  Opens existing column families read-only. The caller supplies the original
  partition count (default 24) and closes its independent handle with `close/1`.
  An absent directory returns `{:error, :not_found}`.
  """
  @spec open_readonly_partitioned(Path.t(), pos_integer()) ::
          {:ok, db_ref()} | {:error, term()}
  def open_readonly_partitioned(path, num_partitions \\ @default_num_partitions) do
    if File.exists?(path) do
      cf_names = get_existing_cf_names(path)
      partitioned_cfs = build_partitioned_cf_names(num_partitions)
      all_cfs = Enum.uniq(cf_names ++ partitioned_cfs)

      cf_descriptors = descriptors(all_cfs, true)

      case :rocksdb.open_readonly(to_charlist(path), [], cf_descriptors) do
        {:ok, db, cf_handles} ->
          cf_map = build_cf_map(all_cfs, cf_handles)
          {:ok, {db, cf_map}}

        {:error, reason} ->
          {:error, reason}
      end
    else
      {:error, :not_found}
    end
  end

  # ============================================================================
  # Partitioned Journal Operations (used by the database owner)
  # ============================================================================

  @doc """
  Appends one raw map using the options of `append_batch_to_partition/5`.
  Returns `{:ok, sequence}` or an error.
  """
  @spec append_to_partition(db_ref(), workflow_id(), map(), partition_config(), keyword()) ::
          {:ok, sequence()} | {:error, :sequence_mismatch | term()}
  def append_to_partition({db, cf_map}, workflow_id, entry, partition_config, opts \\ []) do
    append_batch_to_partition({db, cf_map}, workflow_id, [entry], partition_config, opts)
  end

  @doc """
  Commits raw entries and their head in one write batch under a single writer.

  `:expected_sequence` checks the current cursor. A supplied `:operation`
  (`Runic.Runner.Store.Append`) takes precedence and records a receipt.
  `:runic` enables the Store identity marker (default `false`). `:sync`
  requests synchronous writes. The owner supplies its configured sync policy.
  """
  def append_batch_to_partition({db, _} = ref, id, entries, config, opts) do
    with {:ok, marker} <- identity_marker(ref, id, config, Keyword.get(opts, :runic, false)),
         {:write, last, puts} <- prepare(ref, id, entries, config, opts, marker),
         :ok <- Runic.RocksDB.Batch.write(db, puts, Keyword.take(opts, [:sync])) do
      {:ok, last}
    end
  end

  # Distinct encoded ids are required. The single writer sees one consistent
  # set of heads. Validate every operation before publishing any column family.
  @doc false
  def append_many(ref, requests, count, options),
    do: append_many(ref, requests, count, options, [])

  @doc false
  def append_many(ref, requests, count, options, facts) do
    config = partition_config_for("__facts__", count)

    with {:ok, puts} <- prepare_facts(ref, facts, config) do
      write_many(ref, requests, count, options, if(puts == [], do: [], else: [puts]))
    end
  end

  defp write_many({db, _} = ref, requests, count, options, initial) do
    requests
    |> Enum.reduce_while({[], initial}, fn {id, entries, op}, {heads, groups} ->
      config = partition_config_for(id, count)

      with {:ok, marker} <- identity_marker(ref, id, config, true),
           {:write, last, puts} <- prepare(ref, id, entries, config, [operation: op], marker) do
        {:cont, {[last | heads], [puts | groups]}}
      else
        {:ok, last} -> {:cont, {[last | heads], groups}}
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:error, _} = error ->
        error

      {heads, []} ->
        {:ok, Enum.reverse(heads)}

      {heads, groups} ->
        with :ok <- Runic.RocksDB.Batch.write(db, Stream.concat(groups), options),
             do: {:ok, Enum.reverse(heads)}
    end
  end

  defp prepare({db, cf_map} = ref, workflow_id, entries, config, opts, marker) do
    pos = position(ref, workflow_id, config)
    head = pos.cursor
    expected = Keyword.get(opts, :expected_sequence)
    intent = Keyword.get(opts, :operation)

    cond do
      intent && entries == [] ->
        {:error, :empty_batch}

      intent ->
        cf = Map.fetch!(cf_map, config.metadata_cf)
        key = receipt_key(workflow_id, intent.operation_id)
        digest = Append.digest(intent, entries)
        prior = metadata_value(db, cf, key, nil)

        case Append.decide(intent, digest, pos, prior) do
          :commit ->
            receipt = {:put, cf, key, :erlang.term_to_binary({digest, head + length(entries)})}
            event_writes(ref, workflow_id, entries, config, head, [receipt | marker])

          result ->
            result
        end

      expected != nil and expected != head ->
        {:error, :sequence_mismatch}

      entries == [] ->
        {:ok, head}

      true ->
        event_writes(ref, workflow_id, entries, config, head, marker)
    end
  end

  # The single writer checks legacy state and atomically installs the scheme
  # with the first event or log. Concurrent first writes cannot race this check.
  defp identity_marker(_, _, _, false), do: {:ok, []}

  defp identity_marker({_, families} = ref, id, config, true) do
    case get_state_from_partition(ref, id, "runic_identity_scheme", config) do
      {:ok, :sha256_v1} ->
        {:ok, []}

      {:error, :not_found} ->
        with 0 <- current_sequence_from_partition(ref, id, config),
             {:error, :not_found} <- get_state_from_partition(ref, id, "log", config),
             {:error, :not_found} <- get_state_from_partition(ref, id, "snapshot", config) do
          key = state_key(id, "runic_identity_scheme")

          {:ok,
           [
             {:put, Map.fetch!(families, config.state_cf), key,
              :erlang.term_to_binary(:sha256_v1)}
           ]}
        else
          _ -> {:error, {:incompatible_runic_identity_scheme, id}}
        end

      _ ->
        {:error, {:incompatible_runic_identity_scheme, id}}
    end
  end

  @doc """
  Writes encoded Store state and the scheme marker together using native write options.
  """
  def put_runic_state({db, families} = ref, id, key, value, config, opts) do
    with {:ok, marker} <- identity_marker(ref, id, config, true) do
      put =
        {:put, Map.fetch!(families, config.state_cf), state_key(id, key),
         :erlang.term_to_binary(value)}

      Runic.RocksDB.Batch.write(db, [put | marker], opts)
    end
  end

  defp event_writes({_, cf_map}, workflow_id, entries, config, head, extra) do
    journal = Map.fetch!(cf_map, config.journals_cf)
    metadata = Map.fetch!(cf_map, config.metadata_cf)
    last = head + length(entries)
    timestamp = DateTime.utc_now()

    puts =
      entries
      |> Stream.with_index(head + 1)
      |> Stream.map(fn {entry, seq} ->
        value = Map.merge(entry, %{sequence: seq, timestamp: timestamp})
        {:put, journal, journal_entry_key(workflow_id, seq), :erlang.term_to_binary(value)}
      end)

    marker = {:put, metadata, sequence_key(workflow_id), :erlang.term_to_binary(last)}
    {:write, last, Stream.concat(puts, [marker | extra])}
  end

  # Only the serialized owner writes this DB. Complete every lookup in the
  # same call, so no snapshot or iterator needs to escape to the reader.
  @doc false
  def read_tails({db, families}, ids, partitions, count) do
    tails =
      ids
      |> Enum.uniq()
      |> Enum.group_by(&partition_config_for(&1, partitions))
      |> Enum.reduce(%{}, fn {config, keys}, acc ->
        metadata = Map.fetch!(families, config.metadata_cf)
        state = Map.fetch!(families, config.state_cf)
        journal = Map.fetch!(families, config.journals_cf)

        positions =
          keys
          |> Enum.flat_map(&[generation_key(&1), sequence_key(&1)])
          |> fetch_many(db, metadata, 0)
          |> Enum.chunk_every(2)
          |> Enum.zip_with(keys, fn [gen, head], id ->
            {id, %{generation: gen, cursor: head}}
          end)

        active = for {id, %{cursor: head}} <- positions, head > 0, do: id

        markers =
          active
          |> Enum.map(&state_key(&1, "runic_identity_scheme"))
          |> fetch_many(db, state, nil)

        Enum.zip(active, markers)
        |> Enum.each(fn
          {_, :sha256_v1} -> :ok
          {id, _} -> throw({:tail_error, {:incompatible_runic_identity_scheme, id}})
        end)

        wanted =
          for {id, %{cursor: head}} <- positions,
              head > 0,
              seq <- max(1, head - count + 1)..head,
              do: {id, seq}

        entries =
          wanted
          |> Enum.map(fn {id, seq} -> journal_entry_key(id, seq) end)
          |> fetch_many(db, journal, nil)

        events =
          Enum.zip(wanted, entries)
          |> Enum.group_by(&elem(elem(&1, 0), 0), fn
            {{_, seq}, %{sequence: seq, payload: event}} -> event
            _ -> throw({:tail_error, :journal_gap})
          end)

        Enum.reduce(positions, acc, fn {id, pos}, tails ->
          Map.put(tails, id, {pos, Map.get(events, id, [])})
        end)
      end)

    {:ok, Enum.map(ids, &Map.fetch!(tails, &1))}
  catch
    {:tail_error, reason} -> {:error, reason}
  end

  defp fetch_many([], _, _, _), do: []

  defp fetch_many(keys, db, family, default) do
    results = :rocksdb.multi_get(db, family, keys, [])
    if length(results) != length(keys), do: throw({:tail_error, :short_read})

    Enum.map(results, fn
      {:ok, bytes} -> :erlang.binary_to_term(bytes)
      :not_found -> default
      {:error, reason} -> throw({:tail_error, reason})
    end)
  end

  @doc """
  Reads exactly the inclusive sequence range from the supplied snapshot. A gap fails the page.
  """
  def read_page({db, cf_map}, workflow_id, config, first, last, snapshot) do
    keys = for seq <- first..last, do: journal_entry_key(workflow_id, seq)
    family = Map.fetch!(cf_map, config.journals_cf)

    :rocksdb.multi_get(db, family, keys, snapshot: snapshot)
    |> Enum.with_index(first)
    |> Enum.reduce_while({:ok, []}, fn
      {{:ok, data}, seq}, {:ok, acc} ->
        case :erlang.binary_to_term(data) do
          %{sequence: ^seq} = entry -> {:cont, {:ok, [entry | acc]}}
          _ -> {:halt, {:error, {:invalid_journal_entry, seq}}}
        end

      {:not_found, seq}, _ ->
        {:halt, {:error, {:journal_gap, seq}}}

      {{:error, reason}, _}, _ ->
        {:halt, {:error, reason}}
    end)
    |> case do
      {:ok, entries} -> {:ok, Enum.reverse(entries)}
      error -> error
    end
  end

  @doc """
  Read all journal entries for a workflow from its partition, ordered by sequence.
  """
  @spec read_stream_from_partition(db_ref(), workflow_id(), partition_config()) ::
          {:ok, [journal_entry()]} | {:error, term()}
  def read_stream_from_partition(ref, id, config) do
    case current_sequence_from_partition(ref, id, config) do
      0 ->
        {:ok, []}

      head ->
        with {:ok, view} <- create_snapshot(ref) do
          try do
            read_page(ref, id, config, 1, head, view)
          after
            :rocksdb.release_snapshot(view)
          end
        end
    end
  end

  @doc """
  Returns the current generation and cursor. Both start at zero for a new ID.
  """
  def position({db, families} = ref, id, config) do
    metadata = Map.fetch!(families, config.metadata_cf)

    %{
      cursor: current_sequence_from_partition(ref, id, config),
      generation: metadata_value(db, metadata, generation_key(id), 0)
    }
  end

  defp generation_key(id), do: <<"generation:", id::binary>>
  defp receipt_prefix(id), do: <<"receipt:", byte_size(id)::32, id::binary>>
  defp receipt_key(id, operation), do: receipt_prefix(id) <> operation

  defp metadata_value(db, cf, key, default) do
    case :rocksdb.get(db, cf, key, []) do
      {:ok, value} -> :erlang.binary_to_term(value)
      :not_found -> default
    end
  end

  @doc """
  Get current sequence number for a workflow from its partition.
  """
  @spec current_sequence_from_partition(db_ref(), workflow_id(), partition_config()) ::
          non_neg_integer()
  def current_sequence_from_partition({db, cf_map}, workflow_id, partition_config) do
    %{metadata_cf: metadata_cf} = partition_config
    metadata_handle = Map.fetch!(cf_map, metadata_cf)
    seq_key = sequence_key(workflow_id)

    case :rocksdb.get(db, metadata_handle, seq_key, []) do
      {:ok, bin} -> :erlang.binary_to_term(bin)
      not_found when not_found in [:not_found, :undefined] -> 0
    end
  end

  # ============================================================================
  # Partitioned State Operations (used by the database owner)
  # ============================================================================

  @doc false
  def put_facts({db, _} = ref, rows, config, opts) do
    with {:ok, puts} <- prepare_facts(ref, rows, config) do
      if puts == [], do: :ok, else: Runic.RocksDB.Batch.write(db, puts, opts)
    end
  end

  defp prepare_facts(_, [], _), do: {:ok, []}

  defp prepare_facts({db, cf_map}, rows, config) do
    # One owner serializes the read/check/write operation. Validate every
    # existing value before issuing a single native batch for missing keys.
    family = Map.fetch!(cf_map, config.state_cf)
    keys = Enum.map(rows, fn {id, _} -> state_key("__facts__", id) end)
    existing = :rocksdb.multi_get(db, family, keys, [])
    if length(existing) != length(keys), do: throw({:error, :short_read})

    puts =
      Enum.zip_reduce([keys, rows, existing], [], fn
        [key, {_, value}, :not_found], acc ->
          [{:put, family, key, :erlang.term_to_binary(value)} | acc]

        [_, {_, value}, {:ok, bytes}], acc ->
          if :erlang.binary_to_term(bytes) === value,
            do: acc,
            else: throw({:error, :fact_conflict})

        [_, _, {:error, _} = error], _ ->
          throw(error)
      end)

    {:ok, puts}
  rescue
    ArgumentError -> {:error, :invalid_fact}
  catch
    {:error, _} = error -> error
  end

  @doc """
  Writes a term under a raw state key with native write options (default `[]`).
  """
  @spec put_state_in_partition(db_ref(), workflow_id(), String.t(), term(), partition_config()) ::
          :ok | {:error, term()}
  def put_state_in_partition({db, cf_map}, workflow_id, key, value, partition_config, opts \\ []) do
    %{state_cf: state_cf} = partition_config
    state_handle = Map.fetch!(cf_map, state_cf)
    state_key = state_key(workflow_id, key)
    :rocksdb.put(db, state_handle, state_key, :erlang.term_to_binary(value), opts)
  end

  @doc """
  Get materialized state value for a workflow from its partition.
  """
  @spec get_state_from_partition(db_ref(), workflow_id(), String.t(), partition_config()) ::
          {:ok, term()} | {:error, :not_found}
  def get_state_from_partition({db, cf_map}, workflow_id, key, partition_config) do
    %{state_cf: state_cf} = partition_config
    state_handle = Map.fetch!(cf_map, state_cf)
    state_key = state_key(workflow_id, key)

    case :rocksdb.get(db, state_handle, state_key, []) do
      {:ok, bin} -> {:ok, :erlang.binary_to_term(bin)}
      not_found when not_found in [:not_found, :undefined] -> {:error, :not_found}
    end
  end

  @doc """
  Delete materialized state for a workflow from its partition.
  """
  @spec delete_state_from_partition(db_ref(), workflow_id(), String.t(), partition_config()) ::
          :ok | {:error, term()}
  def delete_state_from_partition({db, cf_map}, workflow_id, key, partition_config) do
    %{state_cf: state_cf} = partition_config
    state_handle = Map.fetch!(cf_map, state_cf)
    state_key = state_key(workflow_id, key)
    :rocksdb.delete(db, state_handle, state_key, [])
  end

  @doc "Delete exact Runic keys only. Other streams can share a delimited prefix."
  def delete_runic_stream({db, cf_map} = ref, id, config, opts) do
    head = current_sequence_from_partition(ref, id, config)
    journal = Map.fetch!(cf_map, config.journals_cf)
    state = Map.fetch!(cf_map, config.state_cf)
    metadata = Map.fetch!(cf_map, config.metadata_cf)
    events = Stream.map(1..head//1, &{:delete, journal, journal_entry_key(id, &1)})

    generation = position(ref, id, config).generation + 1

    keys =
      for key <- ["log", "snapshot", "runic_identity_scheme"],
          do: {:delete, state, state_key(id, key)}

    marker = {:put, metadata, generation_key(id), :erlang.term_to_binary(generation)}
    receipts = matching_keys(db, metadata, receipt_prefix(id))
    deletes = Stream.map(receipts, &{:delete, metadata, &1})

    Runic.RocksDB.Batch.write(
      db,
      Stream.concat([events, deletes, [marker, {:delete, metadata, sequence_key(id)} | keys]]),
      opts
    )
  end

  defp matching_keys(db, family, prefix) do
    Stream.resource(
      fn ->
        {:ok, iter} = :rocksdb.iterator(db, family, [])
        {iter, {:seek, prefix}}
      end,
      fn {iter, move} = state ->
        case :rocksdb.iterator_move(iter, move) do
          {:ok, key, _} ->
            if String.starts_with?(key, prefix), do: {[key], {iter, :next}}, else: {:halt, state}

          {:error, :invalid_iterator} ->
            {:halt, state}
        end
      end,
      fn {iter, _} -> :rocksdb.iterator_close(iter) end
    )
  end

  # Partitioning Utilities (pure functions)
  # ============================================================================

  @doc """
  Returns the zero-based remainder of `:erlang.phash2/1` modulo the partition count.
  """
  @spec partition_id(workflow_id(), pos_integer()) :: non_neg_integer()
  def partition_id(workflow_id, num_partitions) when is_binary(workflow_id) do
    rem(:erlang.phash2(workflow_id), num_partitions)
  end

  @doc """
  Get partition configuration for a workflow.

  Returns the column family names for the workflow's partition.
  """
  @spec partition_config_for(workflow_id(), pos_integer()) :: partition_config()
  def partition_config_for(workflow_id, num_partitions) do
    partition = partition_id(workflow_id, num_partitions)

    %{
      num_partitions: num_partitions,
      journals_cf: "p#{partition}_journals",
      state_cf: "p#{partition}_state",
      metadata_cf: "p#{partition}_metadata"
    }
  end

  @doc """
  Build column family names for all partitions.
  """
  @spec build_partitioned_cf_names(pos_integer()) :: [String.t()]
  def build_partitioned_cf_names(num_partitions) do
    for partition <- 0..(num_partitions - 1),
        cf <- ["p#{partition}_journals", "p#{partition}_state", "p#{partition}_metadata"] do
      cf
    end
  end

  @doc """
  Merges native database overrides with the adapter defaults.

    * `:create_if_missing` and `:create_missing_column_families` — `true`.
    * `:max_open_files` — `-1` (unlimited).
    * `:write_buffer_size` and `:target_file_size_base` — 64 MiB each.
    * `:max_write_buffer_number` — `max(4, div(num_partitions, 6))`.
    * `:min_write_buffer_number_to_merge` — 2.
    * `:level_compaction_dynamic_level_bytes` — `true`.
    * `:max_background_jobs` — twice the online scheduler count, minimum 8.
    * `:bytes_per_sync` — 1 MiB.

  Additional keys pass through to the installed Erlang RocksDB binding.
  `open_partitioned/3` handles the separate `:state_bloom_filter` option.
  """
  @spec build_partitioned_db_options(pos_integer(), map()) :: keyword()
  def build_partitioned_db_options(num_partitions, opts \\ %{}) do
    schedulers = System.schedulers_online()
    max_bg_jobs = max(8, schedulers * 2)

    defaults = %{
      create_if_missing: true,
      create_missing_column_families: true,
      max_open_files: -1,
      write_buffer_size: 64 * 1024 * 1024,
      max_write_buffer_number: max(4, div(num_partitions, 6)),
      min_write_buffer_number_to_merge: 2,
      target_file_size_base: 64 * 1024 * 1024,
      level_compaction_dynamic_level_bytes: true,
      max_background_jobs: max_bg_jobs,
      bytes_per_sync: 1024 * 1024
    }

    Map.merge(defaults, opts)
    |> Enum.to_list()
  end

  # ============================================================================
  # Snapshot and Checkpoint Operations
  # ============================================================================

  @doc """
  Returns a point-in-time read view. The caller releases it with `:rocksdb.release_snapshot/1`.
  """
  @spec create_snapshot(db_ref()) :: {:ok, reference()} | {:error, term()}
  def create_snapshot({db, _cf_map}) do
    :rocksdb.snapshot(db)
  end

  @doc """
  Create a checkpoint of the database at the given path.

  Checkpoints are lightweight, hardlink-based copies.
  """
  @spec create_checkpoint(db_ref(), Path.t()) :: :ok | {:error, term()}
  def create_checkpoint({db, _cf_map}, checkpoint_path) do
    File.mkdir_p!(Path.dirname(checkpoint_path))
    :rocksdb.checkpoint(db, to_charlist(checkpoint_path))
  end

  # ============================================================================
  @doc """
  Close a RocksDB database.
  """
  @spec close(db_ref()) :: :ok | {:error, term()}
  def close({db, _cf_map}) do
    :rocksdb.close(db)
  end

  # ============================================================================
  # Private Helpers
  # ============================================================================

  defp validate_filter(value) when is_boolean(value), do: :ok
  defp validate_filter(_), do: {:error, :invalid_state_bloom_filter}

  # Facts and potentially very large snapshots share a state family. A point
  # lookup can probe an unrelated L0 file even outside its key range. Reject
  # absent keys before reading or decompressing that file's data block.
  defp descriptors(names, filter?) do
    Enum.map(names, fn name ->
      opts =
        if filter? and Regex.match?(~r/^p[0-9]+_state$/, name),
          do: [block_based_table_options: [bloom_filter_policy: 10]],
          else: []

      {to_charlist(name), opts}
    end)
  end

  defp open_with_column_families(path, cf_names, db_opts, filter?) do
    all_cfs =
      if File.exists?(path) do
        existing = get_existing_cf_names(path)
        Enum.uniq(existing ++ cf_names)
      else
        ["default" | cf_names]
      end

    cf_descriptors = descriptors(all_cfs, filter?)

    case :rocksdb.open(to_charlist(path), db_opts, cf_descriptors) do
      {:ok, db, cf_handles} ->
        cf_map = build_cf_map(all_cfs, cf_handles)
        {:ok, {db, cf_map}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp get_existing_cf_names(path) do
    case :rocksdb.list_column_families(to_charlist(path), []) do
      {:ok, cfs} -> Enum.map(cfs, &to_string/1)
      _ -> ["default"]
    end
  end

  defp build_cf_map(cf_names, cf_handles) do
    cf_names
    |> Enum.zip(cf_handles)
    |> Map.new()
  end

  defp journal_entry_key(workflow_id, sequence) do
    seq_str = String.pad_leading(to_string(sequence), 20, "0")
    "#{workflow_id}:#{seq_str}"
  end

  defp sequence_key(workflow_id), do: "seq:#{workflow_id}"

  defp state_key(workflow_id, key), do: "#{workflow_id}:#{key}"
end
