defmodule Runic.RocksDB.Store do
  @moduledoc """
  A `Runic.Runner.Store` backed by a running `Runic.RocksDB` owner.

  Runner calls this module to persist workflow events, referenced fact values,
  snapshots and operation receipts. Only the owner opens the directory. Store state
  identifies that owner and belongs in the last argument of most callbacks.

      {:ok, state} = Runic.RocksDB.Store.init_store(database: Jobs.DB)
      {:ok, position} = Runic.RocksDB.Store.position("audit", state)

  Direct clients use dedicated streams. Writing application records into an
  active Runner stream bypasses its ordering and recovery checks.

  `append_many_once/2` and `read_tails/3` are adapter extensions. They operate
  on streams within one database.
  """
  @behaviour Runic.Runner.Store
  alias Runic.RocksDB, as: JournalManager

  @impl true
  @doc """
  Binds the required `:database` name, Registry tuple or PID. Returns
  `{:error, :database_not_running}` if the owner is absent.

  `:id_format` defaults to `:term` (deterministic term encoding).
  Legacy `:string` uses `to_string/1`, so `:job` and `"job"` collide.
  The format and partition count must stay fixed across restarts.
  """
  def init_store(opts) do
    manager = Keyword.fetch!(opts, :database)
    format = Keyword.get(opts, :id_format, :term)

    cond do
      format not in [:term, :string] -> {:error, :invalid_id_format}
      GenServer.whereis(manager) == nil -> {:error, :database_not_running}
      true -> {:ok, %{manager: manager, id_format: format}}
    end
  end

  defp stream_id(id, %{id_format: :term}),
    do: "runic:" <> Base.url_encode64(:erlang.term_to_binary(id, [:deterministic]))

  defp stream_id(id, _), do: to_string(id)

  @impl true
  @doc "Returns the generation and last committed cursor together. Both start at zero. Deletion advances the generation and resets the cursor."
  def position(id, state), do: JournalManager.position(state.manager, stream_id(id, state))

  @impl true
  @doc """
  Commits stripped events, immutable values, head and receipt together.

  A batch with 1–64 produced facts totaling at most 256 KiB is eligible.
  `:separate` requests fact-first persistence before any write. Errors never
  authorize fallback. Retries use the original events and intent.
  """
  def append_with_facts(id, events, %Runic.Runner.Store.Append{} = intent, state) do
    with {:ok, stripped, values} <- Runic.Runner.Store.FactBatch.extract(events) do
      rows = Enum.map(values, fn {hash, value} -> {fact_key(hash), value} end)

      GenServer.call(
        state.manager,
        {:append_with_facts, {stream_id(id, state), entries(stripped), intent, rows}},
        30_000
      )
    end
  catch
    :exit, {:timeout, _} -> {:error, :outcome_unknown}
  end

  @impl true
  @doc """
  Conditionally appends a nonempty batch with a `Runic.Runner.Store.Append` intent.

  An exact retry returns the original `{:ok, cursor}` even after later writes.
  A changed intent, wrong head or deleted generation returns `:operation_conflict`,
  `:sequence_mismatch` or `:stale_generation` inside an error tuple.
  After `{:error, :outcome_unknown}` the same intent and events remain retryable.
  """
  def append_once(id, events, intent, state) when is_list(events) do
    key = stream_id(id, state)

    append_events(state.manager, key, events, intent)
  catch
    :exit, {:timeout, _} -> {:error, :outcome_unknown}
  end

  @doc """
  Returns `{:ok, [{position, events}, ...]}` in request order, including duplicates.

  Each list is oldest first and contains up to `count` recent events. Absent
  streams have an empty list. `count` is in `1..256` and `length(ids) * count`
  cannot exceed 256. Invalid bounds return `{:error, :invalid_tail_request}`.
  Callers bound event bytes.
  """
  @spec read_tails([term()], pos_integer(), Runic.Runner.Store.state()) ::
          {:ok, [{Runic.Runner.Store.Append.position(), [term()]}]} | {:error, term()}
  def read_tails(ids, count, state)
      when is_list(ids) and is_integer(count) and count in 1..256 and length(ids) * count <= 256 do
    if ids == [],
      do: {:ok, []},
      else: JournalManager.read_tails(state.manager, Enum.map(ids, &stream_id(&1, state)), count)
  end

  def read_tails(_, _, _), do: {:error, :invalid_tail_request}

  @doc """
  Commits a nonempty list of `{id, events, intent}` requests in one RocksDB write batch.

  Each encoded ID must be distinct and each batch nonempty. Matching receipts
  remain successful no-ops. A conflict rejects all new writes. Cursors follow
  request order. Callers bound the request size and retain the original list
  for retries after an uncertain result.
  """
  @spec append_many_once(
          [{term(), [term()], Runic.Runner.Store.Append.t()}],
          Runic.Runner.Store.state()
        ) ::
          {:ok, [non_neg_integer()]} | {:error, term()}
  def append_many_once(requests, state)
  def append_many_once([], _), do: {:error, :empty_batch}

  def append_many_once(requests, state) when is_list(requests) do
    encoded =
      Enum.reduce_while(requests, {MapSet.new(), []}, fn
        {id, [_ | _] = events, %Runic.Runner.Store.Append{} = op}, {seen, acc}
        when is_list(events) ->
          key = stream_id(id, state)

          if MapSet.member?(seen, key),
            do: {:halt, {:error, :duplicate_stream}},
            else: {:cont, {MapSet.put(seen, key), [{key, entries(events), op} | acc]}}

        {_, [], _}, _ ->
          {:halt, {:error, :empty_batch}}

        _, _ ->
          {:halt, {:error, :invalid_append}}
      end)

    case encoded do
      {:error, _} = error ->
        error

      {_, reversed} ->
        requests = Enum.reverse(reversed)
        JournalManager.append_many(state.manager, requests)
    end
  catch
    :exit, {:timeout, _} -> {:error, :outcome_unknown}
  end

  @impl true
  @doc "Publishes only at the matching generation and nonzero cursor. A mismatch returns `{:error, :stale_snapshot}`."
  def publish_snapshot(id, position, snapshot, state) do
    JournalManager.publish_snapshot(state.manager, stream_id(id, state), position, snapshot)
  end

  @impl Runic.Runner.Store
  @doc "Replaces the workflow log. This callback is independent of journal appends."
  def save(workflow_id, log, %{manager: manager} = state) do
    wf_id = stream_id(workflow_id, state)

    JournalManager.put_runic_state(manager, wf_id, "log", log)
  end

  @impl Runic.Runner.Store
  @doc "Returns `{:ok, log}` or `{:error, :not_found}` for the saved workflow log."
  def load(workflow_id, %{manager: manager} = state) do
    wf_id = stream_id(workflow_id, state)

    case JournalManager.get_state(manager, wf_id, "log") do
      {:ok, log} ->
        with :ok <- verify_identity_scheme(manager, wf_id), do: {:ok, log}

      {:error, :not_found} ->
        {:error, :not_found}
    end
  end

  # --- Store Behaviour (stream semantics — event-sourced) ---

  @impl Runic.Runner.Store
  @doc "Appends events in order and returns `{:ok, cursor}`. Repeated batches create new events. An empty list returns the current head."
  def append(workflow_id, events, %{manager: manager} = state) when is_list(events) do
    wf_id = stream_id(workflow_id, state)

    append_events(manager, wf_id, events, nil)
  end

  defp append_events(manager, workflow_id, events, operation) do
    JournalManager.append_batch(manager, workflow_id, entries(events),
      runic: true,
      operation: operation
    )
  end

  defp entries(events),
    do: Enum.map(events, fn event -> %{type: event_type(event), payload: event} end)

  @impl Runic.Runner.Store
  @doc "Returns the lazy event stream with the defaults of `stream/3`."
  def stream(workflow_id, state), do: stream(workflow_id, state, [])

  @impl Runic.Runner.Store
  @doc """
  Returns `{:ok, enumerable}` with a fixed upper cursor, or `{:error, :not_found}` for an empty journal.

    * `:after_cursor` — exclusive nonnegative cursor, default 0.
    * `:limit` — total event count, nonnegative or `nil` (default, through the captured head).
    * `:batch_size` — positive events per page, default 128, capped at 1,024.

  Invalid options return `{:error, :invalid_stream_options}`. A cursor past
  the head returns `{:error, {:cursor_ahead_of_journal, cursor, head}}`.
  One native snapshot is acquired per traversal and released on completion or early halt.
  The owner must remain alive. A failed page raises during enumeration.
  """
  def stream(workflow_id, %{manager: manager} = state, opts) do
    id = stream_id(workflow_id, state)
    cursor = Keyword.get(opts, :after_cursor, 0)
    limit = Keyword.get(opts, :limit)
    size = Keyword.get(opts, :batch_size, 128)
    {:ok, %{cursor: head, generation: generation}} = JournalManager.position(manager, id)

    cond do
      not (is_integer(cursor) and cursor >= 0 and is_integer(size) and size > 0) or
          not (is_nil(limit) or (is_integer(limit) and limit >= 0)) ->
        {:error, :invalid_stream_options}

      cursor > head ->
        {:error, {:cursor_ahead_of_journal, cursor, head}}

      head == 0 ->
        {:error, :not_found}

      true ->
        with :ok <- verify_identity_scheme(manager, id) do
          last = if limit, do: min(head, cursor + limit), else: head
          {:ok, pages(manager, id, generation, cursor + 1, last, min(size, 1024))}
        end
    end
  end

  # Pin one native read view per traversal and release it on early halt too.
  # Never convert a missing page into an apparently successful short replay.
  defp pages(manager, id, generation, first, last, size) do
    Stream.resource(
      fn ->
        case JournalManager.stream_snapshot(manager, id, generation) do
          {:ok, snapshot} -> {snapshot, first}
          {:error, reason} -> raise "journal replay failed: #{inspect(reason)}"
        end
      end,
      fn
        {_, next} = state when next > last ->
          {:halt, state}

        {snapshot, next} ->
          stop = min(next + size - 1, last)

          case JournalManager.read_page(manager, id, next, stop, snapshot) do
            {:ok, entries} -> {Enum.map(entries, & &1.payload), {snapshot, stop + 1}}
            {:error, reason} -> raise "journal replay failed: #{inspect(reason)}"
          end
      end,
      fn {snapshot, _} -> :rocksdb.release_snapshot(snapshot) end
    )
  end

  # --- Store Behaviour (fact storage — hybrid rehydration) ---

  @impl Runic.Runner.Store
  @doc "Stores one value. `Runic.Identity` keys are immutable. Legacy untyped single writes can replace a value."
  def save_fact(%Runic.Identity{} = id, value, state), do: save_facts([{id, value}], state)

  # Preserve the original mutable interface for untyped legacy keys.
  def save_fact(fact_hash, value, %{manager: manager}) do
    key = fact_key(fact_hash)
    # Facts are global within this database, use a synthetic workflow_id
    JournalManager.put_state(manager, "__facts__", key, value)
  end

  @impl Runic.Runner.Store
  @doc """
  Stores a nonempty group of immutable `{id, value}` pairs atomically.

  `Runic.Runner.Store.FactBatch.stream/1` groups up to 64 pairs or 256 KiB,
  with an oversized pair alone. Equal retries succeed. Conflicts return
  `{:error, :fact_conflict}` and invalid groups return `{:error, :invalid_fact_batch}`.
  """
  def save_facts(rows, %{manager: manager}) do
    with {:ok, values} <- Runic.Runner.Store.FactBatch.validate(rows) do
      JournalManager.put_facts(
        manager,
        Enum.map(values, fn {id, value} -> {fact_key(id), value} end)
      )
    end
  end

  @impl Runic.Runner.Store
  @doc "Returns `{:ok, value}` or `{:error, :not_found}` from the database-wide fact namespace."
  def load_fact(fact_hash, %{manager: manager}) do
    key = fact_key(fact_hash)

    case JournalManager.get_state(manager, "__facts__", key) do
      {:error, :not_found}
      when not is_struct(fact_hash, Runic.Identity) and not is_integer(fact_hash) ->
        load_legacy_fact(manager, fact_hash)

      result ->
        result
    end
  end

  # --- Store Behaviour (snapshots — faster recovery) ---

  @impl Runic.Runner.Store
  @doc "Replaces the cursor and snapshot without a head check. Concurrent publishers use `publish_snapshot/4`."
  def save_snapshot(workflow_id, cursor, snapshot, %{manager: manager} = state) do
    wf_id = stream_id(workflow_id, state)

    JournalManager.put_runic_state(manager, wf_id, "snapshot", {cursor, snapshot})
  end

  @impl Runic.Runner.Store
  @doc "Returns `{:ok, {cursor, snapshot}}` or `{:error, :not_found}`."
  def load_snapshot(workflow_id, %{manager: manager} = state) do
    wf_id = stream_id(workflow_id, state)

    case JournalManager.get_state(manager, wf_id, "snapshot") do
      {:ok, {cursor, snapshot}} ->
        with :ok <- verify_identity_scheme(manager, wf_id), do: {:ok, {cursor, snapshot}}

      {:error, :not_found} ->
        {:error, :not_found}
    end
  end

  # --- Store Behaviour (lifecycle) ---

  @impl Runic.Runner.Store
  @doc "Stores the supplied log via `save/3`. This does not create a physical RocksDB checkpoint."
  def checkpoint(workflow_id, log, state), do: save(workflow_id, log, state)

  @impl Runic.Runner.Store
  @doc "Removes the log, snapshot, events and receipts. The generation advances even for an absent stream. Shared facts remain."
  def delete(workflow_id, %{manager: manager} = state) do
    wf_id = stream_id(workflow_id, state)
    JournalManager.delete_runic_stream(manager, wf_id)
  end

  @impl Runic.Runner.Store
  @doc "Returns true when the stream has a saved log or a positive event cursor."
  def exists?(workflow_id, %{manager: manager} = state) do
    wf_id = stream_id(workflow_id, state)

    case JournalManager.get_state(manager, wf_id, "log") do
      {:ok, _} -> true
      {:error, :not_found} -> stream_exists?(wf_id, manager)
    end
  end

  # --- Private Helpers ---

  defp verify_identity_scheme(manager, workflow_id) do
    case JournalManager.get_state(manager, workflow_id, "runic_identity_scheme") do
      {:ok, :sha256_v1} -> :ok
      {:ok, _} -> {:error, {:incompatible_runic_identity_scheme, workflow_id}}
      {:error, :not_found} -> {:error, {:incompatible_runic_identity_scheme, workflow_id}}
      {:error, _} = error -> error
    end
  end

  defp fact_key(%Runic.Identity{} = identity) do
    "fact:" <> Runic.Identity.to_string(identity)
  end

  defp fact_key(hash) when is_integer(hash), do: "fact:" <> Integer.to_string(hash)

  defp fact_key(term) do
    "fact-term:v1:" <> Base.url_encode64(:erlang.term_to_binary(term, [:deterministic]))
  end

  # The old display codec can abbreviate identities, collections and long binaries.
  # Only consult it for simple keys whose entire representation was stored.
  defp load_legacy_fact(manager, key) do
    parts = if is_tuple(key), do: Tuple.to_list(key), else: [key]

    with true <- Enum.all?(parts, &(is_integer(&1) or is_atom(&1) or is_binary(&1))),
         display = inspect(key),
         ^display <- inspect(key, limit: :infinity, printable_limit: :infinity) do
      JournalManager.get_state(manager, "__facts__", "fact:" <> display)
    else
      _ -> {:error, :not_found}
    end
  end

  defp event_type(%{__struct__: mod}) do
    mod
    |> Module.split()
    |> List.last()
    |> Macro.underscore()
    |> String.to_atom()
  end

  defp event_type(_), do: :unknown

  defp stream_exists?(wf_id, manager), do: JournalManager.current_sequence(manager, wf_id) > 0
end
