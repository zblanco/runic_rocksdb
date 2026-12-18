defmodule Runic.RocksDB.JournalTest do
  use ExUnit.Case
  alias Runic.RocksDB.Journal

  alias Runic.RocksDB
  alias Runic.RocksDB.Store
  alias Runic.Runner.Store.Append
  @moduletag :tmp_dir

  test "group validation respects the legacy ID codec and identity marker", %{tmp_dir: tmp} do
    owner = start_supervised!({RocksDB, path: Path.join(tmp, "journal"), num_partitions: 2})
    {:ok, state} = Store.init_store(database: owner, id_format: :string)
    {:ok, pos} = Store.position(:first, state)
    op = Append.new(pos)

    assert {:error, :duplicate_stream} =
             Store.append_many_once([{:first, [1], op}, {"first", [2], op}], state)

    assert :ok = RocksDB.put_state(owner, "legacy", "log", :old)

    assert {:error, {:incompatible_runic_identity_scheme, "legacy"}} =
             Store.append_many_once([{:first, [1], op}, {"legacy", [2], op}], state)

    assert {:ok, ^pos} = Store.position(:first, state)
    assert {:error, :not_found} = RocksDB.get_state(owner, "first", "runic_identity_scheme")

    other =
      Enum.find(1..50, fn n ->
        Journal.partition_config_for("id#{n}", 2) != Journal.partition_config_for("first", 2)
      end)

    assert other

    assert {:ok, [1, 2]} =
             Store.append_many_once([{:first, [1], op}, {"id#{other}", [2, 3], op}], state)

    assert {:ok, 1} = Store.append_once("first", [1], op, state)
    assert {:ok, rows} = Store.stream("id#{other}", state)
    assert [2, 3] = Enum.to_list(rows)

    assert {:ok, [{_, [2, 3]}, {_, [1]}, {_, [1]}]} =
             Store.read_tails(["id#{other}", :first, "first"], 2, state)

    :ok = RocksDB.put_state(owner, "first", "runic_identity_scheme", :unknown)

    assert {:error, {:incompatible_runic_identity_scheme, "first"}} =
             Store.read_tails(["id#{other}", :first], 1, state)
  end

  test "opening a nonempty directory without CURRENT never clears data", %{tmp_dir: tmp} do
    file = Path.join(tmp, "existing")
    File.write!(file, "preserve")
    assert {:error, :missing_current} = Journal.open_partitioned(tmp, 1)
    assert File.read!(file) == "preserve"
  end

  test "a different partition count cannot silently remap existing streams", %{tmp_dir: tmp} do
    path = Path.join(tmp, "journal")
    {:ok, db} = Journal.open_partitioned(path, 2)
    :ok = Journal.close(db)
    assert {:error, :partition_layout_mismatch} = Journal.open_partitioned(path, 1)
    assert {:ok, db} = Journal.open_partitioned(path, 2)
    :ok = Journal.close(db)
  end
end
