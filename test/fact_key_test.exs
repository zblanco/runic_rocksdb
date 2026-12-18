defmodule Runic.RocksDB.FactKeyTest do
  use ExUnit.Case
  alias Runic.RocksDB
  alias Runic.RocksDB.Store

  @tag :tmp_dir
  test "reads complete legacy keys but never guesses from an abbreviated display", %{tmp_dir: tmp} do
    owner = start_supervised!({RocksDB, path: Path.join(tmp, "facts"), num_partitions: 1})
    {:ok, store} = Store.init_store(database: owner)

    for key <- [123, "123", :tool, {:tool, 1}, <<0, 255>>] do
      assert :ok = RocksDB.put_state(owner, "__facts__", "fact:" <> inspect(key), {:old, key})
      assert {:ok, {:old, ^key}} = Store.load_fact(key, store)
      assert :ok = Store.save_fact(key, :updated, store)
      assert {:ok, :updated} = Store.load_fact(key, store)
    end

    for key <- [{:tool, Runic.Workflow.Fact.new(value: 1).id}, String.duplicate("x", 5000)] do
      assert :ok = RocksDB.put_state(owner, "__facts__", "fact:" <> inspect(key), :ambiguous)
      assert {:error, :not_found} = Store.load_fact(key, store)
      assert :ok = Store.save_fact(key, :exact, store)
      assert {:ok, :exact} = Store.load_fact(key, store)
    end
  end
end
