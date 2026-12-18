defmodule Runic.RocksDB.StateFilterTest do
  use ExUnit.Case
  alias Runic.RocksDB
  alias Runic.RocksDB.Journal
  @moduletag :tmp_dir

  test "point reads skip a large, unrelated snapshot in a second state file", %{tmp_dir: tmp} do
    {:ok, stats} = :rocksdb.new_statistics()
    {:ok, db} = RocksDB.start_link(path: tmp, num_partitions: 1, db_options: %{statistics: stats})

    try do
      {:ok, {ref, cfs}} = RocksDB.get_db_ref(db)
      :ok = RocksDB.put_state(db, "__facts__", "k", 42)
      :ok = :rocksdb.flush(ref, cfs["p0_state"], wait: true)
      blob = :binary.copy(<<0>>, 1_048_576)
      :ok = RocksDB.put_state(db, "runic:w", "snapshot", blob)
      :ok = :rocksdb.flush(ref, cfs["p0_state"], wait: true)
      {:ok, baseline} = :rocksdb.statistics_ticker(stats, :block_cache_bytes_read)
      for _ <- 1..12, do: assert({:ok, 42} = RocksDB.get_state(db, "__facts__", "k"))
      {:ok, read} = :rocksdb.statistics_ticker(stats, :block_cache_bytes_read)
      assert read - baseline < byte_size(blob)
      assert {:ok, ^blob} = RocksDB.get_state(db, "runic:w", "snapshot")
    after
      RocksDB.stop(db)
      :rocksdb.release_statistics(stats)
    end
  end

  test "old and filtered state files remain readable in either configuration", %{tmp_dir: tmp} do
    assert {:error, :invalid_state_bloom_filter} =
             Journal.open_partitioned(tmp, 1, %{state_bloom_filter: :no})

    for {flag, i} <- Enum.with_index([false, true, false]) do
      {:ok, db} =
        RocksDB.start_link(path: tmp, num_partitions: 1, db_options: %{state_bloom_filter: flag})

      try do
        {:ok, {ref, cfs}} = RocksDB.get_db_ref(db)
        :ok = RocksDB.put_state(db, "workflow", Integer.to_string(i), i)
        :ok = :rocksdb.flush(ref, cfs["p0_state"], wait: true)

        for j <- 0..i,
            do: assert({:ok, ^j} = RocksDB.get_state(db, "workflow", Integer.to_string(j)))
      after
        RocksDB.stop(db)
      end
    end

    {:ok, ro} = Journal.open_readonly_partitioned(tmp, 1)

    try do
      config = Journal.partition_config_for("workflow", 1)

      for j <- 0..2,
          do:
            assert(
              {:ok, ^j} =
                Journal.get_state_from_partition(ro, "workflow", Integer.to_string(j), config)
            )
    after
      Journal.close(ro)
    end
  end
end
