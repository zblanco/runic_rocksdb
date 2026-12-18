defmodule Runic.RocksDB.Batch do
  @moduledoc false

  # Own the native batch only for this call, including when encoding raises.
  def write(db, operations, options \\ []) do
    with {:ok, batch} <- :rocksdb.batch() do
      try do
        Enum.each(operations, fn
          {:put, family, key, value} -> :ok = :rocksdb.batch_put(batch, family, key, value)
          {:delete, family, key} -> :ok = :rocksdb.batch_delete(batch, family, key)
        end)

        :rocksdb.write_batch(db, batch, options)
      after
        :rocksdb.release_batch(batch)
      end
    end
  end
end
