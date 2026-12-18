Code.require_file("test/support/durable_store_contract.ex", Mix.Project.deps_paths()[:runic])

defmodule Runic.RocksDB.StoreTest do
  use Runic.TestSupport.DurableStoreContract,
    multi_stream: true,
    read_tails: true,
    fact_batches: true,
    owner: Runic.RocksDB,
    store: Runic.RocksDB.Store
end
