Code.require_file("test/support/group_commit_contract.ex", Mix.Project.deps_paths()[:runic])

defmodule Runic.RocksDB.GroupCommitTest do
  use Runic.TestSupport.GroupCommitContract, owner: Runic.RocksDB, store: Runic.RocksDB.Store
end
