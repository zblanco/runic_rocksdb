defmodule Runic.RocksDB.ExamplesTest do
  use ExUnit.Case, async: false

  for example <- ~w(recovery journal) do
    test "#{example} runs against a fresh database" do
      Code.eval_file("../examples/#{unquote(example)}.exs", __DIR__)
    end
  end
end
