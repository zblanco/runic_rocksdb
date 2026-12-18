defmodule Runic.RocksDB.MixProject do
  use Mix.Project

  def project do
    [
      app: :runic_rocksdb,
      version: "0.1.0-dev",
      elixir: "~> 1.18",
      name: "Runic RocksDB",
      description: "Embedded RocksDB journal, facts and snapshots for Runic workflows",
      source_url: "https://github.com/zblanco/runic_rocksdb",
      package: [
        licenses: ["Apache-2.0"],
        links: %{"GitHub" => "https://github.com/zblanco/runic_rocksdb"}
      ],
      docs: [main: "readme", extras: ["README.md", "usage-rules.md"]],
      deps: [
        {:runic, github: "zblanco/runic", ref: "7c9055dd8f6f187bf42ec404bb57d913f008e02e"},
        {:ex_doc, "~> 0.40.0", only: :dev, runtime: false},
        {:rocksdb, "~> 3.2.1", system_env: rocksdb_env()}
      ]
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto]]

  # Linux hosts with liburing need the NIF to retain the library.
  defp rocksdb_env do
    if :os.type() == {:unix, :linux} and File.exists?("/usr/include/liburing.h") do
      [{"ERLANG_ROCKSDB_OPTS", "-DCMAKE_MODULE_LINKER_FLAGS=-Wl,--no-as-needed,-luring"}]
    else
      []
    end
  end
end
