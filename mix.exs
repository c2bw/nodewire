defmodule NodeWire.MixProject do
  use Mix.Project

  @version "0.3.0"
  @url "https://github.com/c2bw/nodewire"

  def project,
    do: [
      app: :node_wire,
      name: "NodeWire",
      version: @version,
      source_url: @url,
      elixir: ">= 1.18.0",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      package: package(),
      docs: docs(),
      description: "A library for native agent/server communication over TLS or QUIC",
      elixirc_paths: if(Mix.env() == :test, do: ["lib", "test/support"], else: ["lib"])
    ]

  def application, do: [extra_applications: [:ssl, :public_key, :crypto, :logger]]

  defp deps do
    [
      {:telemetry, "~> 1.3"},
      {:quicx, "~> 0.1.3", optional: true},
      {:ex_doc, "~> 0.40.5", only: :dev, runtime: false}
    ]
  end

  defp package do
    [
      name: "node_wire",
      files: [
        "lib",
        "guides",
        ".formatter.exs",
        "mix.exs",
        "README.md",
        "CHANGELOG.md",
        "LICENSE"
      ],
      licenses: ["MIT"],
      links: %{
        "GitHub" => @url,
        "Documentation" => "https://hexdocs.pm/node_wire"
      }
    ]
  end

  defp docs do
    [
      main: "readme",
      canonical: "https://hexdocs.pm/node_wire",
      source_ref: "v#{@version}",
      extras: [
        "README.md",
        "guides/getting-started.md",
        "guides/protocols.md",
        "guides/handlers-and-phases.md",
        "guides/sending-messages.md",
        "guides/ordering.md",
        "guides/connection-lifecycle.md",
        "guides/transports.md",
        "guides/tls.md",
        "guides/testing.md",
        "guides/telemetry.md",
        "CHANGELOG.md",
        "LICENSE"
      ],
      groups_for_extras: [Guides: ~r"^guides/"]
    ]
  end
end
