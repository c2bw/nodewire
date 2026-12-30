defmodule Mix.Tasks.NodeWire.Gen.Certs do
  @shortdoc "Creates certificates for development"
  @moduledoc """
  Creates a certificate authority and a server certificate for development.

      mix node_wire.gen.certs
      mix node_wire.gen.certs --out priv/certs --host agents.local --host 192.168.1.5

  Options:

    * `--out` — the directory, `priv/certs` by default
    * `--host` — a name or IP address that agents connect to; can be repeated. By default,
      the certificate is for this machine only.
    * `--days` — how long they are valid, 30 by default
    * `--force` — replaces existing files

  Keep `server.key` out of version control. See `NodeWire.Certs`.
  """
  use Mix.Task

  @impl true
  def run(args) do
    {opts, rest} =
      OptionParser.parse!(args,
        strict: [out: :string, host: :keep, days: :integer, force: :boolean]
      )

    if rest != [], do: Mix.raise("unexpected arguments: #{Enum.join(rest, " ")}")
    {:ok, _} = Application.ensure_all_started(:public_key)
    hosts = Keyword.get_values(opts, :host)
    options = Keyword.take(opts, [:days, :force]) ++ if(hosts == [], do: [], else: [hosts: hosts])

    paths =
      try do
        NodeWire.Certs.generate!(opts[:out] || "priv/certs", options)
      rescue
        error in ArgumentError ->
          Mix.raise(Exception.message(error) <> " (--force replaces files)")
      end

    Mix.shell().info("""
    Created:

      #{paths.ca} for agents, as :cacertfile
      #{paths.cert} for the server, as :certfile
      #{paths.key} for the server, as :keyfile
    """)
  end
end
