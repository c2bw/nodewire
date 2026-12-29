defmodule NodeWire.TestTLS do
  def server_options,
    do: [certfile: ~c"test/fixtures/server.pem", keyfile: ~c"test/fixtures/server.key"]

  def client_options, do: [verify: :verify_peer, cacertfile: ~c"test/fixtures/ca.pem"]

  @doc "The transport named by NODEWIRE_TRANSPORT, `:tls` or `:quic`."
  def name do
    case System.get_env("NODEWIRE_TRANSPORT", "tls") do
      "tls" -> :tls
      "quic" -> :quic
    end
  end

  @doc "The `:transport` option for that transport. Clients connect to localhost."
  def transport(role, port, extra_options \\ []) do
    host = if role == :client, do: [host: "localhost"], else: []
    options = Keyword.merge(options(name(), role), extra_options)
    {name(), host ++ [port: port, options: options]}
  end

  defp options(:tls, :server), do: server_options()
  defp options(:tls, :client), do: client_options()

  defp options(:quic, :server),
    do: [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]

  defp options(:quic, :client), do: [cacertfile: "test/fixtures/ca.pem"]

  def phases(:server),
    do: [
      initial: :initializing,
      ready: :ready,
      states: %{
        initializing: %{incoming: [:ready], outgoing: [:runtime_bundle], next: [:ready]},
        ready: %{incoming: [:progress, :result, :resource_sample], outgoing: [:command], next: []}
      }
    ]

  def phases(:client),
    do: [
      initial: :initializing,
      ready: :ready,
      states: %{
        initializing: %{incoming: [:runtime_bundle], outgoing: [:ready], next: [:ready]},
        ready: %{incoming: [:command], outgoing: [:progress, :result, :resource_sample], next: []}
      }
    ]

  def server_opts(test, extra \\ []),
    do:
      Keyword.merge(
        [
          protocols: [NodeWire.TestProtocol],
          handler: NodeWire.TestHandler,
          handler_args: %{test: test},
          transport: transport(:server, 0),
          phases: phases(:server),
          lifecycle_observer: test
        ],
        extra
      )

  def client_opts(test, port, extra \\ []),
    do:
      Keyword.merge(
        [
          protocols: [NodeWire.TestProtocol],
          handler: NodeWire.TestHandler,
          handler_args: %{test: test},
          transport: transport(:client, port),
          phases: phases(:client),
          reconnect: [enabled: false]
        ],
        extra
      )
end
