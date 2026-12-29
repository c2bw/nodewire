# On QUIC, only the files tagged :shared run, without their :tls_only tests.
exclude =
  if NodeWire.TestTLS.name() == :quic do
    unshared =
      for file <- Path.wildcard(Path.join(__DIR__, "*_test.exs")),
          not String.contains?(File.read!(file), "@moduletag :shared"),
          do: {:file, file}

    [:tls_only | unshared]
  else
    []
  end

ExUnit.start(exclude: exclude)
Logger.configure(level: :warning)

# The first connection loads much of Erlang's TLS code, which can take longer on
# a busy machine than tests wait.
{:ok, server} = NodeWire.Server.start_link(NodeWire.TestTLS.server_opts(self()))
port = NodeWire.Server.port(server)
{:ok, client} = NodeWire.Client.start_link(NodeWire.TestTLS.client_opts(self(), port))

receive do
  {:nodewire, :ready, _, _} -> :ok
after
  30_000 -> raise "the first connection failed"
end

GenServer.stop(client)
Supervisor.stop(server)
