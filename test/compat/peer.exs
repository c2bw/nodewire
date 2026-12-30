# One side of a compatibility check, run by run.sh. Both versions compile this file,
# so they share one protocol definition.
defmodule Compat.Wire do
  use NodeWire.Protocol, id: "nodewire.compat", version: 1, codec: :erlang_term

  # 0.1.3 ignores :order and :reply.
  message(:command, id: 1, order: :jobs, reply: :result)
  message(:progress, id: 2, order: :none)
  message(:result, id: 3, order: :jobs)
end

defmodule Compat.Handler do
  use NodeWire.Handler

  # Only this checkout has transports, and only it takes keys.
  @new Code.ensure_loaded?(NodeWire.Transport)
  def new?, do: Code.ensure_loaded?(NodeWire.Transport)

  def init(args), do: {:ok, args}
  def handshake_data(_, s), do: {:ok, %{"token" => s.token}, s}
  def authenticate(%{"token" => "secret"}, _, s), do: {:ok, "agent", s}
  def authenticate(_, _, s), do: {:error, :denied, s}
  def validate_message(_, payload, _, _), do: {:ok, payload}

  def handle_message({:command, %{"close" => true}}, _, s),
    do: {:noreply, s, [{:close, :normal}]}

  def handle_message({:command, job}, _, s),
    do: {:noreply, s, [{:send, {:progress, job}}, result(job)]}

  def handle_message(message, _, s) do
    send(s.test, message)
    {:noreply, s}
  end

  def handle_disconnect(reason, _, s), do: send(s.test, {:disconnected, reason}) && :ok

  if @new do
    defp result(job), do: {:send, {:result, job}, key: job["id"]}
  else
    defp result(job), do: {:send, {:result, job}}
  end
end

defmodule Compat.Peer do
  @fixtures Path.expand("../fixtures", __DIR__)

  # Short, so that an idle connection only survives if both sides send heartbeats.
  # The timeout is many intervals long, for slow machines.
  @heartbeat [send_interval_ms: 200, receive_timeout_ms: 3_000]
  @idle_ms 4_500

  def run(["server", port_file]) do
    {:ok, server} =
      NodeWire.Server.start_link(
        options(:server,
          transport:
            tls(port: 0, options: [certfile: file("server.pem"), keyfile: file("server.key")]),
          lifecycle_observer: self()
        )
      )

    File.write!(port_file <> ".tmp", Integer.to_string(NodeWire.Server.port(server)))
    File.rename!(port_file <> ".tmp", port_file)

    # The first connection is closed by the client, the second by the server.
    session(fn ->
      # 0.1.3 has no calls, and must not notice that this side does.
      if Compat.Handler.new?() do
        {:error, :not_supported} =
          apply(NodeWire.Server, :call, [server, "agent", {:command, %{"id" => 0}}])
      end

      exchange(server, 1, 16)
      Process.sleep(@idle_ms)
      # A few MB in each direction.
      exchange(server, 2, 4_000_000)
      :ok = command(server, %{"close" => true})
    end)

    session(fn ->
      exchange(server, 3, 16)
      :ok = NodeWire.Server.disconnect(server, "agent")
    end)

    # 0.1.3 doesn't announce that it stops.
    if System.get_env("NW_COMPAT_NEW") do
      receive do
        {:nodewire, :ready, _, _} -> :ok
      after
        30_000 -> raise "no client became ready"
      end

      :ok = Supervisor.stop(server)
    end
  end

  def run(["client", port_file]) do
    port = port_file |> File.read!() |> String.to_integer()
    transport = tls(host: "localhost", port: port, options: [cacertfile: file("ca.pem")])
    client = &options(:client, [transport: transport, reconnect: [enabled: false]] ++ &1)

    {:ok, refused} = NodeWire.Client.start_link(client.(token: "wrong"))
    await({:disconnected, :authentication_failed})
    status(refused, :authentication_failed)

    {:ok, accepted} = NodeWire.Client.start_link(client.([]))
    await({:disconnected, :normal})
    status(accepted, :normal)
    :ok = NodeWire.Client.reconnect(accepted)
    await({:disconnected, :normal})
    status(accepted, :normal)

    unless System.get_env("NW_COMPAT_NEW") do
      :ok = NodeWire.Client.reconnect(accepted)
      await({:disconnected, :server_shutdown})
      status(accepted, :server_shutdown)
    end
  end

  defp session(fun) do
    conn =
      receive do
        {:nodewire, :ready, conn, _} -> conn
      after
        30_000 -> raise "no client became ready"
      end

    monitor = Process.monitor(conn.owner)
    fun.()
    id = conn.id

    receive do
      {:nodewire, :disconnected, %{id: ^id}, :normal} -> :ok
      {:nodewire, :disconnected, %{id: ^id}, reason} -> raise "closed: #{inspect(reason)}"
    after
      30_000 -> raise "not disconnected"
    end

    # The session has written CLOSE once it has exited.
    receive do
      {:DOWN, ^monitor, _, _, _} -> :ok
    after
      30_000 -> raise "session did not stop"
    end

    await({:disconnected, :normal})
  end

  defp exchange(server, id, size) do
    job = %{"id" => id, "data" => :crypto.strong_rand_bytes(size)}
    :ok = command(server, job)
    await({:progress, job})
    await({:result, job})
  end

  defp command(server, job) do
    opts = if Compat.Handler.new?(), do: [key: job["id"]], else: []
    NodeWire.Server.send(server, "agent", {:command, job}, opts)
  end

  # Payloads are too big to print.
  defp await(expected) do
    receive do
      ^expected -> :ok
    after
      30_000 -> raise "timed out waiting for #{elem(expected, 0)}"
    end
  end

  # The client records the reason just after the session reports it.
  defp status(client, reason, attempts \\ 100) do
    case NodeWire.Client.status(client) do
      %{state: :disconnected, reason: ^reason} ->
        :ok

      status when attempts == 0 ->
        raise "expected #{reason}, got #{inspect(status.reason)}"

      _ ->
        Process.sleep(20)
        status(client, reason, attempts - 1)
    end
  end

  defp options(role, extra) do
    {token, extra} = Keyword.pop(extra, :token, "secret")
    {incoming, outgoing} = {[:command], [:progress, :result]}

    {incoming, outgoing} =
      if role == :client, do: {incoming, outgoing}, else: {outgoing, incoming}

    [
      protocols: [Compat.Wire],
      handler: Compat.Handler,
      heartbeat: @heartbeat,
      handler_args: %{test: self(), token: token},
      phases: [
        initial: :ready,
        ready: :ready,
        states: %{ready: %{incoming: incoming, outgoing: outgoing, next: []}}
      ]
    ] ++ extra
  end

  defp tls(opts), do: {:tls, opts}
  defp file(name), do: String.to_charlist(Path.join(@fixtures, name))
end

Logger.configure(level: :warning)
# run.sh says which side should be this checkout.
if System.get_env("NW_COMPAT_NEW") && not Compat.Handler.new?(),
  do: raise("the new side has no NodeWire.Transport")

[role | _] = args = System.argv()
Compat.Peer.run(args)
version = Application.spec(:node_wire, :vsn)
IO.puts("#{role} ok (#{if Compat.Handler.new?(), do: "this checkout", else: version})")
