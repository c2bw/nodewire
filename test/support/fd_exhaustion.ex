defmodule NodeWire.TestFdExhaustion do
  @moduledoc false
  # Runs in a peer VM with a low descriptor limit; see NodeWire.ListenerTest.
  alias NodeWire.{Client, Server, TestTLS}

  def run do
    {:ok, _} = Application.ensure_all_started([:elixir, :logger, :ssl, :telemetry])
    Logger.configure(level: :none)
    Process.flag(:trap_exit, true)

    {:ok, server} = Server.start_link(TestTLS.server_opts(self()))
    port = Server.port(server)
    {:ok, _} = Client.start_link(TestTLS.client_opts(self(), port))
    first = ready()
    listener = Server.child(server, Server.Listener)

    # Leave one descriptor for the connecting side, so accepting has none.
    {reason, [spare | held]} = exhaust([])
    :ok = :file.close(spare)
    {:ok, socket} = :gen_tcp.connect({127, 0, 0, 1}, port, [])
    Process.sleep(500)
    Enum.each(held, &:file.close/1)
    :gen_tcp.close(socket)

    same_listener = Server.child(server, Server.Listener) == listener
    kept = match?({:ok, %{id: id}} when id == first.id, Server.connection(server, "node-01"))

    args = %{test: self(), identity: "node-02"}
    {:ok, _} = Client.start_link(TestTLS.client_opts(self(), port, handler_args: args))
    second = ready()

    %{
      limit_reached: reason,
      same_listener: same_listener,
      connection_kept: kept,
      accepts_again: match?(%{identity: "node-02"}, second)
    }
  end

  defp ready do
    receive do
      {:nodewire, :ready, conn, nil} -> conn
    after
      3000 -> nil
    end
  end

  defp exhaust(held) do
    case :file.open(~c"/dev/null", [:read, :raw]) do
      {:ok, file} -> exhaust([file | held])
      {:error, reason} -> {reason, held}
    end
  end
end
