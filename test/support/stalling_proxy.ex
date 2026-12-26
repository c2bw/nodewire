defmodule NodeWire.TestStallingProxy do
  @moduledoc false
  # Forwards one TCP connection; stall/2 stops reading both sides for a while.

  def start(port) do
    owner = self()

    pid =
      spawn_link(fn ->
        opts = [:binary, active: false, recbuf: 65_536]
        {:ok, listener} = :gen_tcp.listen(0, opts)
        {:ok, listen_port} = :inet.port(listener)
        send(owner, {self(), listen_port})
        {:ok, client} = :gen_tcp.accept(listener)
        {:ok, server} = :gen_tcp.connect({127, 0, 0, 1}, port, opts)
        :ok = :inet.setopts(client, active: :once)
        :ok = :inet.setopts(server, active: :once)
        forward(client, server)
      end)

    receive do
      {^pid, listen_port} -> {pid, listen_port}
    end
  end

  def stall(pid, ms), do: send(pid, {:stall, ms})

  defp forward(client, server) do
    receive do
      {:stall, ms} ->
        Process.sleep(ms)
        forward(client, server)

      {:tcp, from, data} ->
        :gen_tcp.send(if(from == client, do: server, else: client), data)
        :inet.setopts(from, active: :once)
        forward(client, server)

      {:tcp_closed, _} ->
        :gen_tcp.close(client)
        :gen_tcp.close(server)
    end
  end
end
