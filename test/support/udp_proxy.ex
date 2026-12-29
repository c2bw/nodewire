defmodule NodeWire.TestUdpProxy do
  @moduledoc false
  # Forwards UDP between any number of clients and one server, like a link with a limited
  # speed and a short queue in each direction.

  # Options: :bytes_per_second, :delay_ms, and :queue_bytes, beyond which packets waiting to
  # be sent are dropped.
  def start(server_port, opts \\ []) do
    owner = self()

    pid =
      spawn_link(fn ->
        {:ok, socket} = open()
        {:ok, port} = :inet.port(socket)
        send(owner, {self(), port})

        loop(%{
          server_port: server_port,
          # Microseconds per byte
          cost: cost(Keyword.get(opts, :bytes_per_second, :infinity)),
          queue_bytes: Keyword.get(opts, :queue_bytes, 262_144),
          delay: Keyword.get(opts, :delay_ms, 0) * 1000,
          socket: socket,
          # Each client has its own socket towards the server.
          clients: %{},
          addresses: %{},
          links: %{up: link(), down: link()},
          blocked: false
        })
      end)

    receive do
      {^pid, port} -> {pid, port}
    end
  end

  # Drops everything from now on, including what is still queued.
  def block(pid) do
    send(pid, {:block, self()})

    receive do
      {^pid, :blocked} -> :ok
    end
  end

  defp open, do: :gen_udp.open(0, [:binary, active: true, ip: {127, 0, 0, 1}, recbuf: 4_194_304])

  defp cost(:infinity), do: 0
  defp cost(bytes_per_second), do: 1_000_000 / bytes_per_second

  # When the link is free again, and [{arrival time, socket, address, data}]
  defp link, do: %{free_at: now(), queue: :queue.new()}

  defp loop(s) do
    receive do
      {:block, from} ->
        send(from, {self(), :blocked})
        loop(%{s | blocked: true})

      {:udp, _, _, _, _} when s.blocked ->
        loop(s)

      {:udp, socket, ip, port, data} when socket == s.socket ->
        {out, s} = client(s, {ip, port})
        s |> forward(:up, {out, {{127, 0, 0, 1}, s.server_port}, data}) |> deliver() |> loop()

      {:udp, socket, _, _, data} ->
        s |> forward(:down, {s.socket, s.addresses[socket], data}) |> deliver() |> loop()

      _ ->
        loop(s)
    after
      wait(s) -> s |> deliver() |> loop()
    end
  end

  defp client(s, address) do
    case s.clients do
      %{^address => socket} ->
        {socket, s}

      _ ->
        {:ok, socket} = open()

        {socket,
         %{
           s
           | clients: Map.put(s.clients, address, socket),
             addresses: Map.put(s.addresses, socket, address)
         }}
    end
  end

  defp forward(s, direction, {socket, address, data}) do
    link = s.links[direction]
    start = max(link.free_at, now())

    if (start - now()) * 1.0 > s.queue_bytes * s.cost and s.cost > 0 do
      s
    else
      free_at = start + byte_size(data) * s.cost
      packet = {free_at + s.delay, socket, address, data}
      put_in(s.links[direction], %{free_at: free_at, queue: :queue.in(packet, link.queue)})
    end
  end

  defp deliver(%{blocked: true} = s), do: s
  defp deliver(s), do: s |> deliver(:up) |> deliver(:down)

  defp deliver(s, direction) do
    with {:value, {at, socket, address, data}} <- :queue.peek(s.links[direction].queue),
         true <- at <= now() do
      :gen_udp.send(socket, address, data)
      s |> update_in([:links, direction, :queue], &:queue.drop/1) |> deliver(direction)
    else
      _ -> s
    end
  end

  defp wait(%{blocked: true}), do: :infinity

  defp wait(s) do
    times =
      for {_, %{queue: queue}} <- s.links,
          {:value, packet} <- [:queue.peek(queue)],
          do: elem(packet, 0)

    if times == [], do: :infinity, else: max(ceil((Enum.min(times) - now()) / 1000), 0)
  end

  defp now, do: System.monotonic_time(:microsecond)
end
