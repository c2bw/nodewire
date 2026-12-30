defmodule NodeWire.Server.Presence do
  @moduledoc false
  use GenServer

  # Tells subscribers about connections. It outlives the registry, so that they also learn of
  # the connections that end when the registry fails.

  def start_link(arg), do: GenServer.start_link(__MODULE__, arg)

  # From the registry, which waits so that events are sent before its own answer.
  def event(pid, event, conn, reason), do: GenServer.call(pid, {:event, event, conn, reason})

  def init({table, observer}) do
    # So that terminate/2 runs when the server stops.
    Process.flag(:trap_exit, true)
    # The registry can't ask the supervisor while that is starting or stopping.
    :ets.insert(table, {:presence, self()})
    {:ok, %{observer: observer, subscribers: %{}, conns: %{}, registry: nil}}
  end

  def handle_call({:event, event, conn, reason}, {registry, _}, s) do
    s = watch(s, registry)

    conns =
      if event == :disconnected,
        do: Map.delete(s.conns, conn.id),
        else: Map.put(s.conns, conn.id, conn)

    tell(s, event, conn, reason)
    {:reply, :ok, %{s | conns: conns}}
  end

  def handle_call(:subscribe, {pid, _}, s) do
    subscribers = Map.put_new_lazy(s.subscribers, pid, fn -> Process.monitor(pid) end)
    {:reply, {:ok, Map.values(s.conns)}, %{s | subscribers: subscribers}}
  end

  def handle_call(:unsubscribe, {pid, _}, s) do
    {monitor, subscribers} = Map.pop(s.subscribers, pid)
    if monitor, do: Process.demonitor(monitor, [:flush])
    {:reply, :ok, %{s | subscribers: subscribers}}
  end

  # Its connections end with it.
  def handle_info({:DOWN, monitor, _, _, _}, %{registry: {_, monitor}} = s) do
    all_disconnected(s)
    {:noreply, %{s | conns: %{}, registry: nil}}
  end

  def handle_info({:DOWN, _, _, pid, _}, s),
    do: {:noreply, %{s | subscribers: Map.delete(s.subscribers, pid)}}

  def handle_info(_, s), do: {:noreply, s}

  # The last to stop. The registry may have gone without reporting every connection.
  def terminate(_, s), do: all_disconnected(s)

  defp all_disconnected(s),
    do: for({_, conn} <- s.conns, do: tell(s, :disconnected, conn, :transport_closed))

  defp watch(%{registry: {pid, _}} = s, pid), do: s
  defp watch(s, pid), do: %{s | registry: {pid, Process.monitor(pid)}}

  defp tell(s, event, conn, reason) when event in [:connected, :ready, :disconnected, :updated] do
    message = {:nodewire, event, conn, reason}
    for {pid, _} <- s.subscribers, do: send(pid, message)

    # It predates :updated. As a name, it may not be registered at the moment.
    if s.observer && event != :updated && not is_map_key(s.subscribers, s.observer) do
      try do
        send(s.observer, message)
      rescue
        ArgumentError -> :ok
      end
    end
  end

  defp tell(_, _, _, _), do: :ok
end
