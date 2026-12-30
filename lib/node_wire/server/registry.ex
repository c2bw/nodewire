defmodule NodeWire.Server.Registry do
  @moduledoc false
  use GenServer
  def start_link(table), do: GenServer.start_link(__MODULE__, table)
  def init(table), do: {:ok, %{entries: %{}, monitors: %{}, table: table}}

  def handle_call({:claim, conn}, _, s) do
    if Map.has_key?(s.entries, conn.identity) do
      {:reply, {:error, :duplicate_identity}, s}
    else
      NodeWire.Events.emit(:identity_claimed, conn)
      ref = Process.monitor(conn.owner)

      {:reply, :ok,
       %{
         s
         | entries: Map.put(s.entries, conn.identity, conn),
           monitors: Map.put(s.monitors, ref, conn.identity)
       }}
    end
  end

  def handle_call({:publish, conn, event}, _, s) do
    case s.entries[conn.identity] do
      %{id: id, owner: owner} when id == conn.id and owner == conn.owner ->
        observe(s, event, conn, nil)
        {:reply, :ok, %{s | entries: Map.put(s.entries, conn.identity, conn)}}

      _ ->
        {:reply, {:error, :stale_connection}, s}
    end
  end

  def handle_call({:release, conn, reason}, _, s) do
    case s.entries[conn.identity] do
      %{id: id, owner: owner} when id == conn.id and owner == conn.owner ->
        monitor =
          Enum.find_value(s.monitors, fn {ref, identity} ->
            if identity == conn.identity, do: ref
          end)

        Process.demonitor(monitor, [:flush])
        observe(s, :disconnected, conn, reason)

        {:reply, :ok,
         %{
           s
           | entries: Map.delete(s.entries, conn.identity),
             monitors: Map.delete(s.monitors, monitor)
         }}

      _ ->
        {:reply, {:error, :stale_connection}, s}
    end
  end

  def handle_call(:connections, _, s), do: {:reply, Map.values(s.entries), s}
  def handle_call({:connection, identity}, _, s), do: {:reply, Map.fetch(s.entries, identity), s}

  def handle_info({:DOWN, ref, :process, _, _}, s) do
    case Map.pop(s.monitors, ref) do
      {nil, _} ->
        {:noreply, s}

      {identity, monitors} ->
        {conn, entries} = Map.pop(s.entries, identity)
        NodeWire.Events.emit(:registry_owner_removed, conn)
        observe(s, :disconnected, conn, :transport_closed)
        {:noreply, %{s | entries: entries, monitors: monitors}}
    end
  end

  defp observe(s, event, conn, reason) do
    [presence: presence] = :ets.lookup(s.table, :presence)
    NodeWire.Server.Presence.event(presence, event, conn, reason)
  end
end
