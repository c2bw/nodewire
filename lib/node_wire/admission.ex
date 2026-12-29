defmodule NodeWire.Admission do
  @moduledoc false
  use GenServer

  def start_link(owner, limits),
    do: GenServer.start_link(__MODULE__, {owner, limits})

  # Notifications have no lane, so they only count toward the total.
  @spec checkout(pid(), NodeWire.Transport.lane() | :notify, non_neg_integer()) ::
          {:ok, reference(), map()} | {:error, :busy, map()} | {:error, :stale_connection}
  def checkout(pid, lane, bytes) do
    GenServer.call(pid, {:checkout, lane, bytes}, :infinity)
  catch
    :exit, _ -> {:error, :stale_connection}
  end

  def accept(pid, token), do: GenServer.call(pid, {:accept, token}, :infinity)
  def release(pid, token), do: GenServer.cast(pid, {:release, token})

  def init({owner, limits}) do
    owner_monitor = Process.monitor(owner)

    {:ok,
     %{
       owner_monitor: owner_monitor,
       entries: %{},
       monitors: %{},
       bytes: 0,
       # {messages, bytes} of each lane in use.
       lanes: %{},
       max_messages: limits[:max_pending_messages],
       max_bytes: limits[:max_pending_bytes],
       max_lane_messages: limits[:max_lane_pending_messages],
       max_lane_bytes: limits[:max_lane_pending_bytes]
     }}
  end

  # Lanes hold keys.
  defdelegate format_status(status), to: NodeWire.Session

  def handle_call({:checkout, lane, bytes}, {caller, _}, s) do
    if map_size(s.entries) >= s.max_messages or s.bytes + bytes > s.max_bytes or
         lane_full?(s, lane, bytes) do
      {:reply, {:error, :busy, measurements(s)}, s}
    else
      token = make_ref()
      monitor = Process.monitor(caller)
      entry = %{lane: lane, bytes: bytes, monitor: monitor}

      next =
        %{
          s
          | entries: Map.put(s.entries, token, entry),
            monitors: Map.put(s.monitors, monitor, token),
            bytes: s.bytes + bytes,
            lanes: count(s.lanes, lane, 1, bytes)
        }

      {:reply, {:ok, token, measurements(next)}, next}
    end
  end

  def handle_call({:accept, token}, _, s) do
    case s.entries[token] do
      %{monitor: monitor} = entry when is_reference(monitor) ->
        Process.demonitor(monitor, [:flush])
        entry = %{entry | monitor: nil}

        {:reply, :ok,
         %{
           s
           | entries: Map.put(s.entries, token, entry),
             monitors: Map.delete(s.monitors, monitor)
         }}

      _ ->
        {:reply, {:error, :stale_connection}, s}
    end
  end

  def handle_cast({:release, token}, s), do: {:noreply, remove(s, token)}

  def handle_info({:DOWN, monitor, :process, _caller, _reason}, s) do
    case Map.fetch(s.monitors, monitor) do
      {:ok, token} ->
        {:noreply, remove(s, token)}

      :error ->
        if monitor == s.owner_monitor, do: {:stop, :normal, s}, else: {:noreply, s}
    end
  end

  defp lane_full?(_, :notify, _), do: false

  defp lane_full?(s, lane, bytes) do
    {messages, used} = Map.get(s.lanes, lane, {0, 0})
    messages >= s.max_lane_messages or used + bytes > s.max_lane_bytes
  end

  defp count(lanes, :notify, _, _), do: lanes

  defp count(lanes, lane, messages, bytes) do
    {old_messages, old_bytes} = Map.get(lanes, lane, {0, 0})

    case old_messages + messages do
      0 -> Map.delete(lanes, lane)
      messages -> Map.put(lanes, lane, {messages, old_bytes + bytes})
    end
  end

  defp measurements(s), do: %{pending_messages: map_size(s.entries), pending_bytes: s.bytes}

  defp remove(s, token) do
    case Map.pop(s.entries, token) do
      {nil, _} ->
        s

      {%{lane: lane, bytes: bytes, monitor: monitor}, entries} ->
        if monitor, do: Process.demonitor(monitor, [:flush])

        %{
          s
          | entries: entries,
            monitors: Map.delete(s.monitors, monitor),
            bytes: s.bytes - bytes,
            lanes: count(s.lanes, lane, -1, -bytes)
        }
    end
  end
end
