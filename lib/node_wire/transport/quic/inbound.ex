defmodule NodeWire.Transport.QUIC.Inbound do
  @moduledoc false
  # Decides which stream to read next, and in what order the messages on them are delivered.
  alias NodeWire.Transport.QUIC.Record

  @type id :: term()
  @type command :: {:read, id()} | {:done, pos_integer()}
  @opaque t :: %__MODULE__{}

  # Messages must not reach logs.
  @derive {Inspect, only: [:max_lanes, :allowed, :frames, :permitted, :highest]}
  defstruct [
    :max_lanes,
    :max_packet_bytes,
    # Receive budget of the numbered lanes, less what they have reserved
    :budget,
    streams: %{},
    # Stream ids, the most recently served last
    turns: [],
    # Lanes waiting for budget, oldest first
    waiting: [],
    allowed: false,
    # Default messages delivered
    frames: 0,
    # Lanes up to this number may be read even when not allowed.
    permitted: 0,
    # The highest lane seen, and the lanes below it that haven't arrived
    highest: 0,
    absent: MapSet.new()
  ]

  @spec new(pos_integer(), pos_integer(), pos_integer()) :: t()
  def new(max_lanes, max_receive_bytes, max_packet_bytes),
    do: %__MODULE__{
      max_lanes: max_lanes,
      max_packet_bytes: max_packet_bytes,
      budget: max_receive_bytes
    }

  @spec opened(t(), id()) :: {[command()], t()}
  def opened(s, id) do
    stream = %{
      # nil until the :lane record arrives
      number: nil,
      barrier: 0,
      # Complete records not yet delivered: {:frame, frame} | {:sync, number}
      records: :queue.new(),
      # Header of the incomplete record, and the bytes after it
      partial: nil,
      buffer: "",
      reserved: 0,
      reading: false,
      finished: false
    }

    advance(%{s | streams: Map.put(s.streams, id, stream), turns: s.turns ++ [id]})
  end

  @spec data(t(), id(), binary()) :: {:ok, [command()], t()} | {:error, :invalid_frame}
  def data(s, id, data) do
    with {:ok, s, stream} <- parse(s, %{Map.fetch!(s.streams, id) | reading: false}, data) do
      {commands, s} = s |> put_stream(id, stream) |> advance()
      {:ok, commands, s}
    end
  end

  @spec finished(t(), id()) :: {:ok, [command()], t()} | {:error, :invalid_frame}
  def finished(s, id) do
    case Map.fetch!(s.streams, id) do
      %{number: number, partial: nil, buffer: ""} = stream when number != nil ->
        stream = %{stream | reading: false, finished: true}
        {commands, s} = s |> put_stream(id, stream) |> advance()
        {:ok, commands, s}

      _ ->
        {:error, :invalid_frame}
    end
  end

  @spec allow(t()) :: {[command()], t()}
  def allow(s), do: advance(%{s | allowed: true})

  @spec pop(t()) :: {:frame, binary(), [command()], t()} | {:empty, t()}
  def pop(s) do
    case Enum.find(s.turns, &ready?(s, s.streams[&1])) do
      nil ->
        {:empty, s}

      id ->
        stream = s.streams[id]
        {{:value, {:frame, frame}}, records} = :queue.out(stream.records)
        frames = if stream.number == 0, do: s.frames + 1, else: s.frames
        turns = List.delete(s.turns, id) ++ [id]

        {commands, s} =
          %{s | frames: frames, turns: turns, budget: s.budget + stream.reserved}
          |> put_stream(id, %{stream | records: records, reserved: 0})
          |> advance()

        {:frame, frame, commands, s}
    end
  end

  # Message bytes held, complete or not
  @spec buffered_bytes(t()) :: non_neg_integer()
  def buffered_bytes(s) do
    Enum.sum_by(Map.values(s.streams), fn stream ->
      partial = if match?({:frame, _}, stream.partial), do: byte_size(stream.buffer), else: 0

      :queue.fold(
        fn
          {:frame, frame}, sum -> sum + byte_size(frame)
          {:sync, _}, sum -> sum
        end,
        partial,
        stream.records
      )
    end)
  end

  # Parses everything at once, as pop/1 can't report invalid input.
  defp parse(s, %{partial: nil} = stream, data) do
    data = join(stream.buffer, data)

    case Record.header(data) do
      {:ok, type, length, rest} ->
        if expected?(s, stream, type, length),
          do: parse(s, %{stream | partial: {type, length}, buffer: ""}, rest),
          else: {:error, :invalid_frame}

      :more ->
        {:ok, s, %{stream | buffer: data}}

      error ->
        error
    end
  end

  defp parse(s, %{partial: {type, length}} = stream, data) do
    missing = length - byte_size(stream.buffer)

    case data do
      <<data::binary-size(^missing), rest::binary>> ->
        with {:ok, value} <- Record.body(type, join(stream.buffer, data)),
             {:ok, s, stream} <- accept(s, %{stream | partial: nil, buffer: ""}, type, value),
             do: parse(s, stream, rest)

      _ ->
        {:ok, s, %{stream | buffer: join(stream.buffer, data)}}
    end
  end

  # Appending to "" would copy the chunk for every record in it.
  defp join("", data), do: data
  defp join(buffer, data), do: buffer <> data

  defp expected?(_, %{number: nil}, type, _), do: type == :lane
  defp expected?(s, _, :frame, length), do: length <= s.max_packet_bytes
  defp expected?(_, %{number: 0}, :sync, _), do: true
  defp expected?(_, _, _, _), do: false

  defp accept(s, stream, :lane, {number, barrier}) do
    with {:ok, s} <- register(s, number, barrier),
         do: {:ok, s, %{stream | number: number, barrier: barrier}}
  end

  defp accept(s, stream, type, value),
    do: {:ok, s, %{stream | records: :queue.in({type, value}, stream.records)}}

  defp register(s, 0, 0),
    do: if(find(s, &(&1.number == 0)), do: {:error, :invalid_frame}, else: {:ok, s})

  defp register(_, 0, _), do: {:error, :invalid_frame}

  # The sender opens lanes in order, so a gap below a new lane means others are on their way.
  # Counting those too keeps `absent` small.
  defp register(s, number, _) when number > s.highest do
    open = Enum.count(s.streams, fn {_, stream} -> stream.number not in [nil, 0] end)

    if open + MapSet.size(s.absent) + number - s.highest <= s.max_lanes do
      absent = MapSet.union(s.absent, MapSet.new((s.highest + 1)..(number - 1)//1))
      {:ok, %{s | highest: number, absent: absent}}
    else
      {:error, :invalid_frame}
    end
  end

  defp register(s, number, _) do
    if number in s.absent,
      do: {:ok, %{s | absent: MapSet.delete(s.absent, number)}},
      else: {:error, :invalid_frame}
  end

  defp advance(s) do
    {done, s} = end_lanes(s)
    {reads, s} = s |> sync() |> read()
    {done ++ reads, s}
  end

  defp end_lanes(s) do
    ended =
      for id <- s.turns,
          %{number: number, finished: true} = stream when number > 0 <- [s.streams[id]],
          :queue.is_empty(stream.records),
          do: {id, number}

    {ids, numbers} = Enum.unzip(ended)
    s = %{s | streams: Map.drop(s.streams, ids), turns: s.turns -- ids}
    {Enum.map(numbers, &{:done, &1}), s}
  end

  # Handles the SYNCs that the default lane has reached.
  defp sync(s) do
    with {id, stream} <- find(s, &(&1.number == 0)),
         {:value, {:sync, number}} <- :queue.peek(stream.records) do
      s = %{s | permitted: max(s.permitted, number)}

      if ended?(s, number),
        do: s |> put_stream(id, %{stream | records: :queue.drop(stream.records)}) |> sync(),
        else: s
    else
      _ -> s
    end
  end

  defp ended?(s, number) do
    s.highest >= number and Enum.all?(s.absent, &(&1 > number)) and
      not Enum.any?(s.streams, fn {_, stream} -> stream.number in 1..number//1 end)
  end

  defp read(s) do
    ids = Enum.filter(s.turns, &wants_data?(s, s.streams[&1]))
    # Only a stream that can go on may reserve. Others could hold the budget it needs.
    asking = for id <- ids, needs_budget?(s.streams[id]), id not in s.waiting, do: id
    s = reserve(%{s | waiting: s.waiting ++ asking})
    ids = ids -- s.waiting

    s = Enum.reduce(ids, s, &put_stream(&2, &1, %{&2.streams[&1] | reading: true}))
    {Enum.map(ids, &{:read, &1}), s}
  end

  defp wants_data?(s, stream) do
    not stream.reading and not stream.finished and :queue.is_empty(stream.records) and
      readable?(s, stream)
  end

  # The default lane may always hold one incomplete message, whatever the others hold.
  defp needs_budget?(%{number: number, partial: {:frame, _}, reserved: 0}), do: number != 0
  defp needs_budget?(_), do: false

  # Strictly in order, so small messages can't keep a large one waiting forever.
  defp reserve(%{waiting: [id | waiting]} = s) do
    %{partial: {:frame, length}} = stream = s.streams[id]

    if length <= s.budget,
      do:
        %{s | waiting: waiting, budget: s.budget - length}
        |> put_stream(id, %{stream | reserved: length})
        |> reserve(),
      else: s
  end

  defp reserve(s), do: s

  defp ready?(s, stream),
    do: match?({:value, {:frame, _}}, :queue.peek(stream.records)) and readable?(s, stream)

  # The :lane record says whether the rest must wait.
  defp readable?(_, %{number: number}) when number in [nil, 0], do: true

  defp readable?(s, %{number: number, barrier: barrier}),
    do: (s.allowed or number <= s.permitted) and s.frames >= barrier

  defp find(s, fun), do: Enum.find(s.streams, fn {_, stream} -> fun.(stream) end)
  defp put_stream(s, id, stream), do: %{s | streams: Map.put(s.streams, id, stream)}
end
