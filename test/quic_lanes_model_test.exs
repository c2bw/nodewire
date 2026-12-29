defmodule NodeWire.QuicLanesModelTest do
  use ExUnit.Case, async: true
  alias NodeWire.Transport.QUIC.{Inbound, Outbound}

  # An Outbound and an Inbound joined by a network that delays everything at random.
  @operations 100
  @max_chunk 150
  @max_padding 200
  # The budget, and the largest message, so lanes compete for it.
  @max_message 300
  # A write completes once no more than this is unread.
  @stream_window 64

  for max_lanes <- [1, 2, 16] do
    test "random sends arrive once and in order with #{max_lanes} lanes" do
      for seed <- 1..300 do
        try do
          run(seed, unquote(max_lanes))
        rescue
          error ->
            message = "seed #{seed}: " <> Exception.message(error)
            reraise ExUnit.AssertionError, [message: message], __STACKTRACE__
        end
      end
    end
  end

  defp run(seed, max_lanes) do
    :rand.seed(:exsss, {seed, max_lanes, 0})

    w = %{
      max_lanes: max_lanes,
      out: Outbound.new(max_lanes),
      in: Inbound.new(max_lanes, @max_message, @max_message),
      # target => bytes in flight. Kept until its DONE reaches the sender.
      net: %{default: %{bytes: "", fin: false, opened: false, ended: false}},
      reading: MapSet.new(),
      writing: MapSet.new(),
      timers: [],
      dones: [],
      # Every third receiver is never allowed.
      allow_at: if(rem(seed, 3) > 0, do: :rand.uniform(@operations)),
      dry: true,
      ready: false,
      # Counts ordering points.
      epoch: 0,
      sent: [],
      received: []
    }

    w =
      Enum.reduce(1..@operations, w, fn n, w ->
        w = if n == w.allow_at, do: received(w, Inbound.allow(w.in)), else: w
        w |> operation() |> steps(:rand.uniform(12) - 1)
      end)

    w = sent(w, Outbound.close(w.out, "close"))
    w = steps(w, :infinity)

    assert List.first(w.received) == "close", "CLOSE didn't arrive last"
    frames = w.received |> tl() |> Enum.reverse()
    received = Enum.map(frames, &decode/1)

    # Whole frames, as damage to the padding wouldn't show once decoded.
    assert Enum.sort_by(frames, &decode/1) == Enum.reverse(w.sent)
    epochs = for {_, epoch, _} <- received, do: epoch
    assert epochs == Enum.sort(epochs)

    for {lane, messages} <- Enum.group_by(received, &elem(&1, 2)), lane != :none do
      assert messages == Enum.sort(messages), "#{inspect(lane)} arrived out of order"
    end

    assert Inbound.buffered_bytes(w.in) == 0
  end

  defp operation(w) do
    case :rand.uniform(20) do
      n when n <= 2 -> point(w, if(w.ready, do: :leave, else: :enter))
      n when n <= 6 or not w.ready -> submit(w, :default)
      n when n <= 10 -> submit(w, :none)
      _ -> submit(w, {:files, {:key, :rand.uniform(8)}})
    end
  end

  defp point(w, point) do
    w = %{w | epoch: w.epoch + 1, ready: point == :enter}
    sent(w, Outbound.ordering_point(w.out, point))
  end

  defp submit(w, lane) do
    message = {length(w.sent), w.epoch, lane}
    data = :erlang.term_to_binary(message)
    padding = :rand.bytes(:rand.uniform(@max_padding + 1) - 1)
    frame = <<byte_size(data)::16, data::binary, padding::binary>>
    assert byte_size(frame) <= @max_message
    sent(%{w | sent: [frame | w.sent]}, Outbound.send(w.out, lane, make_ref(), frame))
  end

  defp decode(<<size::16, data::binary-size(size), _::binary>>), do: :erlang.binary_to_term(data)

  defp steps(w, 0), do: w

  defp steps(w, left) do
    case choices(w) do
      [] ->
        w

      choices ->
        w |> step(Enum.random(choices)) |> steps(if(is_integer(left), do: left - 1, else: left))
    end
  end

  defp choices(w) do
    streams =
      Enum.flat_map(w.net, fn {target, stream} ->
        cond do
          not stream.opened and (stream.bytes != "" or stream.fin) -> [{:opened, target}]
          # The end of a stream may be reported without a read.
          stream.bytes == "" and stream.fin -> [{:finished, target}]
          stream.bytes != "" and target in w.reading -> [{:data, target}]
          true -> []
        end
      end)

    streams ++
      if(w.dry, do: [], else: [:pop]) ++
      for(target <- w.writing, fits?(w.net[target]), do: {:written, target}) ++
      Enum.map(w.timers, &{:idle, &1}) ++
      Enum.map(w.dones, &{:done, &1})
  end

  defp fits?(stream), do: byte_size(stream.bytes) <= @stream_window

  defp step(w, {:opened, target}) do
    w = put_in(w.net[target].opened, true)
    received(w, Inbound.opened(w.in, target))
  end

  defp step(w, {:data, target}) do
    bytes = w.net[target].bytes
    size = min(:rand.uniform(@max_chunk), byte_size(bytes))
    <<chunk::binary-size(^size), rest::binary>> = bytes
    w = put_in(w.net[target].bytes, rest)
    w = %{w | reading: MapSet.delete(w.reading, target)}
    received(w, Inbound.data(w.in, target, chunk))
  end

  defp step(w, {:finished, target}) do
    w = put_in(w.net[target].fin, false)
    w = %{w | reading: MapSet.delete(w.reading, target)}
    received(w, Inbound.finished(w.in, target))
  end

  defp step(w, :pop) do
    case Inbound.pop(w.in) do
      {:frame, frame, commands, inbound} ->
        received(%{w | received: [frame | w.received]}, {commands, inbound})

      {:empty, inbound} ->
        %{w | in: inbound, dry: true}
    end
  end

  defp step(w, {:written, target}) do
    w = %{w | writing: MapSet.delete(w.writing, target)}
    sent(w, Outbound.written(w.out, target))
  end

  defp step(w, {:idle, {number, token} = timer}) do
    w = %{w | timers: List.delete(w.timers, timer)}
    sent(w, Outbound.idle(w.out, number, token))
  end

  defp step(w, {:done, number}) do
    w = %{w | dones: List.delete(w.dones, number), net: Map.delete(w.net, number)}
    {:ok, commands, out} = Outbound.done(w.out, number)
    sent(w, {commands, out})
  end

  defp sent(w, {commands, out}), do: Enum.reduce(commands, %{w | out: out}, &sender/2)

  defp sender({:open, number}, w) do
    refute Map.has_key?(w.net, number)
    w = put_in(w.net[number], %{bytes: "", fin: false, opened: false, ended: false})
    assert map_size(w.net) - 1 <= w.max_lanes
    w
  end

  defp sender({:write, target, _ref, data}, w) do
    refute target in w.writing
    refute w.net[target].ended
    w = update_in(w.net[target].bytes, &(&1 <> IO.iodata_to_binary(data)))
    %{w | writing: MapSet.put(w.writing, target)}
  end

  defp sender({:finish, target}, w) do
    refute target in w.writing
    refute w.net[target].ended
    update_in(w.net[target], &%{&1 | fin: true, ended: true})
  end

  defp sender({:idle_timer, number, token}, w), do: %{w | timers: [{number, token} | w.timers]}

  defp received(w, {:ok, commands, inbound}), do: received(w, {commands, inbound})

  defp received(w, {commands, inbound}) when is_list(commands) do
    assert Inbound.buffered_bytes(inbound) <= 2 * @max_message + @max_chunk * map_size(w.net)
    Enum.reduce(commands, %{w | in: inbound, dry: false}, &receiver/2)
  end

  defp receiver({:read, target}, w) do
    refute target in w.reading
    %{w | reading: MapSet.put(w.reading, target)}
  end

  defp receiver({:done, number}, w) do
    refute number in w.dones
    %{w | dones: [number | w.dones]}
  end
end
