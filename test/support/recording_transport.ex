defmodule NodeWire.RecordingTransport do
  @behaviour NodeWire.Transport
  alias NodeWire.Transport.TLS

  # TLS, reporting to the test process what the session and listener ask for.
  defdelegate multi_lane?, to: TLS
  defdelegate needs_finish?, to: TLS
  defdelegate validate!(opts, config), to: TLS
  defdelegate controlling_process(conn, pid), to: TLS
  defdelegate peername(conn), to: TLS
  defdelegate recv_control(conn, timeout), to: TLS
  defdelegate activate(conn), to: TLS
  defdelegate next(conn), to: TLS
  defdelegate handle_message(message, conn), to: TLS
  defdelegate own_message?(message), to: TLS
  defdelegate await(conn), to: TLS

  def listen(c) do
    with {:ok, socket} <- TLS.listen(c),
         do: {:ok, %{socket: socket, c: c, used: :counters.new(1, [])}}
  end

  def port(listener), do: TLS.port(listener.socket)
  def close_listener(listener), do: TLS.close_listener(listener.socket)
  def reload_certs(listener, c), do: TLS.reload_certs(listener.socket, c)

  def accept(%{c: c, used: used} = listener) do
    first = c.args[:first_accept]

    if first && :counters.get(used, 1) == 0 do
      :counters.add(used, 1, 1)
      first
    else
      with {:ok, pending} <- TLS.accept(listener.socket), do: {:ok, observed(pending, c)}
    end
  end

  def discard(pending) do
    report(pending, :discard)
    TLS.discard(pending)
  end

  def handshake(pending, c) do
    if c.args[:crash_handshake], do: raise("handshake")
    with {:ok, conn} <- TLS.handshake(pending, c), do: {:ok, observed(conn, c)}
  end

  def connect(c), do: with({:ok, conn} <- TLS.connect(c), do: {:ok, observed(conn, c)})

  def send_control(conn, frame) do
    if conn.args[:send_error],
      do: {:error, conn.args.send_error, conn},
      else: TLS.send_control(conn, frame)
  end

  def send_message(conn, lane, ref, frame) do
    if conn.args[:report_lanes], do: report(conn, {:send_message, lane})
    TLS.send_message(conn, lane, ref, frame)
  end

  def ordering_point(conn, point), do: report(conn, {:ordering_point, point})
  def allow_lanes(conn), do: report(conn, :allow_lanes)

  def close(conn, frame, timeout) do
    report(conn, {:close, decoded(frame), timeout, self()})

    if conn.args[:hold_close] do
      receive do
        :continue -> :ok
      end
    end

    TLS.close(conn, frame, timeout)
  end

  defp decoded(frame) when is_binary(frame), do: NodeWire.Control.decode(frame)
  defp decoded(other), do: other

  defp observed(conn, c), do: Map.merge(conn, %{role: c.role, args: c.args})

  defp report(conn, call) do
    send(conn.args.test, {:transport, conn.role, call})
    conn
  end
end
