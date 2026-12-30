defmodule NodeWire.Transport.Local do
  @moduledoc false
  @behaviour NodeWire.Transport

  # Connects a client and a server on the same node through a process, without encryption.
  # Like TLS, it delivers everything in order.

  defmodule Pipe do
    @moduledoc false
    use GenServer

    # Carries items between the two sides of a connection. A listener is a pipe with only a
    # server side, whose items are new connections.
    def start(sides, opts \\ []), do: GenServer.start(__MODULE__, sides, opts)
    def put(pipe, side, item), do: GenServer.cast(pipe, {:put, side, item})
    def next(pipe, side), do: GenServer.cast(pipe, {:next, side})
    def close(pipe, side), do: GenServer.cast(pipe, {:close, side})

    def own(pipe, side, pid) do
      GenServer.call(pipe, {:own, side, pid})
    catch
      :exit, _ -> {:error, :closed}
    end

    # Whether that side's owner is still running
    def owned?(pipe, side) do
      case GenServer.call(pipe, {:owner, side}) do
        pid when is_pid(pid) -> Process.alive?(pid)
        _ -> false
      end
    catch
      :exit, _ -> false
    end

    def recv(pipe, side, timeout) do
      GenServer.call(pipe, {:recv, side}, timeout)
    catch
      :exit, {:timeout, _} -> {:error, :timeout}
      :exit, _ -> {:error, :closed}
    end

    def init(sides), do: {:ok, Map.new(sides, fn {side, pid} -> {side, side(pid)} end)}

    # Messages may hold credentials.
    def format_status(status) do
      Map.new(status, fn
        {k, _} when k in [:state, :message, :log] -> {k, :redacted}
        kept -> kept
      end)
    end

    defp side(pid),
      do: %{owner: pid, monitor: Process.monitor(pid), items: :queue.new(), reader: nil}

    def handle_call({_, side}, _, s) when not is_map_key(s, side),
      do: {:reply, {:error, :closed}, s}

    def handle_call({_, side, _}, _, s) when not is_map_key(s, side),
      do: {:reply, {:error, :closed}, s}

    def handle_call({:owner, side}, _, s), do: {:reply, s[side].owner, s}
    def handle_call({:recv, side}, from, s), do: {:noreply, read(s, side, from)}

    def handle_call({:own, side, pid}, _, s) do
      Process.demonitor(s[side].monitor, [:flush])
      {:reply, :ok, update_in(s[side], &%{&1 | owner: pid, monitor: Process.monitor(pid)})}
    end

    def handle_cast({:put, side, item}, s), do: {:noreply, add(s, side, {:ok, item})}
    def handle_cast({:next, side}, s), do: {:noreply, read(s, side, :owner)}
    def handle_cast({:close, side}, s), do: remove(s, side)

    def handle_info({:DOWN, monitor, _, _, _}, s) do
      case Enum.find(s, fn {_, %{monitor: m}} -> m == monitor end) do
        {side, _} -> remove(s, side)
        nil -> {:noreply, s}
      end
    end

    def handle_info(_, s), do: {:noreply, s}

    defp remove(s, side) do
      {removed, rest} = Map.pop(s, side)
      if removed, do: Process.demonitor(removed.monitor, [:flush])

      case Map.keys(rest) do
        [] -> {:stop, :normal, rest}
        [other] -> {:noreply, if(removed, do: add(rest, other, {:error, :closed}), else: rest)}
      end
    end

    defp add(s, side, _) when not is_map_key(s, side), do: s

    defp add(s, side, item),
      do: s |> update_in([side, :items], &:queue.in(item, &1)) |> pass(side)

    defp read(s, side, _) when not is_map_key(s, side), do: s
    defp read(s, side, reader), do: s |> put_in([side, :reader], reader) |> pass(side)

    defp pass(s, side) do
      %{items: items, reader: reader, owner: owner} = s[side]

      with true <- reader != nil, {{:value, item}, items} <- :queue.out(items) do
        if reader == :owner,
          do: send(owner, {NodeWire.Transport.Local, self(), item}),
          else: GenServer.reply(reader, item)

        %{s | side => %{s[side] | items: items, reader: nil}}
      else
        _ -> s
      end
    end
  end

  @impl true
  def multi_lane?, do: false

  @impl true
  def validate!(opts, _) do
    name = opts[:name]

    if name == nil or not is_atom(name),
      do: raise(ArgumentError, "the :local transport needs a :name, as an atom")

    # The server's listener is registered under this.
    Module.concat(__MODULE__, inspect(name))
  end

  @impl true
  def listen(c) do
    case Pipe.start([server: self()], name: c.transport_opts) do
      {:ok, pipe} ->
        {:ok, pipe}

      {:error, {:already_started, pipe}} ->
        if ending?(pipe), do: listen(c), else: {:error, :already_started}
    end
  end

  # If a listener failed, its replacement can come before the pipe has noticed.
  defp ending?(pipe) do
    ref = Process.monitor(pipe)

    if Pipe.owned?(pipe, :server) do
      Process.demonitor(ref, [:flush])
      false
    else
      receive do
        {:DOWN, ^ref, _, _, _} -> true
      end
    end
  end

  @impl true
  def port(_), do: nil

  @impl true
  def close_listener(listener), do: Pipe.close(listener, :server)

  @impl true
  def reload_certs(_, _), do: :ok

  @impl true
  def accept(listener) do
    with {:ok, pipe} <- Pipe.recv(listener, :server, :infinity) do
      case Pipe.own(pipe, :server, self()) do
        :ok -> {:ok, conn(pipe, :server)}
        # The client has gone already.
        _ -> accept(listener)
      end
    end
  end

  @impl true
  def handshake(pending, _), do: {:ok, pending}

  @impl true
  def discard(pending), do: close(pending, nil, 0)

  @impl true
  def connect(c) do
    case Process.whereis(c.transport_opts) do
      nil ->
        {:error, :connect_failed}

      listener ->
        # The listener has the server side until it is accepted.
        {:ok, pipe} = Pipe.start(client: self(), server: listener)
        Pipe.put(listener, :server, pipe)
        {:ok, conn(pipe, :client)}
    end
  end

  defp conn(pipe, side), do: %{pipe: pipe, side: side}

  @impl true
  def controlling_process(conn, pid), do: Pipe.own(conn.pipe, conn.side, pid)

  @impl true
  def peername(_), do: {:error, :local}

  @impl true
  def recv_control(conn, timeout),
    do: conn.pipe |> Pipe.recv(conn.side, timeout) |> Tuple.insert_at(2, conn)

  @impl true
  def send_control(conn, frame) do
    Pipe.put(conn.pipe, if(conn.side == :client, do: :server, else: :client), frame)
    {:ok, conn}
  end

  @impl true
  def activate(conn), do: conn

  @impl true
  def next(conn) do
    Pipe.next(conn.pipe, conn.side)
    conn
  end

  @impl true
  def send_message(conn, _lane, _ref, frame), do: send_control(conn, frame)

  @impl true
  def handle_message({__MODULE__, pipe, item}, %{pipe: pipe} = conn) do
    case item do
      {:ok, frame} -> {[{:frame, frame}], conn}
      {:error, :closed} -> {[{:closed, :transport_closed}], conn}
    end
  end

  def handle_message(_, _), do: :unknown

  @impl true
  def own_message?({__MODULE__, _, _}), do: true
  def own_message?(_), do: false

  @impl true
  def await(_), do: raise("this transport has no pending writes")

  @impl true
  def ordering_point(conn, _), do: conn

  @impl true
  def allow_lanes(conn), do: conn

  # The pipe still delivers what was sent before.
  @impl true
  def close(conn, last_frame, _) do
    if is_binary(last_frame), do: send_control(conn, last_frame)
    Pipe.close(conn.pipe, conn.side)
  end
end
