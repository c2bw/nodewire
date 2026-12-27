defmodule NodeWire.Config do
  @moduledoc false
  @derive {Inspect, only: [:role, :protocols, :initial, :ready]}
  defstruct [
    :opts,
    :role,
    :protocols,
    :handler,
    :args,
    :phases,
    :initial,
    :ready,
    :transport,
    :tls,
    :limits,
    :heartbeat,
    :required,
    :handshake_timeout,
    :tls_timeout,
    :readiness_timeout,
    :send_timeout,
    :tcp_user_timeout
  ]

  def build(opts, role) do
    protocols = NodeWire.Negotiation.validate!(Keyword.fetch!(opts, :protocols))
    handler = Keyword.fetch!(opts, :handler)
    Code.ensure_loaded!(handler)

    callbacks =
      [init: 1, handle_message: 3, validate_message: 4] ++
        if(role == :server, do: [authenticate: 3], else: [handshake_data: 2])

    unless Enum.all?(callbacks, fn {f, a} -> function_exported?(handler, f, a) end),
      do: raise(ArgumentError, "missing handler callbacks")

    phases = Keyword.fetch!(opts, :phases)
    states = Keyword.fetch!(phases, :states)
    initial = Keyword.fetch!(phases, :initial)
    ready = Keyword.fetch!(phases, :ready)

    unless is_map(states) and Map.has_key?(states, initial) and Map.has_key?(states, ready),
      do: raise(ArgumentError, "invalid phases")

    Enum.each(states, fn {name, policy} ->
      unless is_atom(name) and Enum.sort(Map.keys(policy)) == [:incoming, :next, :outgoing],
        do: raise(ArgumentError, "invalid phase")

      Enum.each([:incoming, :outgoing, :next], fn key ->
        list = Map.fetch!(policy, key)

        unless is_list(list) and length(Enum.uniq(list)) == length(list),
          do: raise(ArgumentError, "invalid phase list")

        unless Enum.all?(list, fn n ->
                 if key == :next,
                   do: Map.has_key?(states, n),
                   else: Enum.all?(protocols, &Map.has_key?(&1.message_types(), n))
               end),
               do: raise(ArgumentError, "unknown phase or message")
      end)
    end)

    unless reachable?(states, [initial], ready, []),
      do: raise(ArgumentError, "ready phase unreachable")

    {:tls, transport} = Keyword.fetch!(opts, :transport)
    tls = Keyword.get(transport, :options, [])
    tls = if role == :client, do: Keyword.put_new(tls, :verify, :verify_peer), else: tls

    if role == :client and Keyword.fetch!(tls, :verify) not in [:verify_peer, :verify_none],
      do: raise(ArgumentError, "client TLS verify must be :verify_peer or :verify_none")

    overrides = Keyword.get(opts, :limits, [])
    packet_bytes = Keyword.get(overrides, :max_packet_bytes, 16_777_216)

    defaults = [
      max_packet_bytes: packet_bytes,
      max_handshake_packet_bytes: 16_384,
      max_control_packet_bytes: 16_384,
      max_connections: 1024,
      max_handshakes: 128,
      max_pending_messages: 256,
      # Follow a raised packet limit, so messages it allows can also be queued.
      max_pending_bytes: max(16_777_216, packet_bytes)
    ]

    unknown = Keyword.keys(overrides) -- Keyword.keys(defaults)
    if unknown != [], do: raise(ArgumentError, "unknown limits: #{inspect(unknown)}")

    limits = Keyword.merge(defaults, overrides)

    unless Enum.all?(limits, fn {_, n} -> is_integer(n) and n > 0 end),
      do: raise(ArgumentError, "invalid limits")

    hb =
      Keyword.merge(
        if(role == :server,
          do: [send_interval_ms: nil, receive_timeout_ms: 30_000],
          else: [send_interval_ms: 10_000, receive_timeout_ms: nil]
        ),
        Keyword.get(opts, :heartbeat, [])
      )

    handshake = Keyword.get(opts, :handshake, [])
    required = Keyword.get(handshake, :required_capabilities, [])

    unless NodeWire.Protocol.capabilities?(required),
      do: raise(ArgumentError, "invalid capabilities")

    if role == :client, do: check_hello_size!(protocols, required, limits)

    policy = Keyword.get(opts, :reconnect_policy, %{})

    unless is_map(policy) and map_size(policy) <= 32 and
             Enum.all?(policy, fn {k, v} -> is_atom(k) and v in [:transient, :permanent] end),
           do: raise(ArgumentError, "invalid reconnect policy")

    reconnect = Keyword.get(opts, :reconnect, [])

    unless is_boolean(Keyword.get(reconnect, :enabled, true)) and
             is_integer(Keyword.get(reconnect, :interval_ms, 20_000)) and
             Keyword.get(reconnect, :interval_ms, 20_000) > 0,
           do: raise(ArgumentError, "invalid reconnect configuration")

    send_timeout = Keyword.get(opts, :send_timeout_ms, 5000)

    deadlines = [
      Keyword.get(handshake, :timeout_ms, 10_000),
      Keyword.get(opts, :tls_handshake_timeout_ms, 5000),
      Keyword.get(opts, :readiness_timeout_ms, 35_000),
      send_timeout
    ]

    unless Enum.all?(deadlines, &(is_integer(&1) and &1 > 0)) and
             Enum.all?(Keyword.values(hb), &(is_nil(&1) or (is_integer(&1) and &1 > 0))),
           do: raise(ArgumentError, "invalid timer configuration")

    # Linux also counts a peer that stops reading, which send_timeout_ms may allow.
    tcp_user_timeout = Keyword.get(opts, :tcp_user_timeout_ms, max(30_000, send_timeout))

    unless is_nil(tcp_user_timeout) or (is_integer(tcp_user_timeout) and tcp_user_timeout > 0),
      do: raise(ArgumentError, "invalid timer configuration")

    %__MODULE__{
      opts: opts,
      role: role,
      protocols: protocols,
      handler: handler,
      args: Keyword.get(opts, :handler_args),
      phases: states,
      initial: initial,
      ready: ready,
      transport: transport,
      tls: tls,
      limits: limits,
      heartbeat: hb,
      required: required,
      handshake_timeout: Keyword.get(handshake, :timeout_ms, 10_000),
      tls_timeout: Keyword.get(opts, :tls_handshake_timeout_ms, 5000),
      readiness_timeout: Keyword.get(opts, :readiness_timeout_ms, 35_000),
      send_timeout: send_timeout,
      tcp_user_timeout: tcp_user_timeout
    }
  end

  # Credentials are only known when connecting, so this is the smallest HELLO.
  defp check_hello_size!(protocols, required, limits) do
    hello = NodeWire.Negotiation.hello(protocols, required, %{})
    bytes = byte_size(NodeWire.Control.encode(:hello, hello))

    if bytes > limits[:max_handshake_packet_bytes] do
      raise ArgumentError,
            "HELLO needs at least #{bytes} bytes; raise :max_handshake_packet_bytes on both endpoints"
    end
  end

  defp reachable?(_, [], _, _), do: false

  defp reachable?(states, [p | rest], target, seen) do
    p == target or
      if(p in seen,
        do: reachable?(states, rest, target, seen),
        else: reachable?(states, rest ++ states[p].next, target, [p | seen])
      )
  end

  def socket_options(c, stage) do
    max =
      if stage == :handshake,
        do: c.limits[:max_handshake_packet_bytes],
        else: c.limits[:max_packet_bytes]

    c.tls
    |> Keyword.drop([:active, :packet, :mode, :packet_size])
    |> Keyword.merge(
      mode: :binary,
      active: false,
      packet: 4,
      packet_size: max,
      send_timeout: c.send_timeout,
      send_timeout_close: true
    )
  end

  # TCP_USER_TIMEOUT. The option numbers are Linux's, so other systems are skipped.
  # Raw options are not keyword pairs: append them after any Keyword operations.
  def tcp_user_timeout_option(%{tcp_user_timeout: ms}) do
    if ms && :os.type() == {:unix, :linux},
      do: [{:raw, 6, 18, <<ms::native-32>>}],
      else: []
  end
end
