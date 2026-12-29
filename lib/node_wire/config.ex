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
    :transport_module,
    :transport_opts,
    :limits,
    :heartbeat,
    :required,
    :handshake_timeout,
    :tls_timeout,
    :readiness_timeout,
    :send_timeout,
    :tcp_user_timeout,
    :reconnect
  ]

  @type t :: %__MODULE__{}

  @options [
    :name,
    :protocols,
    :handler,
    :handler_args,
    :phases,
    :transport,
    :handshake,
    :tls_handshake_timeout_ms,
    :readiness_timeout_ms,
    :send_timeout_ms,
    :heartbeat,
    :limits
  ]
  @client_options [:reconnect, :reconnect_policy, :tcp_user_timeout_ms]
  @server_options [:lifecycle_observer]
  @limits [
    :max_packet_bytes,
    :max_handshake_packet_bytes,
    :max_control_packet_bytes,
    :max_connections,
    :max_handshakes,
    :max_pending_messages,
    :max_pending_bytes,
    :max_lane_pending_messages,
    :max_lane_pending_bytes,
    :max_lanes,
    :max_receive_bytes,
    :max_calls
  ]

  # One for each transport, because some defaults depend on it.
  def build_all(opts, role) do
    transports = opts |> Keyword.fetch!(:transport) |> List.wrap()
    if transports == [], do: raise(ArgumentError, "a #{role} needs at least one transport")

    configs =
      for transport <- transports do
        # With both, this is meant for TLS. QUIC alone refuses it.
        opts =
          if length(transports) > 1 and match?({:quic, _}, transport),
            do: Keyword.delete(opts, :tcp_user_timeout_ms),
            else: opts

        opts |> Keyword.put(:transport, transport) |> build(role)
      end

    modules = Enum.map(configs, & &1.transport_module)

    if Enum.uniq(modules) != modules,
      do: raise(ArgumentError, "a #{role} can use each transport only once")

    configs
  end

  def build(opts, role) do
    check_options!(opts, role)
    protocols = NodeWire.Negotiation.validate!(Keyword.fetch!(opts, :protocols))
    handler = Keyword.fetch!(opts, :handler)
    Code.ensure_loaded!(handler)

    callbacks =
      [init: 1, handle_message: 3, validate_message: 4] ++
        if(role == :server, do: [authenticate: 3], else: [handshake_data: 2])

    unless Enum.all?(callbacks, fn {f, a} -> function_exported?(handler, f, a) end),
      do: raise(ArgumentError, "missing handler callbacks")

    phases = Keyword.get_lazy(opts, :phases, fn -> default_phases!(protocols, role) end)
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
                   else: known_message?(protocols, n, Keyword.has_key?(opts, :phases))
               end),
               do: raise(ArgumentError, "unknown phase or message")
      end)

      check_directions!(protocols, role, policy)
    end)

    unless reachable?(states, [initial], ready, []),
      do: raise(ArgumentError, "ready phase unreachable")

    {transport_module, transport} = NodeWire.Transport.resolve!(Keyword.fetch!(opts, :transport))

    known =
      if transport_module == NodeWire.Transport.Local, do: [:name], else: [:host, :port, :options]

    check_keys!(transport, known, "transport options")

    limits = limits!(Keyword.get(opts, :limits, []), transport_module.multi_lane?())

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

    reconnect =
      Keyword.merge(
        [enabled: true, initial_interval_ms: 1000, interval_ms: 20_000],
        Keyword.get(opts, :reconnect, [])
      )

    unless is_boolean(reconnect[:enabled]) and
             Enum.all?(
               [reconnect[:initial_interval_ms], reconnect[:interval_ms]],
               &(is_integer(&1) and &1 > 0)
             ),
           do: raise(ArgumentError, "invalid reconnect configuration")

    # Lanes share the link, and the peer allows more data on each only in steps.
    default_send_timeout = if transport_module.multi_lane?(), do: 15_000, else: 5000
    send_timeout = Keyword.get(opts, :send_timeout_ms, default_send_timeout)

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

    config = %__MODULE__{
      opts: opts,
      role: role,
      protocols: protocols,
      handler: handler,
      args: Keyword.get(opts, :handler_args),
      phases: states,
      initial: initial,
      ready: ready,
      transport: transport,
      transport_module: transport_module,
      limits: limits,
      heartbeat: hb,
      required: required,
      handshake_timeout: Keyword.get(handshake, :timeout_ms, 10_000),
      tls_timeout: Keyword.get(opts, :tls_handshake_timeout_ms, 5000),
      readiness_timeout: Keyword.get(opts, :readiness_timeout_ms, 35_000),
      send_timeout: send_timeout,
      tcp_user_timeout: tcp_user_timeout,
      reconnect: reconnect
    }

    %{config | transport_opts: transport_module.validate!(transport, config)}
  end

  # With :from, one phase can be worked out.
  defp default_phases!(protocols, role) do
    names = for p <- protocols, {name, _} <- p.message_types(), uniq: true, do: name
    missing = for p <- protocols, {n, _} <- p.message_types(), !p.__nodewire__(:from)[n], do: n

    if missing != [] do
      raise ArgumentError,
            "without :phases, every message needs a :from in its protocol; " <>
              "missing for: #{inspect(Enum.uniq(missing))}"
    end

    sent_by = fn side ->
      for name <- names,
          Enum.any?(protocols, &(&1.__nodewire__(:from)[name] in [side, :both])),
          do: name
    end

    policy = %{outgoing: sent_by.(role), incoming: sent_by.(other(role)), next: []}
    [initial: :ready, ready: :ready, states: %{ready: policy}]
  end

  # Without :phases, a message may be missing from some versions. It then can't be sent on them.
  defp known_message?(protocols, name, true),
    do: Enum.all?(protocols, &Map.has_key?(&1.message_types(), name))

  defp known_message?(_, _, false), do: true

  # Also catches a message whose :from differs between versions.
  defp check_directions!(protocols, role, policy) do
    for {names, side} <- [{policy.outgoing, role}, {policy.incoming, other(role)}],
        name <- names,
        protocol <- protocols,
        protocol.__nodewire__(:from)[name] == other(side) do
      raise ArgumentError,
            "#{inspect(name)} can't be sent by the #{side}: " <>
              "#{inspect(protocol)} has from: #{inspect(other(side))}"
    end
  end

  defp other(:server), do: :client
  defp other(:client), do: :server

  defp limits!(overrides, multi_lane?) do
    check_keys!(overrides, @limits, "limits")

    unless Enum.all?(overrides, fn {_, n} -> is_integer(n) and n > 0 end) and
             Keyword.get(overrides, :max_lanes, 1) <= 1024,
           do: raise(ArgumentError, "invalid limits")

    packet_bytes = Keyword.get(overrides, :max_packet_bytes, 16_777_216)
    # Follow a raised packet limit, so messages it allows can also be queued.
    queue_bytes = max(16_777_216, packet_bytes)

    {lane_messages, messages} =
      pending(
        multi_lane?,
        overrides[:max_lane_pending_messages],
        overrides[:max_pending_messages],
        256
      )

    {lane_bytes, bytes} =
      pending(
        multi_lane?,
        overrides[:max_lane_pending_bytes],
        overrides[:max_pending_bytes],
        queue_bytes
      )

    defaults = [
      max_packet_bytes: packet_bytes,
      max_handshake_packet_bytes: 16_384,
      max_control_packet_bytes: 16_384,
      max_connections: 1024,
      max_handshakes: 1024,
      max_pending_messages: messages,
      max_pending_bytes: bytes,
      max_lane_pending_messages: lane_messages,
      max_lane_pending_bytes: lane_bytes,
      max_lanes: 16,
      max_receive_bytes: 4 * queue_bytes,
      max_calls: 1024
    ]

    limits = Keyword.merge(defaults, overrides)

    if limits[:max_receive_bytes] < packet_bytes,
      do: raise(ArgumentError, "max_receive_bytes must be at least max_packet_bytes")

    limits
  end

  # One lane's limit and the total for the connection.
  defp pending(true, lane, total, default) do
    lane = lane || default
    {lane, total || 4 * lane}
  end

  # Without separate lanes, a total the user raised must not be cut short by the lane's default.
  defp pending(false, lane, total, default) do
    total = total || default
    {lane || max(default, total), total}
  end

  defp check_options!(opts, role) do
    {unsupported, other} =
      if role == :client,
        do: {@server_options, @client_options},
        else: {@client_options, @server_options}

    check_keys!(opts, @options ++ other ++ unsupported, "options")
    misplaced = Enum.filter(Keyword.keys(opts), &(&1 in unsupported))

    if misplaced != [],
      do: raise(ArgumentError, "options not supported on a #{role}: #{inspect(misplaced)}")

    for {name, keys} <- [
          heartbeat: [:send_interval_ms, :receive_timeout_ms],
          handshake: [:timeout_ms, :required_capabilities],
          reconnect: [:enabled, :initial_interval_ms, :interval_ms]
        ],
        do: check_keys!(Keyword.get(opts, name, []), keys, "#{name} options")
  end

  defp check_keys!(opts, known, what) do
    unknown = Enum.reject(Keyword.keys(opts), &(&1 in known))
    if unknown != [], do: raise(ArgumentError, "unknown #{what}: #{inspect(unknown)}")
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

  # The name used in snapshots and telemetry.
  defp endpoint(c) do
    name = Keyword.get(c.opts, :name)
    if is_atom(name), do: name, else: :unnamed
  end

  # The parts of a snapshot known before connecting.
  def conn(c),
    do: %NodeWire.Conn{
      role: c.role,
      endpoint: endpoint(c),
      transport: NodeWire.Transport.name(c.transport_module)
    }
end
