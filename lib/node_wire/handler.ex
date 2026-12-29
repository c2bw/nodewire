defmodule NodeWire.Handler do
  @moduledoc """
  Your application's callbacks for one connection.

  See [Handlers and phases](handlers-and-phases.html) for examples.
  `use NodeWire.Handler` adds the behaviour and default callbacks. Implement
  `init/1` and `handle_message/3`, plus `authenticate/3` on servers or
  `handshake_data/2` on clients. Override `validate_message/4` to accept incoming
  messages: the default rejects them all. Outgoing messages are accepted by
  default, and the other callbacks do nothing.

  Callbacks run one at a time in the connection's process, so slow ones delay
  messages and heartbeats. Server authentication must finish within the handshake
  timeout. Do long work in another process and report back with
  `NodeWire.Connection.notify/3`. Never send to or notify your own connection from
  a callback: the process would wait for itself.

  ## Results and actions

  Callbacks that accept actions return `{:noreply, state}`, `{:noreply, state, actions}` or
  `{:stop, reason, state}`. Actions run in order:

      {:noreply, state, [{:send, {:ready, %{}}}, {:phase, :ready}]}

  `{:send, message, tag: tag}` invokes `handle_sent/3` after the local write.
  `{:send, message, key: key}` [orders](ordering.html) a message with others that have
  the same key, if its protocol names a group for it. Both can be given.
  `{:phase, phase}` must be listed in the current phase's `next`. `{:put_metadata, map}` merges a
  map into `conn.metadata`. `{:close, reason}`
  must be the last action. The list is checked before any action runs, but messages
  already written cannot be taken back if a later action fails.
  `handle_sent/3` and `handle_phase_change/4` cannot return actions.

  Exceptions and invalid returns close the connection. Details of a rejection are
  not reported. A `{:stop, reason, state}` reason becomes `:application_rejected`
  unless it is an atom listed in `:reconnect_policy`. Clients reconnect after any of
  these unless the policy says otherwise.
  """

  @type state :: term()
  @type credentials :: %{optional(String.t()) => String.t()}
  @typedoc "Ordered sends, phase transitions and a terminal close."
  @type action ::
          {:send, NodeWire.message()}
          | {:send, NodeWire.message(), [{:tag, term()} | {:key, term()}]}
          | {:phase, NodeWire.phase()}
          | {:put_metadata, map()}
          | {:close, atom()}
  @type hook_result :: {:noreply, state()} | {:stop, term(), state()}
  @type result :: hook_result() | {:noreply, state(), [action()]}
  @type validation_result :: {:ok, term()} | {:error, term()}

  @doc "Initializes fresh handler state for a connection attempt using `:handler_args`."
  @callback init(term()) :: {:ok, state()} | {:stop, term()}

  @doc """
  Supplies client HELLO credentials and updated state; required on clients.

  Credentials have at most 16 string fields, 64-byte nonempty keys, 1,024-byte
  values and 4,096 encoded bytes. Failure rejects the attempt. The connection
  snapshot is not yet negotiated.
  """
  @callback handshake_data(NodeWire.Conn.t(), state()) ::
              {:ok, credentials(), state()} | {:error, term(), state()}

  @doc """
  Authenticates server-side HELLO credentials; required on servers.

  Return a nonempty UTF-8 identity of at most 128 bytes and updated state, and optionally
  `metadata: map` for `conn.metadata`.
  Identities must be unique among live connections. Rejection or an invalid
  result is reported as authentication failure. The snapshot is not negotiated.
  """
  @callback authenticate(credentials(), NodeWire.Conn.t(), state()) ::
              {:ok, String.t(), state()}
              | {:ok, String.t(), state(), [{:metadata, map()}]}
              | {:error, term(), state()}

  @doc """
  Runs after ACCEPT, before active application reads; return actions to begin initialization.

  On servers, this callback and its sends must finish within the handshake timeout, or the
  connection is killed without `handle_disconnect/3`.
  """
  @callback handle_negotiated(NodeWire.Conn.t(), state()) :: result()

  @doc """
  Validates decoded inbound payloads after the phase allowlist check.

  Return `{:ok, normalized_payload}` or reject. The default,
  `{:error, :unvalidated_message}`, accepts messages that have a `:validate` function in
  their protocol, which has run by then, and rejects all others.
  Codecs do not validate domain semantics; bound sizes and shapes here.
  """
  @callback validate_message(atom(), term(), NodeWire.Conn.t(), state()) :: validation_result()

  @doc "Validates or transforms outbound payloads before encoding; defaults to `{:ok, payload}`."
  @callback validate_outgoing(atom(), term(), NodeWire.Conn.t(), state()) :: validation_result()

  @doc "Handles a validated application message. Controls never reach this callback."
  @callback handle_message(NodeWire.message(), NodeWire.Conn.t(), state()) :: result()

  @doc """
  Answers a call from the other side, made with `NodeWire.Server.call/4` or
  `NodeWire.Client.call/3`.

  Return `{:reply, payload, state}`, optionally with actions, which run after the reply. The
  payload is that of the message declared as `:reply`. To answer later, keep `from`, return
  `{:noreply, state}`, and use `NodeWire.Connection.reply/3` from another process.

  Without this callback, callers get `{:error, :not_supported}`. A message that was sent
  instead of called goes to `c:handle_message/3`.
  """
  @callback handle_call(NodeWire.message(), NodeWire.from(), NodeWire.Conn.t(), state()) ::
              {:reply, term(), state()} | {:reply, term(), state(), [action()]} | result()

  @doc "Handles admitted notifications and ordinary mailbox messages; transport events are intercepted."
  @callback handle_info(term(), NodeWire.Conn.t(), state()) :: result()

  @doc """
  Commits a tracking tag after its message is written locally, before `send` returns.

  Later messages may already have been sent, and later actions run. Defaults to
  keeping state. Return no actions. A stop, exception or invalid
  result closes the connection and makes the send outcome unknown: bytes may
  already have reached the peer. This is not a remote acknowledgment.
  """
  @callback handle_sent(term(), NodeWire.Conn.t(), state()) :: hook_result()

  @doc """
  Runs before a phase change is published, with a snapshot containing the new phase.

  Defaults to keeping state. Return no actions. A stop, exception or invalid
  result closes the connection without publishing the transition.
  """
  @callback handle_phase_change(NodeWire.phase(), NodeWire.phase(), NodeWire.Conn.t(), state()) ::
              hook_result()

  @doc "Best-effort cleanup on session closure. Defaults to `:ok`; may be skipped on forced process death."
  @callback handle_disconnect(term(), NodeWire.Conn.t(), state()) :: :ok
  @optional_callbacks handshake_data: 2, authenticate: 3, handle_call: 4

  @doc false
  defmacro __using__(_) do
    quote do
      @behaviour NodeWire.Handler
      def handle_negotiated(_, s), do: {:noreply, s}
      def validate_message(_, _, _, _), do: {:error, :unvalidated_message}
      def validate_outgoing(_, p, _, _), do: {:ok, p}
      def handle_info(_, _, s), do: {:noreply, s}
      def handle_sent(_, _, s), do: {:noreply, s}
      def handle_phase_change(_, _, _, s), do: {:noreply, s}
      def handle_disconnect(_, _, _), do: :ok

      defoverridable handle_negotiated: 2,
                     validate_message: 4,
                     validate_outgoing: 4,
                     handle_info: 3,
                     handle_sent: 3,
                     handle_phase_change: 4,
                     handle_disconnect: 3
    end
  end
end
