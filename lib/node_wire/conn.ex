defmodule NodeWire.Conn do
  @moduledoc """
  A snapshot of one connection.

    * `:id` — unique to this connection attempt.
    * `:identity` — the identity the server returned from `authenticate/3`.
    * `:protocol`, `:protocol_version`, `:capabilities` — what both sides agreed on.
    * `:phase` — the current phase.
    * `:peer` — the remote IP address and port, when known.
    * `:metadata` — a map of your own, empty at first. Handlers add to it with the
      `:put_metadata` action, and `authenticate/3` can set it. It stays on this side.
      Don't put secrets in it.
    * `:role` — `:server` or `:client`.
    * `:transport` — the transport it runs on: `:tls`, `:quic` or `:local`.
    * `:endpoint` — the endpoint's atom name, `nil` if it has none, or `:unnamed` for
      other kinds of name.
    * `:owner`, `:admission` — internal; do not use them.

  A snapshot never updates, so it can be out of date immediately. The identity and
  negotiated fields may be `nil` in `authenticate/3` and `handshake_data/2`. To
  reach this exact connection later, use `NodeWire.Connection.notify/3`. Snapshots
  contain no sockets or credentials.
  """
  @type t :: %__MODULE__{
          id: reference() | nil,
          owner: pid() | nil,
          admission: pid() | nil,
          endpoint: atom() | nil,
          role: :client | :server | nil,
          transport: :tls | :quic | :local | module() | nil,
          identity: String.t() | nil,
          protocol: module() | nil,
          protocol_version: pos_integer() | nil,
          phase: NodeWire.phase() | nil,
          peer: %{address: :inet.ip_address(), port: :inet.port_number()} | nil,
          capabilities: [String.t()],
          metadata: map()
        }
  defstruct [
    :id,
    :owner,
    :admission,
    :endpoint,
    :role,
    :transport,
    :identity,
    :protocol,
    :protocol_version,
    :phase,
    :peer,
    capabilities: [],
    metadata: %{}
  ]
end
