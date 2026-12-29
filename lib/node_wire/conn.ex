defmodule NodeWire.Conn do
  @moduledoc """
  A snapshot of one connection.

    * `:id` — unique to this connection attempt.
    * `:identity` — the identity the server returned from `authenticate/3`.
    * `:protocol`, `:protocol_version`, `:capabilities` — what both sides agreed on.
    * `:phase` — the current phase.
    * `:peer` — the remote IP address and port, when known.
    * `:role` — `:server` or `:client`.
    * `:transport` — the transport it runs on, `:tls` or `:quic`.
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
          transport: :tls | :quic | module() | nil,
          identity: String.t() | nil,
          protocol: module() | nil,
          protocol_version: pos_integer() | nil,
          phase: NodeWire.phase() | nil,
          peer: %{address: :inet.ip_address(), port: :inet.port_number()} | nil,
          capabilities: [String.t()]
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
    capabilities: []
  ]
end
