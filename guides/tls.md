# TLS

This guide covers the `:tls` transport. QUIC has TLS built in, but
[some options differ](transports.md#options-that-differ).

Pass Erlang's `:ssl` options under `transport`:

```elixir
# Server
transport: {:tls, [port: 5000, options: [certfile: "server.pem", keyfile: "server.key"]]}

# Client
transport: {:tls, [host: "agents.example.com", port: 5000, options: [cacertfile: "ca.pem"]]}
```

The client checks that a CA in `cacertfile` signed the server's certificate and that
the certificate matches `host`. If either check fails, the client sends no credentials
and tries again later.

NodeWire sets the options for framing, active mode and send timeouts itself, and the
client's `:server_name_indication` and `:customize_hostname_check`. Your values for
those are ignored.

## Certificates for development

```sh
mix node_wire.gen.certs
```

This creates `ca.pem`, `server.pem` and `server.key` in `priv/certs`, for `localhost`. Add
`--host` for other names or addresses. They work on QUIC too. Keep them out of version
control, and don't use them in production.

## Renewing certificates

Replace the certificate and key files in place, then call
`NodeWire.Server.reload_certs/1`:

```elixir
:ok = NodeWire.Server.reload_certs(MyApp.Server)
```

New connections use the new files. Existing connections aren't affected.

A QUIC server returns an error if it can't use the files, and keeps the certificate it
has. Without the call, it uses the old one until it restarts. A TLS server doesn't check
the files, and also picks them up by itself within a few minutes.

## IPv6

Endpoints use IPv4 by default. Add `:inet6` at the start of `options` to use IPv6:

```elixir
transport: {:tls, [port: 5000, options: [:inet6, certfile: "server.pem", keyfile: "server.key"]]}
```

Clients connecting over IPv6 need it too.

## Turning off verification

On a network you already trust, such as a VPN, a client can accept any server
certificate:

```elixir
transport: {:tls, [host: "agents.internal", port: 5000, options: [verify: :verify_none]]}
```

> #### Credentials are exposed to impostors {: .warning}
>
> Traffic is still encrypted, but the client no longer knows who it is talking to.
> Anyone who can intercept the connection can pose as the server and receive the
> client's credentials.

## Authenticating clients

TLS proves the server's identity to the client, on QUIC too. Your handler proves the
client's: `handshake_data/2` sends credentials after TLS is established, and the server
checks them in `authenticate/3`. Compare secrets in constant time. `:crypto.hash_equals/2`
needs inputs of equal length, so hash both first:

```elixir
:crypto.hash_equals(:crypto.hash(:sha256, given), :crypto.hash(:sha256, expected))
```

The certificates in the repository's `test/fixtures/` have public private keys.
Never deploy them.
