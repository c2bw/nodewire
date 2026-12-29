defmodule NodeWire.Certs do
  @moduledoc """
  Creates certificates for development and tests.

  Don't use them in production: there, get one that your agents can verify for the server's
  real hostname. See [TLS](tls.html).
  """

  @ecdsa_sha256 {1, 2, 840, 10045, 4, 3, 2}
  @ec_public_key {1, 2, 840, 10045, 2, 1}
  @common_name {2, 5, 4, 3}
  @subject_key_id {2, 5, 29, 14}
  @key_usage {2, 5, 29, 15}
  @subject_alt_name {2, 5, 29, 17}
  @basic_constraints {2, 5, 29, 19}
  @authority_key_id {2, 5, 29, 35}
  @extended_key_usage {2, 5, 29, 37}
  @server_auth {1, 3, 6, 1, 5, 5, 7, 3, 1}

  @doc """
  Creates a certificate authority and a server certificate signed by it, in `dir`.

  Writes `ca.pem` for clients (`:cacertfile`), and `server.pem` and `server.key` for the server
  (`:certfile` and `:keyfile`), and returns their paths. The authority's own key isn't
  kept, so nobody can sign another certificate with it. Raises if one of the files exists,
  unless `force: true`.

  Options:

    * `:hosts` — the names and IP addresses that clients connect to. Default:
      `["localhost", "127.0.0.1", "::1"]`.
    * `:days` — how long the certificates are valid. Default: 30.
    * `:force` — replaces existing files.

  From a shell, use `mix node_wire.gen.certs`.
  """
  @spec generate!(Path.t(), [
          {:hosts, [String.t()]} | {:days, pos_integer()} | {:force, boolean()}
        ]) ::
          %{ca: Path.t(), cert: Path.t(), key: Path.t()}
  def generate!(dir, opts \\ []) do
    opts =
      Keyword.validate!(opts, hosts: ["localhost", "127.0.0.1", "::1"], days: 30, force: false)

    if opts[:hosts] == [], do: raise(ArgumentError, "a certificate needs at least one host")

    paths = %{
      ca: Path.join(dir, "ca.pem"),
      cert: Path.join(dir, "server.pem"),
      key: Path.join(dir, "server.key")
    }

    existing = for {_, path} <- paths, File.exists?(path), do: path

    if existing != [] and not opts[:force],
      do: raise(ArgumentError, "already exists: #{Enum.join(Enum.sort(existing), ", ")}")

    today = Date.utc_today()
    # Clocks may differ a little.
    validity = {:Validity, time(Date.add(today, -1)), time(Date.add(today, opts[:days]))}
    names = Enum.map(opts[:hosts], &name/1)
    ca_key = key()
    server_key = key()

    ca =
      certificate("NodeWire development CA", ca_key, ca_key, validity, [
        {:Extension, @basic_constraints, true, {:BasicConstraints, true, :asn1_NOVALUE}},
        {:Extension, @key_usage, true, [:keyCertSign, :cRLSign]}
      ])

    server =
      certificate("NodeWire development server", server_key, ca_key, validity, [
        {:Extension, @basic_constraints, true, {:BasicConstraints, false, :asn1_NOVALUE}},
        {:Extension, @key_usage, true, [:digitalSignature]},
        {:Extension, @extended_key_usage, false, [@server_auth]},
        {:Extension, @subject_alt_name, false, names}
      ])

    File.mkdir_p!(dir)
    write!(paths.ca, :Certificate, ca)
    write!(paths.cert, :Certificate, server)
    # Private before it has any content
    File.write!(paths.key, "")
    File.chmod!(paths.key, 0o600)
    write!(paths.key, :ECPrivateKey, :public_key.der_encode(:ECPrivateKey, server_key))
    paths
  end

  # :public_key.pkix_test_data/1 would do most of this, but its ECDSA certificates have an
  # algorithm parameter that the standard forbids and QUIC's TLS refuses.
  defp certificate(name, key, issuer_key, validity, extensions) do
    algorithm = {:SignatureAlgorithm, @ecdsa_sha256, :asn1_NOVALUE}
    issuer = if key == issuer_key, do: name, else: "NodeWire development CA"
    {:ECPrivateKey, _, _, curve, point, _} = key

    ids = [
      {:Extension, @subject_key_id, false, key_id(key)},
      {:Extension, @authority_key_id, false,
       {:AuthorityKeyIdentifier, key_id(issuer_key), :asn1_NOVALUE, :asn1_NOVALUE}}
    ]

    public =
      {:OTPSubjectPublicKeyInfo, {:PublicKeyAlgorithm, @ec_public_key, curve}, {:ECPoint, point}}

    # A positive serial number of at most 20 bytes
    serial = :binary.decode_unsigned(<<1, :crypto.strong_rand_bytes(15)::binary>>)

    :public_key.pkix_sign(
      {:OTPTBSCertificate, :v3, serial, algorithm, subject(issuer), validity, subject(name),
       public, :asn1_NOVALUE, :asn1_NOVALUE, ids ++ extensions},
      issuer_key
    )
  end

  defp subject(name),
    do: {:rdnSequence, [[{:AttributeTypeAndValue, @common_name, {:utf8String, name}}]]}

  defp key_id({:ECPrivateKey, _, _, _, point, _}), do: :crypto.hash(:sha, point)

  # Years from 2050 on need the longer form.
  defp time(%{year: year} = date) when year < 2050,
    do: {:utcTime, date |> Calendar.strftime("%y%m%d000000Z") |> String.to_charlist()}

  defp time(date),
    do: {:generalTime, date |> Calendar.strftime("%Y%m%d000000Z") |> String.to_charlist()}

  defp key, do: :public_key.generate_key({:namedCurve, :secp256r1})

  defp write!(path, type, der),
    do: File.write!(path, :public_key.pem_encode([{type, der, :not_encrypted}]))

  defp name(host) do
    case :inet.parse_strict_address(String.to_charlist(host)) do
      {:ok, address} when tuple_size(address) == 4 ->
        {:iPAddress, address |> Tuple.to_list() |> :binary.list_to_bin()}

      {:ok, address} ->
        {:iPAddress, for(part <- Tuple.to_list(address), into: <<>>, do: <<part::16>>)}

      _ ->
        {:dNSName, String.to_charlist(host)}
    end
  end
end
