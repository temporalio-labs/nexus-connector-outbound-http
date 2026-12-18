# Setup

How to start Temporal, create the Nexus endpoint, and run the Outbound Connector, locally and on
Temporal Cloud.

## Prerequisites

- **Go 1.26** or later (`go version`).
- **Temporal CLI 1.9.1** or later (`temporal --version`). It includes Temporal Server 1.32.
- Network access from the Outbound Connector to the HTTP URLs callers will request. The test workflow calls `https://api.github.com`.

Run every command below from the repository root. Steps 1 and 3 keep running; give each its own terminal.

## 1. Start Temporal

```bash
temporal server start-dev \
  --dynamic-config-value activity.enableCallbacks=true \
  --dynamic-config-value nexusoperation.enableStandalone=true \
  --namespace connectors \
  --namespace http-testcaller
```

This creates two namespaces: `connectors` for the Outbound Connector and `http-testcaller` for the
test workflow. The Outbound Connector needs `activity.enableCallbacks`; without it every call fails
with `handler error (BAD_REQUEST)`. `nexusoperation.enableStandalone` is needed for the drop-in `http.Client`
(`httpcaller.NewActivityClient`; see [Calling it with the plugin](calling-with-plugin.md)).

The Web UI is at <http://localhost:8233>. The dev server keeps endpoints in memory, so repeat step 2
each time you restart it.

## 2. Create the Nexus endpoint

```bash
temporal operator nexus endpoint create \
  --name http-endpoint \
  --target-namespace connectors \
  --target-task-queue nexus-connector-outbound-http \
  --description-file ./endpoint-description.md
```

Callers in any namespace reach the Outbound Connector through this endpoint. On Temporal Cloud,
create the endpoint in the Cloud UI or with `tcld`, and allow each caller namespace to call it.

## 3. Start the Outbound Connector

Only three settings are required: the namespace and task queue (step 2's endpoint targets them) and
the domains the connector may call. Add any API keys callers will name. To work them out in a form
and test them first, use the [setup page](#setup-page).

```bash
export TEMPORAL_NAMESPACE=connectors   # required
export NEXUS_TASK_QUEUE=nexus-connector-outbound-http   # required
export HTTP_CONNECTOR_ALLOWED_DOMAINS="api.github.com"   # required
export HTTP_CONNECTOR_SECRET_GITHUB=...   # optional: an API key callers can name,
export HTTP_CONNECTOR_SECRET_GITHUB_DOMAINS=api.github.com   # with the hosts it may go to
go run ./cmd/outbound
```

At startup the connector checks every setting and its connection to Temporal. If anything is
wrong, it doesn't start, and lists every problem so you can fix them all at once:

```
The Outbound Connector can't start:
Invalid Outbound Connector configuration:
  - HTTP_CONNECTOR_RATE_LIMIT_MINUTES must be a whole number of minutes, at least 1, not "1.5"
Failed to connect to Temporal:
  - failed reaching server: ... connection refused
```

Otherwise it logs its settings and what it will do (which hosts it may call, and where each secret
may be sent, never a secret's value), then `msg="Starting worker" namespace=connectors
taskQueue=nexus-connector-outbound-http`.

## Environment variables

Every setting has a default except the three above.

<!-- settings:start -->
### Nexus service

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `NEXUS_TASK_QUEUE` | yes |  | The task queue the Outbound Connector polls and its Nexus endpoint targets. There is no default. Give each Outbound Connector in a namespace its own. |

### Allowed hosts

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTP_CONNECTOR_ALLOWED_DOMAINS` | yes | none | The hosts the Outbound Connector may call: a comma-separated list of domains, such as `example.com, api.github.com`; spaces are ignored. Each domain allows itself and its subdomains; an IPv4 address allows only itself. An entry starting with `!`, such as `!internal.example.com`, excludes that host and its subdomains; it must be a subdomain of a listed domain. A redirect to a host not on the list isn't followed. `DISABLE ALLOWLIST` as the whole value allows any host, including ones on the Outbound Connector's own network. Unset or empty, or an entry with a scheme, port, path or `*`, a single label such as `com` or `localhost`, or a partial IPv4 address such as `10.0`, stops the Outbound Connector at startup. See [Usage — allowed domains](usage.md#allowed-domains). |

### Secrets

Secrets, such as API keys, that requests name rather than carry, each with the hosts it may be sent to. Name a secret after the API it is for, such as `HTTP_CONNECTOR_SECRET_GITHUB`. See [Usage — API keys and secrets](usage.md#api-keys-and-secrets).

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTP_CONNECTOR_SECRET_<NAME>` (secret) |  |  | The secret, such as an API key: only the key, such as `sk_live_...`, never a scheme such as `Bearer `. Requests name the variable, never the value, in a header or query parameter value, and the Outbound Connector puts the key in its place, so the value stays out of workflow history; an `Authorization` header that is only the name is sent as `Bearer <key>`. It is redacted from responses and errors. A value starting with `Bearer ` or `Basic `, or of the form `<scheme> <key>` such as `token ghp_...`, stops the Outbound Connector at startup, as does a name with anything but A-Z, 0-9 and _ after the prefix. |
| `HTTP_CONNECTOR_SECRET_<NAME>_DOMAINS` | for each secret |  | Where the secret may be sent: a list like `HTTP_CONNECTOR_ALLOWED_DOMAINS`, such as `api.github.com`, or `DISABLE ALLOWLIST` for any host the Outbound Connector may call. A request that would send the secret anywhere else fails without being sent. A secret without its list, or a list without its secret, stops the Outbound Connector at startup. Never a secret itself. |

### TLS

Private certificate authorities and client certificates (mTLS) for some hosts. Each setup has a name, its hosts and its files; every file is read and checked at startup, and a client certificate is shown only to its setup's hosts, including on a redirect. Hosts with no setup use the system's certificate authorities and no client certificate. See [Usage — private CAs and client certificates](usage.md#private-cas-and-client-certificates).

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTP_CONNECTOR_TLS_<NAME>_DOMAINS` | for each TLS setup |  | The hosts this TLS setup is for: a list like `HTTP_CONNECTOR_ALLOWED_DOMAINS`, such as `internal.example.com`. Requests to them use its CA and client certificate, and must use https. A host on two setups' lists uses the one whose entry is most specific; the same entry on two lists stops the Outbound Connector at startup. |
| `HTTP_CONNECTOR_TLS_<NAME>_SERVER_CA_CERT_PATH` |  |  | The path to the certificate (PEM) of the authority that signed these hosts' certificates, if it isn't a public one. Unset: the system's certificate authorities. |
| `HTTP_CONNECTOR_TLS_<NAME>_CLIENT_CERT_PATH` |  |  | For mTLS: the path to the client certificate (PEM) shown to these hosts, with its key. |
| `HTTP_CONNECTOR_TLS_<NAME>_CLIENT_KEY_PATH` |  |  | For mTLS: the path to the client certificate's private key (PEM). |

### Requests

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTP_CONNECTOR_ALLOW_HTTP` |  | false | `true` to allow requests and redirects to `http` URLs, which are sent unencrypted, secrets included. `false` allows only `https`: a request to an `http` URL fails, not retried, without being sent. Takes any value Go's `strconv.ParseBool` does. |
| `HTTP_CONNECTOR_ALLOW_REDIRECTS` |  | false | `true` to follow redirects, up to 10, except from https to http and to a host not in `HTTP_CONNECTOR_ALLOWED_DOMAINS`; headers filled from a secret are dropped once a redirect leaves the original host. `false` follows none, even on the same host: the 3xx fails, not retried, with its response. Takes any value Go's `strconv.ParseBool` does. See [Usage — redirects](usage.md#redirects). |
| `HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS` |  | 60 | How long one attempt may take, in whole seconds, at least 10. Each HTTP request times out 5 seconds sooner, so it fails with the Outbound Connector's own retryable error before the attempt times out. A caller's Nexus operation needs more than this plus 10 seconds: what it has left when the request arrives must be at least that. |
| `HTTP_CONNECTOR_RATE_LIMIT_MINUTES` |  | 5 | How long a rate-limit key (the method and URL plus who is calling) is held back after a 429 response, in whole minutes, at least 1. Until then, requests with that key fail without being sent, and retry when it ends. A `Retry-After` header on the 429 that asks for less time is used instead. |
| `HTTP_CONNECTOR_MAX_DURATION_MINUTES` |  | 1500 (25 hours) | The longest a call keeps retrying, in whole minutes, at least 1, when the caller's Nexus operation has a longer timeout or none. |

### Network

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTPS_PROXY` |  | none | *Read by Go's HTTP client and gRPC from the process's environment; also as `https_proxy` when unset or empty.* The proxy for the Outbound Connector's requests to `https` URLs and for its connection to Temporal, such as `http://proxy.example:8080`, or `http://user:password@proxy.example:8080` for a proxy that asks for a password. `HTTP_CONNECTOR_ALLOWED_DOMAINS` still checks the host requested, not the proxy. Requests to `localhost` and loopback addresses never use a proxy. |
| `HTTP_PROXY` |  | none | *Read by Go's HTTP client from the process's environment; also as `http_proxy` when unset or empty.* The proxy for the Outbound Connector's requests to `http` URLs, in the same form as `HTTPS_PROXY`. The connection to Temporal doesn't use it. |
| `NO_PROXY` |  | none | *Read by Go's HTTP client and gRPC from the process's environment; also as `no_proxy` when unset or empty.* Hosts reached without the proxies, for requests and the connection to Temporal: a comma-separated list of domains (each with its subdomains; with a leading `.`, subdomains only), IP addresses or CIDR ranges, each optionally with a port, or `*` for every host. |

### Logging

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `LOG_LEVEL` |  | info | The least severe log lines to write: `debug`, `info`, `warn` or `error`. `debug` is for chasing a problem. |
| `LOG_FORMAT` |  | text | `text` for `key=value` lines, or `json` for one JSON object per line, for a log collector. |

### Temporal

gRPC headers sent with every call to Temporal: `TEMPORAL_GRPC_META_<NAME>` sends header `<name>`, lower case with `-` for `_`. Shown as secrets, since a header can hold credentials.

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `TEMPORAL_ADDRESS` |  | localhost:7233 | The Temporal frontend's `host:port`; for Temporal Cloud, the namespace's gRPC endpoint. The Temporal SDK's `envconfig` reads this and every variable below as the `temporal` CLI does: each one that is set overrides the profile file's value. See [Connecting to Temporal Cloud or another server](#connecting-to-temporal-cloud-or-another-server). |
| `TEMPORAL_NAMESPACE` | unless the profile file sets it |  | The namespace the Outbound Connector runs in. Its Nexus endpoint must target it and `NEXUS_TASK_QUEUE`. There is no default: the Outbound Connector won't start unless this or the profile file sets it. |
| `TEMPORAL_API_KEY` (secret) |  | none | An API key, for a Temporal Cloud namespace that uses API key authentication. Turns on TLS unless `TEMPORAL_TLS` is `false`. |
| `TEMPORAL_PROFILE` |  | default | The profile to read from the profile file. If it is set and the file has no such profile, the program can't connect; `default` may be missing. |
| `TEMPORAL_CONFIG_FILE` |  | temporalio/temporal.toml in the user's config directory | The profile file, which `temporal config set` writes. A missing file is fine: only the variables apply. The user's config directory is `~/.config` on Linux (or `$XDG_CONFIG_HOME`) and `~/Library/Application Support` on macOS. |
| `TEMPORAL_TLS` |  | on with an API key or any TLS setting, else off | `true` or `1` to connect with TLS, `false` or `0` not to. Any other value stops the program at startup. |
| `TEMPORAL_TLS_CLIENT_CERT_PATH` |  | none | The path to the client certificate for mTLS, with `TEMPORAL_TLS_CLIENT_KEY_PATH`. |
| `TEMPORAL_TLS_CLIENT_CERT_DATA` |  | none | The client certificate for mTLS itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_KEY_DATA`. |
| `TEMPORAL_TLS_CLIENT_KEY_PATH` |  | none | The path to the client certificate's private key, with `TEMPORAL_TLS_CLIENT_CERT_PATH`. |
| `TEMPORAL_TLS_CLIENT_KEY_DATA` (secret) |  | none | The client certificate's private key itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_CERT_DATA`. |
| `TEMPORAL_TLS_SERVER_CA_CERT_PATH` |  | the system's | The path to the CA certificate to verify the server with, for a server whose certificate the system doesn't trust. |
| `TEMPORAL_TLS_SERVER_CA_CERT_DATA` |  | the system's | The CA certificate itself, in PEM, instead of a path. |
| `TEMPORAL_TLS_SERVER_NAME` |  | the address's host | The name to expect on the server's certificate, and to send as SNI. |
| `TEMPORAL_TLS_DISABLE_HOST_VERIFICATION` |  | false | `true` or `1` to accept a server certificate that doesn't name the host. For testing only. A value other than `true`, `false`, `1` or `0` stops the program at startup. |
| `TEMPORAL_CLIENT_AUTHORITY` |  | the address | The `:authority` header to send, for a proxy or load balancer that routes on it. |
| `TEMPORAL_CODEC_ENDPOINT` |  | none: payloads are not encoded | A payload codec server, such as `https://codec.example.com`, to encrypt every payload the program sends to Temporal and decrypt every payload it reads, so data reaches Temporal only encrypted. The same codec server the Temporal UI uses works. The program checks it at startup and waits for it. See [Encryption](encryption.md). |
| `TEMPORAL_CODEC_AUTH` (secret) |  | none | The `Authorization` header value to send to `TEMPORAL_CODEC_ENDPOINT`, such as `Bearer <token>`. |
| `TEMPORAL_GRPC_META_<NAME>` (secret) |  |  | The header's value. |

<!-- settings:end -->

## Setup page

To work out your settings in a form and test them before starting the Outbound Connector, run:

```bash
make configui
```

and open <http://localhost:8090> (it answers only on localhost). The page starts from the values
set in the terminal you started it from. **Test** checks every variable as startup does, connects
to Temporal and checks that a Nexus endpoint targets the namespace and `NEXUS_TASK_QUEUE` (showing
the command to create one if not), and, given a URL, sends one test `GET` through the connector.
The page ends with the `export` lines to set; it changes no environment itself.

## Connecting to Temporal Cloud or another server

The Outbound Connector, the test caller's worker, and the starter connect the same way the
`temporal` CLI does: from the `TEMPORAL_*` variables above and the CLI's profile file (`temporal
config set` writes it). With neither set, they connect to `localhost:7233`.

Copies of the connector with the same namespace and task queue share the same work; give each
connector meant to run separately its own task queue.

The connector's namespace needs `activity.enableCallbacks`: on a self-hosted server, set that
dynamic config value; on Temporal Cloud, confirm with Temporal support that it is enabled for your
namespace.

## Next

[Make a request](testing.md#2-make-a-request) to exercise the Outbound Connector end to end. If
something goes wrong, see [Troubleshooting](troubleshooting.md).
