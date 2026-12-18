# Usage

What a request can contain, how to use API keys, and the settings for redirects and allowed
domains. To make the call itself, see [Calling it through Nexus](calling-nexus.md) or
[Calling it with the plugin](calling-with-plugin.md).

A request as JSON, the same in every language:

```json
{
  "url": "https://api.example.com/items",
  "method": "POST",
  "headers": {"Content-Type": "application/json", "Authorization": "HTTP_CONNECTOR_SECRET_ITEMS"},
  "queryParams": {"source": "workflow"},
  "body": "{\"name\":\"widget\"}"
}
```

This sends `POST https://api.example.com/items?source=workflow` with the JSON body and
`Authorization: Bearer <key>`, the key being the value of `HTTP_CONNECTOR_SECRET_ITEMS` on the
Outbound Connector.

## Options

| Field | Required | Default | What it does |
|---|---|---|---|
| `url` | **Yes** | | Absolute `https` URL, or `http` if the Outbound Connector sets `HTTP_CONNECTOR_ALLOW_HTTP=true`. |
| `method` | No | `GET` | `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, or `OPTIONS`, in upper case. |
| `headers` | No | none | Request headers. A value can name an API key; see [API keys and secrets](#api-keys-and-secrets). |
| `queryParams` | No | none | Query parameters, added after any query already in the URL. A value can name an API key. |
| `body` | No | none | Request body, as a string: text only. A JSON body is a string with the JSON escaped inside it. |

A request with an unknown field or an unlisted method is rejected before anything runs.

The response (`RequestOutput`) has `statusCode`, `status` (such as `200 OK`), `headers` (each name
with a list of values), `body`, and `durationMillis`. Only a `2xx` is a result; anything else is an
error, described in [Errors](errors.md).

## API keys and secrets

API keys never go in the request or workflow history. Instead:

1. On the Outbound Connector, put **only the key** (such as `sk_live_...`, no `Bearer`) in a
   variable named `HTTP_CONNECTOR_SECRET_<NAME>`, and list the hosts it may be sent to in
   `HTTP_CONNECTOR_SECRET_<NAME>_DOMAINS`:

   ```bash
   export HTTP_CONNECTOR_SECRET_GITHUB=...
   export HTTP_CONNECTOR_SECRET_GITHUB_DOMAINS=api.github.com
   ```

2. In the request, put the variable's **name** where the key goes, in a header or query parameter
   value. The connector puts the key in its place when it sends the request.

| Where | Value in the request | Sent as |
|---|---|---|
| `headers["Authorization"]` | `HTTP_CONNECTOR_SECRET_X` | `Bearer <key>` |
| `headers["Authorization"]` | `Token HTTP_CONNECTOR_SECRET_X` (any scheme) | `Token <key>` |
| `headers["Authorization"]` | `Basic user:HTTP_CONNECTOR_SECRET_X` | basic auth with that user and the key as password |
| any other header | `HTTP_CONNECTOR_SECRET_X` | `<key>` |
| `queryParams` | `HTTP_CONNECTOR_SECRET_X` | `<key>` |

For example, a key in a query parameter:

```json
{"url": "https://api.example.com/v1/forecast",
 "queryParams": {"q": "Seattle", "key": "HTTP_CONNECTOR_SECRET_EXAMPLE"}}
```

A request that would send a key to a host not in its `_DOMAINS` list fails without being sent, so
one API's key can't be sent to another host. If a response echoes a key back, it is replaced with
`[REDACTED]`.

Names are not looked for in `url` or `body`. A name in the wrong case, such as
`http_connector_secret_x`, is refused rather than sent as text. Don't write a real key into the request
yourself: it would be stored in workflow history as plain text, unless payloads are
[encrypted](encryption.md).

## Redirects

By default the connector follows no redirects: a 3xx fails, not retried, and its `Location` is in
the error's detail, so the caller can request that URL itself.

Set `HTTP_CONNECTOR_ALLOW_REDIRECTS=true` to follow up to 10. Redirects from `https` to `http` and
to hosts not in the allowed domains are still refused, and headers filled from a secret are dropped
once a redirect leaves the original site. Headers with a literal value follow the redirect, so put
any credential in a secret.

## Allowed domains

`HTTP_CONNECTOR_ALLOWED_DOMAINS` is required. It is a comma-separated list of the domains the
connector may call, such as `example.com, api.github.com`. Each domain allows itself and its
subdomains: `example.com` allows `docs.example.com`. An IPv4 address allows only that address. An
entry starting with `!`, such as `!internal.example.com`, excludes that subdomain. Followed redirects
are checked too.

To allow any host, set it to `DISABLE ALLOWLIST`. The connector will then call any URL, including
addresses on its own network, so only do this where that is safe. The list checks host names, not
the addresses they resolve to.

A secret's `_DOMAINS` list is written the same way.

## Private CAs and client certificates

By default, a server's certificate must be signed by a certificate authority the system trusts, and
the connector shows no client certificate. For an internal API with its own CA, or one that requires
a client certificate (mTLS), add a TLS setup: a name, the hosts it is for, and its files.

```bash
export HTTP_CONNECTOR_TLS_INTERNAL_DOMAINS=internal.example.com
export HTTP_CONNECTOR_TLS_INTERNAL_SERVER_CA_CERT_PATH=/etc/certs/internal-ca.pem   # the CA that signed the server's certificate
export HTTP_CONNECTOR_TLS_INTERNAL_CLIENT_CERT_PATH=/etc/certs/connector.pem        # for mTLS, with its key
export HTTP_CONNECTOR_TLS_INTERNAL_CLIENT_KEY_PATH=/etc/certs/connector-key.pem
```

Set the CA, the client certificate and key, or all three. Files are PEM, and they are read and
checked when the connector starts; a file that is missing or doesn't parse stops it. Certificates
that are replaced on disk take effect at the next restart.

- `_DOMAINS` is written like the allowed domains. The hosts must also be allowed by
  `HTTP_CONNECTOR_ALLOWED_DOMAINS`: a TLS setup doesn't allow a host.
- A host on two setups' lists uses the one whose entry is most specific, so `api.example.com` in one
  setup wins over `example.com` in another. The same entry on two lists stops the connector at
  startup.
- A client certificate is shown only to its setup's hosts. Each hop of a redirect uses its own
  host's setup, or none.
- A request to a host with a setup must use `https`. An `http` URL to it, or a redirect to one, is
  refused rather than sent unencrypted.

## Call over HTTP

You can also start the operation with an HTTP POST to the server's Nexus endpoint. Start the dev
server with `--http-port 7243`, then use the endpoint's ID (not its name):

```bash
ID=$(temporal operator nexus endpoint get --name http-endpoint --output json | jq -r .id)
curl --include \
  --request POST "http://localhost:7243/nexus/endpoints/$ID/services/HTTPService/request" \
  --header 'Content-Type: application/json' \
  --header 'Nexus-Request-Id: my-request-1' \
  --data '{"url": "https://api.github.com/repos/temporalio/temporal/releases/latest"}'
temporal activity result --namespace connectors --activity-id http-my-request-1
```

The response is `201 Created`. `temporal activity result`, in the connector's namespace, waits for
the result; the activity ID is `http-` plus the request ID you sent.
