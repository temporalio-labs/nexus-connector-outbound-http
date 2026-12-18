# Troubleshooting

## The connector won't start

At startup the Outbound Connector checks every setting and its connection to Temporal, and if
anything is wrong it exits with a list of every problem. To try settings before
starting it, use the [setup page](setup.md#setup-page) (`make configui`).

## Every call fails at once

**`handler error (BAD_REQUEST)`** with the Outbound Connector logging `completion callbacks are not
enabled for this namespace`: the connector's namespace wasn't started with
`activity.enableCallbacks=true`. Restart the dev server with that flag and recreate the endpoint. On
Temporal Cloud, confirm with Temporal support that this is enabled for your namespace.

**`unable to decode: Payload validation failed`**: the request doesn't match the contract: a missing
`url`, an unknown field, or a method that isn't allowed (see [Usage — options](usage.md#options)).

**`domain "..." is not on the Outbound Connector's list of allowed domains`**: add the host to
`HTTP_CONNECTOR_ALLOWED_DOMAINS`. See [Usage — allowed domains](usage.md#allowed-domains).

**`HTTP_CONNECTOR_SECRET_X may not be sent to "..."`**: the request names a secret whose `_DOMAINS`
list doesn't include the URL's host. Add the host to `HTTP_CONNECTOR_SECRET_X_DOMAINS` if the
secret belongs there, or use the right secret for that host.

## Calls never make progress

A workflow that never gets past the Nexus operation usually means one of:

- **The Outbound Connector isn't running**, or is on a different namespace or task queue than the
  endpoint targets. Its startup log's `Starting worker` line shows both.
- **The endpoint doesn't exist.** The dev server keeps endpoints in memory: after a restart,
  recreate it (step 2 of [Setup](setup.md)).
- **The caller's own worker isn't running.**

## Calls fail after retrying

**`... returned status 503`** (or another 5xx): the API kept returning errors, and the connector
retried until shortly before your timeout. See [Errors — timeouts](errors.md#timeouts).

**`... returned status 429`** or **`rate limited (cached) for ...`**: the API is rate limiting you,
and your timeout ran out before the next window. Give the operation a longer timeout or shorten
`HTTP_CONNECTOR_RATE_LIMIT_MINUTES`.

**`... returned status 301`** (or another 3xx), not retried: redirects are off by default. Request
the `Location` from the error's detail, or set `HTTP_CONNECTOR_ALLOW_REDIRECTS=true`. See
[Usage — redirects](usage.md#redirects).

**`... tls: failed to verify certificate`**: the API's certificate didn't verify. This isn't retried.
Check the URL and the server's certificate. If the API uses a private CA, add a TLS setup for its
host with the CA's certificate. See [Usage — private CAs and client
certificates](usage.md#private-cas-and-client-certificates).

**`... tls: certificate required`** or **`bad certificate`**: the API requires a client certificate
(mTLS), and the connector showed none, or one the API doesn't accept. Check that the host is on the
TLS setup's `_DOMAINS` list and that its client certificate is the one the API expects.

**`... has a TLS setup (...), so requests to it must use https`**: change the URL to `https`.

**`... is an http URL, and the Outbound Connector allows only https unless HTTP_CONNECTOR_ALLOW_HTTP is true`**:
change the URL to `https`. If the API only serves `http`, set `HTTP_CONNECTOR_ALLOW_HTTP=true` on the
Outbound Connector; requests to it, secrets included, are then sent unencrypted.

## A response contains `[REDACTED]`

The API echoed a secret back, and the connector replaced it so it doesn't reach workflow history.
This is intentional.

## Encryption

**The connector waits at startup, logging `Can't use the payload codec yet`**: the codec server
isn't reachable, or refused the request (check `TEMPORAL_CODEC_AUTH`). Fix it and the connector
carries on.

**`The payload codec returned a test payload unchanged`** at startup: payloads reach Temporal
unencrypted. Check `TEMPORAL_CODEC_ENDPOINT` points at your codec server. To check what Temporal
stores, see [Encryption — try it in the demo](encryption.md#try-it-in-the-demo) step 5.

**A worker can't decode payloads with encoding `binary/encrypted`**: it has no codec, or a different
one. Give every worker the same codec and keys as the connector.

**The UI shows `binary/encrypted` payloads**: point the UI at the codec server
(`--ui-codec-endpoint` for the dev server; on Temporal Cloud, the codec server in the UI's
settings).

**`Payload codec failed`** while running: the codec couldn't encode a result or error, so the
attempt fails and is retried, **sending the HTTP request again**, a `POST` included. Keep the codec
server up while the connector runs.

## Logs

The Outbound Connector logs to stderr; set `LOG_LEVEL` and `LOG_FORMAT` as in
[Setup](setup.md#logging). Use `LOG_LEVEL=debug` to chase a problem.

## Relevant documentation

- [Temporal Nexus](https://docs.temporal.io/nexus) — Nexus concepts, endpoints, and security.
- [Temporal dynamic config](https://docs.temporal.io/references/dynamic-configuration) — `activity.enableCallbacks` and other server config values.
- [Temporal SDK envconfig](https://pkg.go.dev/go.temporal.io/sdk/contrib/envconfig) — `TEMPORAL_*` environment variables.
