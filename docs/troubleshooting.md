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
  endpoint targets. Its startup log's `Starting worker on namespace ..., task queue ...` line shows
  both.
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
Check the URL and the server's certificate.

## A response contains `[REDACTED]`

The API echoed a secret back, and the connector replaced it so it doesn't reach workflow history.
This is intentional.

## Relevant documentation

- [Temporal Nexus](https://docs.temporal.io/nexus) — Nexus concepts, endpoints, and security.
- [Temporal dynamic config](https://docs.temporal.io/references/dynamic-configuration) — `activity.enableCallbacks` and other server config values.
- [Temporal SDK envconfig](https://pkg.go.dev/go.temporal.io/sdk/contrib/envconfig) — `TEMPORAL_*` environment variables.
