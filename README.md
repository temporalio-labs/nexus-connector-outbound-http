<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/NexusConnectorsLogo2Dark.png">
  <img alt="Nexus Connectors" src="docs/images/NexusConnectorsLogo2.png">
</picture>
</p>

# Outbound HTTP Connector

> [!WARNING]
> This project is experimental and may change without notice.
>
> - It may never become a long-term supported Temporal product. It may change drastically, or stop
>   being maintained.
> - There is no extra charge for the connector itself. On Temporal Cloud, the Actions it uses are
>   billed at the standard rate.

## What are Nexus Connectors?

A Nexus connector lets a Temporal workflow work with a system outside Temporal, such as a message
broker, a payment provider, a chat platform, or an HTTP API, without writing that integration
itself. Each connector runs as a Temporal worker and offers its operations through a
[Nexus](https://docs.temporal.io/nexus) endpoint. Because callers reach the connector through Nexus,
it is written once and called from any language Temporal supports, with
[typed clients](clients/README.md) generated from the connector's contract.

Running a connector behind a Nexus endpoint also keeps credentials in one place: the connector
holds the keys, and you decide which namespaces may call which endpoint.

## What is the Outbound HTTP Connector?

**Durable HTTP calls, ready to use.** The Outbound Connector makes HTTP requests for your
workflows. A workflow describes a request (URL, method, headers, body, and which API key to use, by
name) and calls the connector's one Nexus operation, `HTTPService.request`. The connector sends the
request, retries it when retrying can help, and returns the response or the final error.

```
 your namespace                         namespace: connectors
┌──────────────────────┐    Nexus     ┌──────────────────────────────────────┐
│ your workflow        │────────────▶ │ HTTPService.request                  │
│  request(req)        │              │   retries, rate-limit backoff,       │
│  → status, headers,  │ ◀─────────── │   timeouts, secrets ──▶ HTTP request │
│    body              │              └──────────────────────────────────────┘
└──────────────────────┘
```

It handles the things every HTTP integration needs and each team tends to write again:

- **Deciding what to retry.** A 503 or a network error is retried with backoff; a 404 is not.
- **Backing off from rate limits.** After a 429, each connector process holds back requests to
  that endpoint for a while, instead of each caller hammering it.
- **Timeouts.** Retries stop just before the caller's own deadline, so the caller gets the real last
  error rather than a bare timeout.
- **Keeping API keys out of workflow history.** A request names a key; the connector fills it in at
  send time and redacts it from responses.
- **Limiting where requests can go.** You list the hosts it may call, and it uses only https
  unless you allow http.
- **Private CAs and client certificates.** Internal APIs with their own certificate authority, or
  that require a client certificate (mTLS), are set up per host.

## When to use it

Use it when:

- Workflows call third-party or internal HTTP APIs, and you want those calls retried and
  rate-limited correctly without writing that logic for each integration.
- Workflows in several namespaces or languages call the same APIs, and you want one place that
  holds the keys and enforces the rules.
- You want to control who can call what by granting access to a Nexus endpoint rather than handing
  out API keys.

**Why not write an activity that makes HTTP calls myself?** You can, and for a single call that is
often enough. The Outbound Connector is that activity, written once with the details that are easy
to get wrong: which statuses to retry, honoring 429s across callers, stopping retries before
the caller's deadline, and keeping keys out of history and logs. Running it behind a Nexus endpoint
adds what an activity in your own worker can't: other teams, namespaces and languages call the same
connector, the API keys live only on the connector, and access is granted per endpoint. The
trade-off is a Nexus call in front of each request.

It also works for:

- **APIs that report errors inside a `200` response.** The connector decides from the status code,
  so such an API needs a small typed connector that checks the body; see
  [Change the error handling](docs/typed-connector.md#change-the-error-handling).
- **Data that must stay private.** Your requests and responses can be encrypted whenever they
  aren't on your own workers or the connector, including in Temporal. See
  [Encryption](docs/encryption.md).

It is not a fit when a response is larger than 2 MiB, or when you need streaming responses.

## Usable in multiple ways

**Call it directly.** Any workflow can call `HTTPService.request` and set every option itself: URL,
method, headers, query parameters, body, and which key goes where. This is generic, like a `curl`
call: it works for any API, but every caller has to know that API's HTTP details, so it isn't the
nicest experience. From Go there is also a drop-in `*http.Client`, so a vendor SDK can use the
connector unchanged.

**Build a typed connector on it.** The connector is also a Go library (`httpclient/outbound`). A typed
connector for one API built on it keeps all of its handling (retries, rate limiting, timeouts,
secrets, the allowlist) and gives callers a typed operation instead, such as
`getLatestRelease(owner, repo) → release` for GitHub's API. Callers never see a URL or a key, and it
exposes only the calls you chose. See [Typed connector](docs/typed-connector.md), which also covers
changing the default error handling.

```
 your namespace                         namespace: connectors
┌──────────────────────┐    Nexus     ┌──────────────────────────────────────┐
│ your workflow        │────────────▶ │ GitHubService.getLatestRelease       │
│  getLatestRelease    │              │   activity: builds the request,      │
│  → release           │ ◀─────────── │   outbound.Request ──▶ GitHub        │
└──────────────────────┘              └──────────────────────────────────────┘
```

## Documentation

**How it works**

- [How it works](docs/how-it-works.md): architecture, the path of a request through the code, and
  changing the contract.

**Setup**

There are a lot of options, because the connector is meant to be flexible and to fit many APIs and
deployments. You can leave most of them at their defaults: getting started takes a namespace, a task
queue, and the list of hosts it may call.

- [Setup](docs/setup.md): start Temporal, create the Nexus endpoint, run the connector, and connect
  to Temporal Cloud.
- There's a setup page that tests your configuration and makes sure everything is set up right: run
  `make configui` and open <http://localhost:8090> (see [Setup page](docs/setup.md#setup-page)).
- At startup the connector checks all its settings. If anything is wrong, it won't start, and it
  tells you what to fix.

**How to call it**

- [As a Nexus operation](docs/calling-nexus.md), from a workflow in any language.
- [Through the Go plugin](docs/calling-with-plugin.md), from Go workflows and activities, including
  the drop-in `http.Client`.
- [Typed clients](clients/README.md): generated callers for Go, Python, TypeScript, Java and C#.
- [Typed connector](docs/typed-connector.md): build a connector for one API on top of this
  one, so callers make typed calls such as `getLatestRelease(owner, repo)` instead of building HTTP requests,
  and change the default error handling if that API needs it.

**Usage and encryption**

- [Usage](docs/usage.md): request options, API keys, redirects, and allowed domains.
- [Errors, timeouts, and rate limiting](docs/errors.md): handling failures.
- [Encryption](docs/encryption.md): keeping your data encrypted in Temporal.
- [Troubleshooting](docs/troubleshooting.md): common problems and fixes.

**Testing**

- [Testing](docs/testing.md): run the test workflow and the test suites. The test workflow is a good
  place to get sample code for calling the connector.

**For maintainers**

- [Releasing](RELEASING.md): how to release a new version.

AI agents: see [AGENTS.md](AGENTS.md) for how to set up, run, call, and change this connector.

## License

MIT License, please see [LICENSE](LICENSE) for details.
