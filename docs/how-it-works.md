# How it works

## Architecture

```
 namespace: http-testcaller              namespace: connectors
┌─────────────────────────┐   Nexus    ┌────────────────────────────────────┐
│ CallerWorkflow          │──────────▶ │ HTTPService.request                │
│  ExecuteOperation(      │ http-      │   └─ starts standalone activity    │
│   Request,              │ endpoint   │      Request ───▶ HTTP request     │
│   RequestInput)         │ ◀───────── │      (retries, rate-limit backoff) │
│  → RequestOutput        │ completion └────────────────────────────────────┘
└─────────────────────────┘  callback
```

There is no workflow on the Outbound Connector's side. The Nexus operation validates the request, then starts a **standalone activity** (`Request`) with `temporalnexus.StartActivity`. The server retries the activity on failure. When the activity finishes (success or permanent failure), the server completes the caller's Nexus operation through a completion callback (`activity.enableCallbacks`).

## Guarantees and limits

- **Credentials** live only in the Outbound Connector's environment (`HTTP_CONNECTOR_SECRET_*`); a request names a secret, never carries it, and it is sent only to the hosts its `_DOMAINS` list allows. See [Usage — API keys and secrets](usage.md#api-keys-and-secrets).
- **Encryption**: with a payload codec set, every payload and error reaches Temporal encrypted. See [Encryption](encryption.md).
- **Delivery is at least once.** An attempt that times out, or whose worker stops, after the request was sent is retried, so a request (a `POST` too) can be sent twice. Retried: 408, 409, 420, 421, 423, 424, 425, 5xx except 501, 505 and 511, network errors and timeouts; 429 after the rate-limit window. Every other status is final. See [Errors](errors.md).
- **Cancellation**: cancelling the caller's workflow cancels the activity; `Request` learns of it from its heartbeats, within about 30 seconds. See [Errors — timeouts](errors.md#timeouts).
- **Response size**: a body over 2 MiB isn't read, and the result must fit Temporal's payload limit once encoded (2 MiB less 64 KiB). See [Errors — known limitations](errors.md#known-limitations).

## Packages

| Package | Contents |
|---|---|
| `config/` | Every environment variable the connector reads (`settings.go`, `names.go`), with the parsing of its domain lists, secrets and TLS setups, and `Config`. |
| `httpclient/` | The request code: `Send` makes one request; building it and filling in secrets (`request.go`), redaction, errors, the rate limiter, the allow list, secret domains, redirects, TLS and timeouts, each in its own file. |
| `httpclient/outbound/` | The Outbound Connector: the Nexus operation and the `Request` activity (`outbound.go`), the steps the shared runner takes to run it (`runnersteps.go`: `Connector`, its settings and the setup page's test fields, and the methods `ConfigureConnector`, `WaitUntilExternalSystemIsReachable`, `RegisterNexusOperationHandlers`, `ReleaseResources`), and the setup page's `RunSetupPageTest` (`setuppage.go`). |
| `httpclient/outbound/httpcaller/` | The calling plugin for callers' workers (`Plugin(endpoint)`, on `nexus-connector-shared/callplugin`), `Endpoint`, `Request`, `NewWorkflowClient` and `NewActivityClient` (the drop-in `*http.Client`). See [Calling it with the plugin](calling-with-plugin.md). |
| `cmd/outbound/` | The Outbound Connector's process: `runner.RunOutboundConnector(outbound.Connector)`, which checks settings, writes the startup log, connects to Temporal, checks the payload codec, and runs a worker on `NEXUS_TASK_QUEUE`. |
| `cmd/configui/` | The setup page (`make configui`); not part of the Outbound Connector. `cmd/gendocs` writes `docs/setup.md`'s tables (`make docs`). |
| `clients/` | The contract, `http.nexusrpc.yaml`, and the [typed clients](../clients/README.md) generated from it with [nexgen](https://github.com/temporalio/nexgen); the connector uses the Go one, `clients/go/httpapi`. Do not edit the generated code. |
| `version/` | `Version`, the release version; the release workflows tag a release `v<Version>` (see [Releasing](../RELEASING.md)). |
| `test/nexuscaller/` | Test only: `CallerWorkflow` (Nexus directly), `DemoWorkflow` (the three ways), their worker (`worker/`, with the calling plugin), a starter (`starter/`), and the end-to-end tests. |
| `examples/github/` | A typed connector for one API: the `GitHubService` Nexus service over `httpclient/outbound`, calling GitHub's REST API, its worker and end-to-end test. See [Typed connector](typed-connector.md). |
| `nexus-connector-shared/` | Code every Go connector shares: settings, the Temporal client, [encryption](encryption.md), startup, logging, the setup page and more. See its [README](../nexus-connector-shared/README.md). |

At the top level, `endpoint-description.md` is the endpoint description shown in the Temporal UI.

## Path of a request

1. **Registration.** The runner checks every setting, connects to Temporal, has `ConfigureConnector` create one `outbound.Activities` (whose `httpclient.Client` owns the rate-limit cache), and registers the `HTTPService` Nexus service and the `Request` activity on a worker on `NEXUS_TASK_QUEUE`.

2. **Decoding.** The generated `UnmarshalJSON` decodes the caller's `RequestInput`, rejecting anything the contract does not allow.

3. **The operation starts an activity.** The `request` operation sends nothing. It builds the request, checks the host against the allow list and each named secret's `_DOMAINS` list, and works out how long the call may take from the caller's timeout. Any failure returns a `BAD_REQUEST` handler error. Otherwise it starts `Request` as a standalone activity with ID `http-<Nexus request ID>` (so a retried Nexus start reaches the same activity), and returns.

4. **Each attempt.** `Request` runs `Send` once, heartbeating so it learns of cancellation. `Send` builds the request (filling in secrets), checks the host again, checks the rate-limit cache, sends it with the attempt's timeout and the redirect policy, reads up to 2 MiB of body, and redacts secrets from the response. A 2xx is the result; anything else becomes an error that says whether and when to retry, with the response as its detail.

5. **Retries.** The activity has no retry loop; the server retries it. Retryable errors and attempt timeouts wait the retry policy's backoff: 5 s, then three times longer each attempt, at most 5 minutes apart. Rate-limited errors set their own delay with `NextRetryDelay` (`rateLimitedError` in `errors.go`): the rest of the window, or a 429's `Retry-After` if shorter. The policy counts every attempt, so a retryable error after a few rate-limited attempts waits the full 5 minutes.

6. **Completion.** When the activity succeeds or fails permanently, the server completes the caller's Nexus operation through the completion callback.

## Changing the contract

Edit `clients/http.nexusrpc.yaml`, then run `make generate` and commit the regenerated clients in `clients/`. CI fails if the generated code is out of date.

```bash
make generate
```

The service's and operation's `fqn` values are the names callers use on the wire (`HTTPService` and `request`). Keep them: without them, nexgen would derive `Request` and existing callers would stop working.
