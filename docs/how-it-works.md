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
| `httpconnector/` | All connector logic: settings (`settings.go`), the Nexus operation and `Request` activity (`http.go`), building requests and filling in secrets (`request.go`), redaction, errors, the rate limiter, the allow list, secret domains, redirects and timeouts, each in its own file. |
| `httpconnector/httpcaller/` | The calling plugin for callers' workers (`Plugin(endpoint)`, on `nexus-connector-shared/callplugin`), `Endpoint`, and `Request`, the typed call from workflow code. See [Calling it with the plugin](calling-with-plugin.md). |
| `httpconnector/httpclient/` | The drop-in `*http.Client`: `ForWorkflow`, `ForActivity`, `New`. Each request becomes a `RequestInput` and the connector's operation; see [Calling it with the plugin](calling-with-plugin.md). |
| `cmd/outbound/` | The Outbound Connector's process: `nexushost.Main(httpconnector.Connector{})`, which checks settings, connects to Temporal, waits for the payload codec, and runs a worker on `NEXUS_TASK_QUEUE`. |
| `configui/` | The setup page (`make configui`); not part of the Outbound Connector. `configui/gendocs` writes `docs/setup.md`'s tables (`make docs`). |
| `generated/httpapi/` | Go types for the contract, generated from `http.nexusrpc.yaml` with [nexgen](https://github.com/temporalio/nexgen). Do not edit directly. |
| `version/` | `Version`, the release version; the release workflows tag a release `v<Version>` (see [Releasing](../RELEASING.md)). |
| `testcaller/` | Test only: `CallerWorkflow` (Nexus directly), `DemoWorkflow` (the three ways), their worker (`worker/`, with the calling plugin), a starter (`starter/`), and the end-to-end tests. |
| `nexus-connector-shared/` | Code every Go connector shares: settings, the Temporal client, [encryption](encryption.md), startup, logging, the setup page and more. See its [README](../nexus-connector-shared/README.md). |

At the top level, `http.nexusrpc.yaml` is the contract and `endpoint-description.md` is the endpoint description shown in the Temporal UI.

## Path of a request

1. **Registration.** `nexushost.Main` checks every setting, connects to Temporal, creates one `HTTPActivities` (which owns the rate-limit cache), and registers the `HTTPService` Nexus service and the `Request` activity on a worker on `NEXUS_TASK_QUEUE`.

2. **Decoding.** The generated `UnmarshalJSON` decodes the caller's `RequestInput`, rejecting anything the contract does not allow.

3. **The operation starts an activity.** The `request` operation sends nothing. It builds the request, checks the host against the allow list and each named secret's `_DOMAINS` list, and works out how long the call may take from the caller's timeout. Any failure returns a `BAD_REQUEST` handler error. Otherwise it starts `Request` as a standalone activity with ID `http-<Nexus request ID>` (so a retried Nexus start reaches the same activity), and returns.

4. **Each attempt.** `Request` runs `Send` once, heartbeating so it learns of cancellation. `Send` builds the request (filling in secrets), checks the host again, checks the rate-limit cache, sends it with the attempt's timeout and the redirect policy, reads up to 2 MiB of body, and redacts secrets from the response. A 2xx is the result; anything else becomes an error that says whether and when to retry, with the response as its detail.

5. **Retries.** The activity has no retry loop; the server retries it. Retryable errors and attempt timeouts wait the retry policy's backoff: 5 s, then three times longer each attempt, at most 5 minutes apart. Rate-limited errors set their own delay with `NextRetryDelay` (`rateLimitedError` in `errors.go`): the rest of the window, or a 429's `Retry-After` if shorter. The policy counts every attempt, so a retryable error after a few rate-limited attempts waits the full 5 minutes.

6. **Completion.** When the activity succeeds or fails permanently, the server completes the caller's Nexus operation through the completion callback.

## Changing the contract

Edit `http.nexusrpc.yaml`, then run `make generate` and commit the regenerated `generated/httpapi`. CI fails if the generated code is out of date.

```bash
make generate
```

The service's and operation's `fqn` values are the names callers use on the wire (`HTTPService` and `request`). Keep them: without them, nexgen would derive `Request` and existing callers would stop working.

## APIs that don't follow the standard

The Outbound Connector decides what to do from the HTTP status code alone. Most APIs follow the standard (a 429 is a rate limit, a 503 is worth retrying, a 404 is not), but some answer `200 OK` and put the real outcome — an error or a rate limit — in the body.

A connector for such an API, or any API-specific wrapper, is a thin shell that uses the HTTP connector's code as a library. The shell has its own Nexus service and operation, its activities call `Send` (or `Request`, which also heartbeats and reports cancellation) as a function inside their own activity (not a cross-service Nexus hop), and after each response they inspect the body:

```go
resp, err := a.Send(ctx, req)
if err == nil && bodySaysRateLimited(resp) {
    return nil, a.ApplyStatus(ctx, req, http.StatusTooManyRequests, resp)
}
```

`ApplyStatus` is what `Send` itself does with every response, and works in any context: it marks or clears the rate-limit key, sets the retry delay, and returns the error. So the remapped response is handled exactly as if the endpoint had sent that status. The error message says both (`returned status 200, treated as 429`). The returned error must be returned from the activity unchanged — it carries the retry delay.

Everything a shell needs is exported: `New` (creates the activities and rate-limit cache), `Send`, `Request`, `ApplyStatus`, `Validate`, `CheckDomain`, `ScheduleToClose`, and `ActivityOptions`.

This approach works only for in-process callers. A workflow calling this Outbound Connector's Nexus operation from another namespace cannot reach the Outbound Connector's internal rate-limit cache.
