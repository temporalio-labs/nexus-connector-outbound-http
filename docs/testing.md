# Testing

Running the test workflow end to end, and running the test suites.

**This is a good place to get sample code.** [`testcaller/workflow.go`](../testcaller/workflow.go)
calls the Outbound Connector every way a Go workflow can: `CallerWorkflow` through Nexus directly,
and `DemoWorkflow` with the calling plugin (`httpcaller.Request`), the drop-in `http.Client`
(`httpcaller.NewWorkflowClient` in workflow code; `httpcaller.NewActivityClient` in activities) and Nexus directly. [`testcaller/worker`](../testcaller/worker/main.go) shows a
worker with the calling plugin, and [`testcaller/e2e_test.go`](../testcaller/e2e_test.go) also calls
the drop-in client from activities.

## Test workflow

The test workflows run in the `http-testcaller` namespace and call the Outbound Connector through the Nexus endpoint, the way a real caller would. Complete [Setup](setup.md) first (all three steps).

### 1. Start the test caller's worker

In a new terminal:

```bash
go run ./testcaller/worker
```

### 2. Make a request

```bash
go run ./testcaller/starter
```

This starts `CallerWorkflow` with a GET to GitHub's latest Temporal release,
`https://api.github.com/repos/temporalio/temporal/releases/latest` (allow `api.github.com`), adding
the query parameter `source=temporal-nexus` and the header `X-Demo-Header: nexus-connector-outbound-http`,
which GitHub ignores. It prints the release:

```
2026/10/16 16:35:58 Started workflow http-testcaller-20261016163558
2026/10/16 16:35:59 Response: 200 OK (412 ms)
{"url":"https://api.github.com/repos/temporalio/temporal/releases/...","tag_name":"v1...", ...}
```

A failed request prints whether it was retried and the HTTP status from its detail (0 when there was no response), such as `Request failed (not retried, status 404): https://api.github.com/repos/temporalio/no-such-repo/releases/latest returned status 404`.

Starter flags choose a different request:

| Flag | Default | Meaning |
|---|---|---|
| `-url` | `https://api.github.com/repos/temporalio/temporal/releases/latest` | URL to request |
| `-method` | `GET` | HTTP method |
| `-body` | (none) | Request body |
| `-timeout` | (none) | Nexus operation timeout, e.g. `10m`; the Outbound Connector retries until shortly before it. |
| `-demo` | `false` | Run `DemoWorkflow` instead: GET `-url` three ways and print what each got. |

```bash
go run ./testcaller/starter -demo   # the calling plugin, the drop-in http.Client, Nexus directly
# A POST, to an API you have allowed; api.example.com only stands in for it.
go run ./testcaller/starter -url https://api.example.com/items -method POST -body '{"name":"widget"}'
```

You can also start the workflow directly from the CLI. Its inputs are a `RequestInput` as JSON and the Nexus operation timeout in nanoseconds (0 for none):

```bash
temporal workflow start \
  --namespace http-testcaller \
  --task-queue http-testcaller \
  --type CallerWorkflow \
  --workflow-id my-request \
  --input '{"url":"https://api.github.com/repos/temporalio/temporal/releases/latest","headers":{"Accept":"application/vnd.github+json"}}' \
  --input 0

temporal workflow result --namespace http-testcaller --workflow-id my-request
```

### 3. See each kind of failure

| Command | What happens |
|---|---|
| `go run ./testcaller/starter -url https://api.github.com/repos/temporalio/no-such-repo/releases/latest` | Fails at once, not retried, with status 404. |
| `go run ./testcaller/starter -url ftp://example.com` | Fails at once, not retried, with status 0: a `BAD_REQUEST` handler error. No activity is started. |

Retried failures need a server that answers `503` or `429` on demand, so the [test
suites](#test-suites) cover them against local servers: a `503` retried with backoff until shortly
before the caller's timeout (end to end), and a `429` held back for the rate-limit window. Pass `-timeout`
(such as `-timeout 10m`) when trying a failing URL yourself, or it retries for up to 25 hours.

While a request is being retried you can inspect it as a standalone activity in the Outbound Connector's namespace (its `TEMPORAL_NAMESPACE`, `connectors` in [Setup](setup.md)):

```bash
temporal activity list --namespace connectors
temporal activity describe --namespace connectors --activity-id <activity ID from the list>
```

`describe` shows the attempt number, the last failure with whether it is retryable and its HTTP response, and when the next attempt is scheduled.

## Run it encrypted

To run the same test workflow with every payload encrypted, see
[Encryption: try it in the demo](encryption.md#try-it-in-the-demo).

## Test suites

```bash
make test                                                    # all tests with the race detector
go test -short ./...                                         # unit tests only: skips every test that starts a dev server
make ci                                                      # vet, workflowcheck, lint, and tests (as CI does)
go test ./httpconnector -run TestRequest_429CachesKey -v # single test
```

The integration tests start a dev server with the `temporal` CLI and use local `httptest` servers in place of real APIs. They need `temporal` on your `PATH` and are skipped without it, or with `-short`.
