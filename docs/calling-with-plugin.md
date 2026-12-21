# Calling it with the plugin

From Go workflows and activities, the easiest way to call the Outbound Connector is the **calling
plugin**: a Temporal worker plugin, added to *your* worker, that holds the Nexus endpoint. Your code
then calls the connector without naming the endpoint, with a typed helper or with an ordinary
`*http.Client`.

The plugin runs nothing of the connector itself; it only saves you naming the endpoint on every
call, and adds the drop-in `http.Client`. From other languages, see
[Calling it through Nexus](calling-nexus.md).

## Add the plugin

```go
import "github.com/temporalio/nexus-connector-outbound-http/httpclient/outbound/httpcaller"

w := worker.New(c, "my-queue", worker.Options{
    Plugins: []worker.Plugin{httpcaller.Plugin("http-endpoint")}, // the Nexus endpoint's name
})
```

Add it to `worker.Options.Plugins`, not `client.Options.Plugins`. Your namespace must be allowed to
call the endpoint.

## From a workflow: `httpcaller.Request`

```go
resp, err := httpcaller.Request(ctx, httpapi.RequestInput{
    URL:     "https://api.example.com/items",
    Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{
        "Authorization": "HTTP_CONNECTOR_SECRET_ITEMS", // sent as Bearer <key>
    }},
}, workflow.NexusOperationOptions{
    ScheduleToCloseTimeout: time.Hour, // the Outbound Connector retries until 10 seconds before this
})
```

The input and output are described in [Usage](usage.md#options), and errors in [Errors](errors.md).

## The drop-in `http.Client`

`httpcaller.NewWorkflowClient` and `httpcaller.NewActivityClient` each return a standard `*http.Client` whose requests go through the Outbound Connector, for code written for `net/http`, such as a vendor SDK.

| Your code runs in | Get the client with |
|---|---|
| Workflow code | `httpcaller.NewWorkflowClient(ctx)` |
| An activity | `httpcaller.NewActivityClient(ctx)` |

`NewWorkflowClient` records each request in the workflow's history as a Nexus operation, so replay gets the recorded response instead of sending the request again. `NewActivityClient` uses the activity's Temporal client as a standalone Nexus operation, giving each request an ID from the workflow run, the activity and the request itself, so a retried activity rejoins an operation that got through instead of sending it again.

In a workflow:

```go
hc := httpcaller.NewWorkflowClient(ctx)
resp, err := hc.Get("https://api.example.com/items")
if err != nil {
    return err // no usable response: a host not allowed, a network error, a request refused
}
defer resp.Body.Close()
if resp.StatusCode == http.StatusNotFound {
    // a final non-2xx is a normal response, as with any http.Client
}
```

In an activity, handing it to a vendor SDK:

```go
func LatestRelease(ctx context.Context, owner, repo string) (string, error) {
    gh, err := github.NewClient( // github.com/google/go-github
        github.WithHTTPClient(httpcaller.NewActivityClient(ctx)),
        github.WithAuthToken("HTTP_CONNECTOR_SECRET_GITHUB"), // the variable's name, not the token
    )
    if err != nil {
        return "", err
    }
    release, _, err := gh.Repositories.GetLatestRelease(ctx, owner, repo)
    if err != nil {
        return "", httpcaller.ActivityError(err) // keeps a non-retryable error non-retryable
    }
    return release.GetTagName(), nil
}
```

An `Authorization` header that doesn't name a secret fails before anything is sent, since the
credential would be stored in workflow history. For basic auth, use
`SetBasicAuth(user, "HTTP_CONNECTOR_SECRET_X")`.

### Things to know

- **Workflow client**: no `http.Client.Timeout` or context deadline; use one client per coroutine
  (sharing panics); a request too large once encoded (2 MiB) fails before anything starts. Vendor
  SDKs that sleep or start goroutines belong in an activity. If `workflowcheck` flags a call to the
  client, mark it `//workflowcheck:ignore`: the calls are replay-safe.
- **Activity client**: return `httpcaller.ActivityError(err)`, not `err`: `net/http` wraps every
  error, so Temporal would otherwise retry even a refused request. The activity's start-to-close
  timeout must be at least one connector attempt plus 10 seconds (70 seconds by default). Needs
  standalone Nexus operations enabled on the server (`nexusoperation.enableStandalone=true`). The
  client doesn't heartbeat.
- Both block until the connector finishes, retries included. A final HTTP failure, such as a `404`,
  comes back as a normal `*http.Response`, as `http.Client` returns non-2xx statuses. A failure with
  no usable response is an error.

The connector follows redirects itself (`HTTP_CONNECTOR_ALLOW_REDIRECTS`), so a 3xx comes back as
it is unless you set your own `CheckRedirect`.

## Encryption

Encryption works end to end when your workers and the Outbound Connector use the same codec and
keys ([Encryption](encryption.md)). `httpcaller.Request`, `NewWorkflowClient` and `NewActivityClient` use your worker's own data
converter.

## A working example

[`test/nexuscaller/workflow.go`](../test/nexuscaller/workflow.go)'s `DemoWorkflow` makes one request with
`httpcaller.Request`, one with `httpcaller.NewWorkflowClient`, and one through Nexus directly. Run it
with `go run ./test/nexuscaller/starter -demo` (see [Testing](testing.md)).
[`test/nexuscaller/e2e_test.go`](../test/nexuscaller/e2e_test.go) calls `httpcaller.NewActivityClient` from activities.
