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
import "github.com/temporalio/nexus-connector-outbound-http/httpconnector/httpcaller"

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

`httpclient` returns an ordinary `*http.Client` that sends every request through the Outbound
Connector, so code written for `net/http`, such as a vendor SDK, uses it unchanged:

```go
import "github.com/temporalio/nexus-connector-outbound-http/httpconnector/httpclient"

hc := httpclient.ForWorkflow(ctx)                     // in workflow code
hc := httpclient.ForActivity(ctx)                     // in an activity
hc := httpclient.New(temporalClient, "http-endpoint") // in any Go program

resp, err := hc.Get("https://api.example.com/items")
if err != nil {
    return httpclient.ActivityError(err) // in an activity: keeps a non-retryable error non-retryable
}
```

A final HTTP failure, such as a `404`, comes back as a normal `*http.Response`, as `http.Client`
returns non-2xx statuses. A failure with no usable response, such as a host not allowed or a
network error, is an error.

In an activity, return `httpclient.ActivityError(err)`, not `err`: `net/http` wraps every error,
so otherwise Temporal would retry even a request the connector refused.

### API keys

Set the API key to the **name** of an `HTTP_CONNECTOR_SECRET_*` variable, and the connector puts
the key in its place ([API keys and secrets](usage.md#api-keys-and-secrets)):

```go
func LatestRelease(ctx context.Context, owner, repo string) (string, error) {
    gh, err := github.NewClient( // github.com/google/go-github
        github.WithHTTPClient(httpclient.ForActivity(ctx)),
        github.WithAuthToken("HTTP_CONNECTOR_SECRET_GITHUB"), // the variable's name, not the token
    )
    if err != nil {
        return "", err
    }
    release, _, err := gh.Repositories.GetLatestRelease(ctx, owner, repo)
    if err != nil {
        return "", httpclient.ActivityError(err)
    }
    return release.GetTagName(), nil
}
```

An `Authorization` header that doesn't name a secret fails before anything is sent, since the
credential would be stored in workflow history. For basic auth, use
`SetBasicAuth(user, "HTTP_CONNECTOR_SECRET_X")`.

### Things to know, by form

- **Workflow:** don't set `http.Client.Timeout` or a deadline on the request's context; they are
  ignored. For a timeout, use `httpcaller.Request` with options. Vendor SDKs that sleep or start
  goroutines aren't safe in workflow code: run them in an activity with `ForActivity`. In a
  `workflow.Go` coroutine, make the client with that coroutine's own `ctx`; one client shared
  between coroutines panics.
- **Activity:** the activity waits for the result, so its start-to-close timeout must cover the
  call and the connector's retries, and be more than one connector attempt plus 10 seconds (70
  seconds by default). Pass the activity's context to the request
  (`http.NewRequestWithContext(ctx, ...)`). A retried activity doesn't send a request again if an
  earlier attempt's request got through.
- **Activity and any program:** a request whose context has no deadline, such as `hc.Get(url)`, can
  retry for up to 25 hours; use `http.NewRequestWithContext` with a deadline. These forms need
  standalone Nexus operations enabled on the server: on a dev server,
  `--dynamic-config-value nexusoperation.enableStandalone=true`.

The connector follows redirects itself (`HTTP_CONNECTOR_ALLOW_REDIRECTS`), so a 3xx comes back as
it is unless you set your own `CheckRedirect`.

## Encryption

Encryption works end to end when your workers and the Outbound Connector use the same codec and
keys ([Encryption](encryption.md)). `httpcaller.Request`, `ForWorkflow` and `ForActivity` use your
worker's own data converter; `New(client, endpoint)` uses the client you pass, so that client needs
the codec.

## A working example

[`testcaller/workflow.go`](../testcaller/workflow.go)'s `DemoWorkflow` makes one request with
`httpcaller.Request`, one with the drop-in client and one through Nexus directly. Run it with
`go run ./testcaller/starter -demo` (see [Testing](testing.md)).
[`testcaller/e2e_test.go`](../testcaller/e2e_test.go) also calls `ForActivity` from an activity and
`New` from plain Go.
