# Build a typed connector

The connector's operation, `HTTPService.request`, is generic: each caller sets the URL, the headers
and which key to use. For an API that many workflows call, you can build a typed connector on
it instead, with an operation such as `getLatestRelease(owner, repo) → release`:

- Callers make a typed call and never see a URL or an API key.
- They can make only the calls you expose.
- The typed connector keeps the HTTP connector's handling (retries, rate limiting, timeouts, secrets, the allowed
  domains) and its settings.
- It can change the default error handling, for an API whose status codes don't say what the
  connector assumes.

A typed connector is its own worker with its own Nexus service, using the connector's Go package,
`httpconnector`, in-process. [examples/github](../examples/github/github.go) is a complete one for
GitHub's REST API, getting a repository's latest release, with an end-to-end test against a local
fake of it (`go test ./examples/github`, which needs the `temporal` CLI). This page walks through it.

## Steps

1. **Define the service** callers use: its name, the operation, its input and output, and any error
   types callers check ([service.go](../examples/github/service.go)). The example writes these by
   hand to stay small; a real typed connector would generate them from a contract, as this connector's
   [typed clients](../clients/README.md) are generated from its own.

2. **Make it a connector**, so it has all the connector's settings and runs as the connector does
   ([github.go](../examples/github/github.go)): an `OutboundProgram` with the HTTP connector's
   `Sections`, whose connector embeds the `*httpconnector.HTTPActivities` that holds the rate-limit
   cache and builds it in `ConfigureConnector`:

   ```go
   var OutboundProgram = runner.OutboundProgram{
       Program:      runner.Program{Settings: httpconnector.Sections, VerifyConfigurationValues: connector.VerifyConfigurationValues},
       NewConnector: func() runner.OutboundConnector { return &Activities{baseURL: apiURL} },
       EndpointName: "github-endpoint",
   }

   func (a *Activities) ConfigureConnector(vals *settings.Values, env settings.Env) error {
       a.HTTPActivities = httpconnector.New(httpconnector.ConfigFrom(vals), env)
       a.useToken = settings.Get(env, tokenVar) != ""
       return nil
   }
   ```

   [worker/main.go](../examples/github/worker/main.go) runs it: `runner.RunOutboundConnector(github.OutboundProgram)`.

3. **Register the operation.** Its `RegisterNexusOperationHandlers` serves your service in place of
   `HTTPService`. Its operation starts an activity, as the connector's own does: `ScheduleToClose`
   makes it retry until shortly before the caller's timeout, and `ActivityOptions` gives it the
   connector's attempt timeout and retry policy.

   ```go
   total, err := a.ScheduleToClose(opts.Header.Get(nexus.HeaderOperationTimeout))
   // a BAD_REQUEST handler error if err != nil
   return temporalnexus.StartActivity(ctx, nc, a.ActivityOptions("github-"+opts.RequestID, total), a.GetLatestRelease, in)
   ```

4. **Write the activity.** It builds the request and calls `Request`. A token is optional for
   GitHub, and a request naming an unset secret fails, so the request names the token's secret
   variable (never the token) only when `ConfigureConnector` found it set:

   ```go
   headers := map[string]string{"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
   if a.useToken {
       headers["Authorization"] = "HTTP_CONNECTOR_SECRET_GITHUB" // sent as Bearer <token>
   }
   req := httpapi.RequestInput{
       URL:     fmt.Sprintf("%s/repos/%s/%s/releases/latest", a.baseURL, url.PathEscape(in.Owner), url.PathEscape(in.Repo)),
       Headers: &httpapi.RequestInputHeaders{AdditionalProperties: headers},
   }
   resp, err := a.Request(ctx, req)
   ```

   Use `Request` in an activity rather than `Send`: it is `Send` plus heartbeats, so cancelling the
   caller cancels the HTTP request. Return its error unchanged; it says whether and when to retry.

Set up and run the typed connector as you would the connector ([Setup](setup.md)), with its own endpoint and
task queue and `HTTP_CONNECTOR_ALLOWED_DOMAINS=api.github.com`. Without a token GitHub allows 60
requests an hour; for more, set a token as `HTTP_CONNECTOR_SECRET_GITHUB` with
`HTTP_CONNECTOR_SECRET_GITHUB_DOMAINS=api.github.com`. Callers use the service's types:

```go
c := workflow.NewNexusClient("github-endpoint", github.ServiceName)
var r github.Release
err := c.ExecuteOperation(ctx, github.GetLatestRelease, github.ReleaseInput{Owner: "temporalio", Repo: "temporal"},
    workflow.NexusOperationOptions{ScheduleToCloseTimeout: time.Hour}).Get(ctx, &r)
```

## Change the error handling

The connector decides from the status code alone ([Errors](errors.md)), and a non-2xx comes back
as an error whose one detail is the response ([Handling errors](errors.md#handling-errors)). GitHub
answers its rate limit with a `403` and `x-ratelimit-remaining: 0`, which the connector would fail
for good, and a missing repository or release with a `404`. The activity reads the response from the
error and decides:

```go
var appErr *temporal.ApplicationError
var out httpapi.RequestOutput
if errors.As(err, &appErr) && appErr.Details(&out) == nil {
    switch {
    case out.StatusCode == http.StatusNotFound:
        return Release{}, temporal.NewNonRetryableApplicationError(
            fmt.Sprintf("no release found for %s/%s", in.Owner, in.Repo), ReleaseNotFound, nil)
    case rateLimited(out): // a 403 or 429 with x-ratelimit-remaining: 0
        return Release{}, a.ApplyStatus(ctx, req, http.StatusTooManyRequests, untilReset(out))
    }
}
```

- **`ApplyStatus`** treats the response exactly as if the endpoint had sent that status; it is what
  `Send` does with every response. A `429` marks the request's rate-limit key, so every call on this
  worker with that key waits without being sent, for the window or the response's shorter
  `Retry-After` (`untilReset` sets it from GitHub's `x-ratelimit-reset`); any other status is retried
  or not as [Errors](errors.md) lists. The message says both:
  `... returned status 403, treated as 429`. Return the error unchanged: it carries the retry delay.
  `ApplyStatus` also handles an API that answers `200` with an error in the body: call it with the
  status the body means.
- **Your own error**, for an outcome callers should handle: a non-retryable `ApplicationError` with a
  `Type`, which callers check. The connector's errors use `httpcaller.ErrorType*` names; use a
  distinct name so callers can tell them apart.

  ```go
  var appErr *temporal.ApplicationError
  if errors.As(err, &appErr) && appErr.Type() == github.ReleaseNotFound {
      // no such repository, or no release
  }
  ```

## In-process only

The rate-limit cache is in memory, in each process. `ApplyStatus` works because the typed connector
uses the HTTP connector in its own process; one that called the Outbound Connector through its Nexus
endpoint couldn't mark the connector's cache. For the same reason, callers of the Outbound
Connector's generic endpoint, from any namespace, don't share the typed connector's cache: a `429` one of
them gets doesn't hold back the other's calls.
