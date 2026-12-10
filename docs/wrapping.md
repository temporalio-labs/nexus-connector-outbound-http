# Wrap it for one API

The connector's operation, `HTTPService.request`, is generic: each caller sets the URL, the headers
and which key to use. For an API that many workflows call, you can wrap the connector in a typed
operation instead, such as `getWeatherByZip(zip) → weather`:

- Callers make a typed call and never see a URL or an API key.
- They can make only the calls you expose.
- The wrapper keeps the connector's handling (retries, rate limiting, timeouts, secrets, the allowed
  domains) and its settings.
- It can change the default error handling, for an API that reports errors in the body.

A wrapper is its own worker with its own Nexus service, using the connector's Go package,
`httpconnector`, in-process. [examples/weather](../examples/weather) is a complete one for a made-up
weather API, with an end-to-end test against a fake of it (`go test ./examples/weather`, which needs
the `temporal` CLI). This page walks through it.

## Steps

1. **Define the service** callers use: its name, the operation, its input and output, and any error
   types callers check ([service.go](../examples/weather/service.go)). The example writes these by
   hand to stay small; a real wrapper would generate them from a contract, as this connector's
   [typed clients](../clients/) are generated from its own.

2. **Make it a connector**, so it has all the connector's settings and runs as the connector does
   ([weather.go](../examples/weather/weather.go)). Embed `httpconnector.Connector`, and return your
   own instance from `New`, embedding the `*httpconnector.HTTPActivities` that holds the rate-limit
   cache:

   ```go
   type Connector struct{ httpconnector.Connector }

   func (Connector) New(vals *settings.Values, env settings.Env) (connector.Instance, error) {
       return &Activities{HTTPActivities: httpconnector.New(httpconnector.ConfigFrom(vals), env), baseURL: apiURL}, nil
   }
   ```

   [worker/main.go](../examples/weather/worker/main.go) runs it: `nexushost.Main(weather.Connector{})`.

3. **Register the operation.** The instance's `Register` serves your service in place of
   `HTTPService`. Its operation starts an activity, as the connector's own does: `ScheduleToClose`
   makes it retry until shortly before the caller's timeout, and `ActivityOptions` gives it the
   connector's attempt timeout and retry policy.

   ```go
   total, err := a.ScheduleToClose(opts.Header.Get(nexus.HeaderOperationTimeout))
   // a BAD_REQUEST handler error if err != nil
   return temporalnexus.StartActivity(ctx, nc, a.ActivityOptions("weather-"+opts.RequestID, total), a.GetWeather, in)
   ```

4. **Write the activity.** It builds the request, naming the key's secret variable rather than
   holding the key, and calls `Request`:

   ```go
   resp, err := a.Request(ctx, httpapi.RequestInput{
       URL:         a.baseURL + "/v1/current",
       Headers:     &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"X-Api-Key": "HTTP_CONNECTOR_SECRET_WEATHER"}},
       QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"zip": in.Zip}},
   })
   if err != nil {
       return Weather{}, err
   }
   ```

   Use `Request` in an activity rather than `Send`: it is `Send` plus heartbeats, so cancelling the
   caller cancels the HTTP request. Return its error unchanged; it says whether and when to retry.

Set up and run the wrapper as you would the connector ([Setup](setup.md)), with its own endpoint and
task queue, and the API's key as `HTTP_CONNECTOR_SECRET_WEATHER` with its `_DOMAINS` list. Callers
use the service's types:

```go
c := workflow.NewNexusClient("weather-endpoint", weather.ServiceName)
var w weather.Weather
err := c.ExecuteOperation(ctx, weather.GetWeatherByZip, weather.WeatherInput{Zip: "94107"},
    workflow.NexusOperationOptions{ScheduleToCloseTimeout: time.Hour}).Get(ctx, &w)
```

## Change the error handling

The connector decides from the status code alone ([Errors](errors.md)). The example's API answers
every request with a `200` and puts errors in the body, so the activity decides from the body:

```go
switch body.Error {
case "":
    return body.Weather, nil
case "rate_limited":
    return Weather{}, a.ApplyStatus(ctx, req, http.StatusTooManyRequests, resp)
case "not_found":
    return Weather{}, temporal.NewNonRetryableApplicationError(fmt.Sprintf("no weather for zip %q", in.Zip), ZipNotFound, nil)
default:
    return Weather{}, a.ApplyStatus(ctx, req, http.StatusBadGateway, resp)
}
```

- **`ApplyStatus`** treats the response exactly as if the endpoint had sent that status; it is what
  `Send` does with every response. A `429` marks the request's rate-limit key, so every call on this
  worker with that key waits out the window without being sent; any other status is retried or not
  as [Errors](errors.md) lists. The message says both: `... returned status 200, treated as 429`.
  Return the error unchanged: it carries the retry delay.
- **Your own error**, for an outcome callers should handle: a non-retryable `ApplicationError` with a
  `Type`, which callers check. The connector's own errors have an empty `Type`, so a `Type` is
  always the wrapper's.

  ```go
  var appErr *temporal.ApplicationError
  if errors.As(err, &appErr) && appErr.Type() == weather.ZipNotFound {
      // no such zip code
  }
  ```

To remap a non-2xx instead, read the response from the error `Request` returns (its one detail, as
in [Handling errors](errors.md#handling-errors)) and return your own.

## In-process only

The rate-limit cache is in memory, in each process. `ApplyStatus` works because the wrapper uses
the connector in its own process; a wrapper that called the Outbound Connector through its Nexus
endpoint couldn't mark the connector's cache. For the same reason, callers of the Outbound
Connector's generic endpoint, from any namespace, don't share the wrapper's cache: a `429` one of
them gets doesn't hold back the other's calls.
