# Errors, timeouts, and rate limiting

## Handling errors

The Outbound Connector's errors are ordinary `ApplicationError`s. Each has a `Type` — one of the
`httpcaller.ErrorType*` constants in Go, or the same string in other languages. To handle one:

- **Check whether it is retryable.** A retryable failure, such as a 503 or a network error, has
  already been retried until shortly before your operation's timeout, so you get the last failure.
  A non-retryable one, such as a 404, is a final answer.
- **Read the HTTP response from the error's detail.** Every error carries one detail, a
  `RequestOutput` with the response's `statusCode`, `headers` and `body`. `statusCode` is 0 when no
  response came back: the request was never sent, or failed on the network.

A request the connector refuses outright, such as a host not on the allowed list, fails at once
with a `BAD_REQUEST` handler error whose message says why. Nothing is sent.

### Go

```go
var resp httpapi.RequestOutput
err := c.ExecuteOperation(ctx, httpapi.HTTPService.Request, req, opts).Get(ctx, &resp)
var appErr *temporal.ApplicationError
if errors.As(err, &appErr) {
    var out httpapi.RequestOutput
    _ = appErr.Details(&out) // out.StatusCode, out.Headers, out.Body
    if appErr.NonRetryable() {
        // a final answer, such as a 404
    } else {
        // retried until the operation's timeout ran out; out is the last response
    }
    // appErr.Type() is one of httpcaller.ErrorType* — e.g.:
    switch appErr.Type() {
    case httpcaller.ErrorTypeHTTPError:    // non-2xx; out.StatusCode has the status
    case httpcaller.ErrorTypeRateLimited:  // 429; retried after the window
    case httpcaller.ErrorTypeRequestFailed: // network error or timeout
    }
}
```

### Python

```python
from temporalio.exceptions import ApplicationError, NexusOperationError

try:
    resp = await client.execute_operation(HTTPService.request, req, schedule_to_close_timeout=timedelta(hours=1))
except NexusOperationError as err:
    cause = err.__cause__
    while cause is not None and not isinstance(cause, ApplicationError):
        cause = cause.__cause__  # past a timeout error
    if cause is not None:
        out = cause.details[0]  # the RequestOutput, as a dict: out["statusCode"], out["body"]
        # cause.type is one of "HTTPError", "RateLimited", "RequestFailed", etc.
        if cause.non_retryable:
            ...  # a final answer, such as a 404
```

### TypeScript

```ts
import { ApplicationFailure, NexusOperationFailure } from '@temporalio/common';

try {
  const resp = await client.executeOperation('request', req, { scheduleToCloseTimeout: '1h' });
} catch (err) {
  if (!(err instanceof NexusOperationFailure)) throw err;
  let cause: unknown = err.cause;
  while (cause instanceof Error && !(cause instanceof ApplicationFailure) && 'cause' in cause) {
    cause = cause.cause; // past a HandlerError
  }
  if (cause instanceof ApplicationFailure) {
    const out = cause.details?.[0] as { statusCode: number; body: string }; // the RequestOutput
    // cause.type is one of "HTTPError", "RateLimited", "RequestFailed", etc.
    if (cause.nonRetryable) {
      // a final answer, such as a 404
    }
  }
}
```

## Timeouts

**Always give the operation a timeout.** The connector retries until 10 seconds before it, then
returns the last error. Without one, it keeps retrying for up to 25 hours
(`HTTP_CONNECTOR_MAX_DURATION_MINUTES`).

The timeout must be more than one attempt plus 10 seconds: with the default 60-second attempt
(`HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS`), more than 70 seconds. A shorter one fails at once with
a `BAD_REQUEST` error that says so.

Cancelling the caller's workflow cancels the request. The HTTP server may already have received it.

## Rate limiting

When an API answers **429**, the connector holds back every request with the same method, URL and
API key for a window (`HTTP_CONNECTOR_RATE_LIMIT_MINUTES`, default 5 minutes), or less if the 429's
`Retry-After` asks for less. Held-back requests aren't sent; they retry when the window ends. A
`2xx` clears it.

The rate-limit state is kept in memory, per connector process: a restart clears it, and several
connector processes each track their own.

## Known limitations

- **Responses up to 2 MiB.** The whole response is returned in the operation's result, which must
  fit Temporal's payload limit (2 MiB by default). A `2xx` that is too large fails, not retried.
- **Text bodies only.** Request and response bodies are strings; binary content would need base64
  encoding. A `2xx` whose body isn't text (UTF-8) fails, not retried; another status comes back
  without its body.
- **Pending operations per workflow.** Each request is one Nexus operation of the calling workflow,
  and Temporal allows a workflow 30 pending Nexus operations by default. A workflow that fans out
  more requests than that stalls until some finish.
