// Package httpcaller is the HTTP connector's calling plugin, for the workers that call the
// connector: it holds the Nexus endpoint that reaches HTTPService, so workflows call it in one line
// without naming the endpoint.
//
//	w := worker.New(c, "my-queue", worker.Options{
//		Plugins: []worker.Plugin{httpcaller.Plugin("http-endpoint")},
//	})
//
//	// in a workflow on that worker:
//	resp, err := httpcaller.Request(ctx, httpapi.RequestInput{URL: "https://api.example.com/items"},
//		workflow.NexusOperationOptions{ScheduleToCloseTimeout: time.Hour})
//
// For code written for an *http.Client, such as a vendor SDK, NewWorkflowClient (in workflow code)
// and NewActivityClient (in an activity) return a standard *http.Client whose requests go the same
// way. The plugin doesn't touch the worker's data converter or codec: to encrypt, give the
// caller's client the same codec as the Outbound Connector (docs/encryption.md).
//
// Add it to worker.Options.Plugins, not client.Options.Plugins: on the client it would apply to
// every worker made from that client.
//
// # The drop-in http.Client
//
// What both clients do with a request:
//
//   - A request body that isn't text (UTF-8) fails before anything starts: the contract's body is a
//     string.
//   - An Authorization header must name a secret: it holds the name of an HTTP_CONNECTOR_SECRET_*
//     variable on the Outbound Connector, which puts the key in its place, as in
//     "Bearer HTTP_CONNECTOR_SECRET_GITHUB" or just the name (sent as Bearer). Any other credential
//     would be stored in workflow history, visible to anyone who can read it, so the request fails
//     before anything starts. A basic auth header, as SetBasicAuth makes, is decoded and passed on
//     as "Basic user:NAME", which the Outbound Connector encodes again. A key in a query parameter
//     or another header, such as X-Api-Key, isn't checked: name the secret there too. A query
//     parameter that names a secret is passed as one of the connector's query parameters, where
//     the Outbound Connector fills it in (percent-encoded or not); it may appear only once.
//   - A URL with a user name or password in it fails before anything starts: use SetBasicAuth with
//     a secret's name as the password.
//   - The response comes back once the Outbound Connector has finished, retries included. A final
//     HTTP failure, such as a 404 or a 503 retried until the operation's timeout, is a normal
//     *http.Response, as http.Client returns one; a failure with no usable response (a host not
//     allowed, a network error, a request rejected at start) is an error, and errors.As finds the
//     Outbound Connector's ApplicationError in it.
//     net/http wraps every error from a transport in a *url.Error, and Temporal looks only at the
//     outer error to decide whether an activity is retried, so an activity that returns err as it
//     is retries even a request the client refused as non-retryable: return ActivityError(err).
//   - The Outbound Connector follows redirects (HTTP_CONNECTOR_ALLOW_REDIRECTS), so the client
//     never does: a 3xx is returned as it is. HTTP_CONNECTOR_ALLOW_REDIRECTS governs only the
//     Outbound Connector's own following. A caller that sets its own CheckRedirect makes http.Client
//     follow them instead, one operation per hop: the allowlist and each secret's _DOMAINS list are
//     still checked on every hop, Referer isn't sent, and net/http drops Authorization and Cookie
//     when a hop leaves the original host; other headers, including ones naming a secret, follow.
//   - Bodies are text, at most 2 MiB, and not streamed. The method must be one the contract lists
//     (GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS, upper case), and a req.Host other than the URL's
//     host is refused: the Outbound Connector sends the URL's. Repeated headers are joined with ", "
//     (Cookie with "; ").
//   - The response differs from net/http's in a few ways: Content-Length and ContentLength are the
//     body returned, which secrets may have been redacted from (a HEAD keeps the server's
//     Content-Length, or ContentLength -1 without one); trailers are dropped; and a non-2xx whose
//     body couldn't be returned (over 2 MiB, too large once encoded, or not text) comes back with an
//     empty body and nothing else to show it, the Outbound Connector logging a warning. A 2xx that
//     couldn't be returned is an error instead.
package httpcaller

import (
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/callplugin"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// The type of a failed request's ApplicationError (appErr.Type()), for callers to tell failures
// apart. Whether it is retried is NonRetryable's, not the type's. Callers in other languages match
// the same strings. A typed connector's own types (docs/typed-connector.md) are other names.
const (
	// ErrorTypeInvalidRequest: the request can't be made, so it was never sent, such as a bad URL or
	// a host not on the allowed list. Not retried.
	ErrorTypeInvalidRequest = "InvalidRequest"
	// ErrorTypeRateLimited: the endpoint returned 429, or another request with the same rate-limit
	// key did within the window, so this one wasn't sent. Retried after the window.
	ErrorTypeRateLimited = "RateLimited"
	// ErrorTypeHTTPError: the endpoint answered with a status other than 2xx (or 429), in the
	// detail. Retried or not by status.
	ErrorTypeHTTPError = "HTTPError"
	// ErrorTypeRedirectRefused: a redirect to a host not on the allowed list, to a scheme other than
	// http(s), or to a URL with a user name or password. Not retried.
	ErrorTypeRedirectRefused = "RedirectRefused"
	// ErrorTypeResponseUnusable: the endpoint answered 2xx, but the response can't be returned: its
	// body is over 2 MiB or isn't text, or it is too large once encoded. Not retried: the endpoint
	// received the request.
	ErrorTypeResponseUnusable = "ResponseUnusable"
	// ErrorTypeRequestFailed: no usable answer: a network error, a timeout, a response cut off, more
	// than 10 redirects (retried), or a TLS certificate that doesn't verify (not retried).
	ErrorTypeRequestFailed = "RequestFailed"
)

// Plugin is the calling plugin for the HTTP connector's Nexus endpoint, endpoint, for
// worker.Options.Plugins. It panics if endpoint is empty, the one way it can fail, as
// workflow.NewNexusClient does for a missing endpoint: that is a mistake in the program, found as
// soon as it starts.
func Plugin(endpoint string) worker.Plugin {
	p, err := callplugin.New(httpapi.HTTPService.ServiceName, endpoint)
	if err != nil {
		panic(err) //nolint:forbidigo // Must-style, as workflow.NewNexusClient: an empty endpoint is a bug in the program, found at startup
	}
	return p
}

// Endpoint is the Nexus endpoint the worker's Plugin holds, for workflow code that calls the
// connector some other way. It is an error if the worker has no Plugin.
func Endpoint(ctx workflow.Context) (string, error) {
	return callplugin.Endpoint(ctx, httpapi.HTTPService.ServiceName)
}

// Request sends in through the HTTP connector and returns the response, from workflow code on a
// worker with Plugin. opts are the Nexus operation's options: its ScheduleToCloseTimeout is how
// long the connector keeps retrying (until 10 seconds before it); zero means the connector's
// maximum (25 hours by default).
//
// A failed call returns the NexusOperationError; errors.As finds the ApplicationError inside it,
// whose NonRetryable tells a final failure from one retried until the timeout and whose one detail
// is the RequestOutput (StatusCode 0 when no response was received). See docs/errors.md.
func Request(ctx workflow.Context, in httpapi.RequestInput, opts workflow.NexusOperationOptions) (httpapi.RequestOutput, error) {
	endpoint, err := Endpoint(ctx)
	if err != nil {
		return httpapi.RequestOutput{}, err
	}
	var out httpapi.RequestOutput
	err = workflow.NewNexusClient(endpoint, httpapi.HTTPService.ServiceName).
		ExecuteOperation(ctx, httpapi.HTTPService.Request, in, opts).Get(ctx, &out)
	return out, err
}
