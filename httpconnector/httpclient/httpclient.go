// Package httpclient is a drop-in http.Client that sends every request through the HTTP
// connector's Nexus operation, which makes it from the Outbound Connector and retries it there.
// Code written for an *http.Client, such as a vendor SDK, uses it unchanged:
//
//	hc := httpclient.ForWorkflow(ctx)                     // in workflow code: ctx is the workflow.Context
//	hc := httpclient.ForActivity(ctx)                     // in an activity: ctx is its context.Context
//	hc := httpclient.New(temporalClient, "http-endpoint") // in any Go program
//
//	resp, err := hc.Get("https://api.example.com/items")
//	if err != nil {
//		return httpclient.ActivityError(err) // in an activity: keeps a refusal non-retryable
//	}
//
// ForWorkflow and ForActivity read the endpoint from the worker's calling plugin
// (httpcaller.Plugin). They use the worker's own data converter, and New the given client's, so
// payloads are encrypted with whatever codec those already have; give the Outbound Connector the
// same one (docs/encryption.md).
//
// What every form does with a request:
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
//
// Caveats, by form:
//
//   - Workflow: don't set http.Client.Timeout or a deadline on the request's context: Go then uses
//     real timers, which aren't replay-safe, and the operation ignores them anyway. The operation has
//     no timeout of its own, so the Outbound Connector's maximum applies
//     (HTTP_CONNECTOR_MAX_DURATION_MINUTES, 25 hours by default); for a shorter one call
//     httpcaller.Request with options. Vendor SDKs that sleep or start goroutines (many retry with
//     time.Sleep) aren't safe in workflow code: run them in an activity with ForActivity. A client
//     works only in the coroutine whose workflow.Context made it: in a workflow.Go coroutine, call
//     ForWorkflow with that coroutine's ctx. Sharing one panics, saying so. The request, once
//     encoded, must fit Temporal's payload limit (2 MiB): a larger one fails before anything starts,
//     rather than failing the workflow task over and over.
//   - Activity: the activity waits for the result, so its start-to-close timeout must cover the
//     call, including the Outbound Connector's retries, and be at least one Outbound Connector
//     attempt plus 10 seconds (70 seconds by default). Its requests may be made in any order, from
//     any goroutines: each is matched to its own operation by its content (see activityIDs). Two
//     identical requests in one attempt are told apart by count, so goroutines making the same
//     request may, on a retry, get each other's responses (to the same request). An activity ID the workflow reuses
//     (once the earlier activity closed) starts new operations.
//   - Activity and any program: they start standalone Nexus operations, which the Temporal server
//     must have enabled (nexusoperation.enableStandalone on a dev server). Without a deadline on the
//     request's context, such as hc.Get makes, New's operation may run until the Outbound
//     Connector's maximum (25 hours by default) with nothing to cancel it; ForActivity's lasts until
//     the activity's schedule-to-close timeout, or the same maximum without one. Use
//     http.NewRequestWithContext with a deadline, or set Client.Timeout.
package httpclient

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/callplugin"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ForWorkflow is the drop-in client for workflow code. Each request is a Nexus operation started
// with the workflow's own Nexus client, so it is recorded in the workflow's history and replay is
// safe. The endpoint is the one the worker's calling plugin holds (httpcaller.Plugin); without the
// plugin, every request fails.
func ForWorkflow(ctx workflow.Context) *http.Client {
	return newClient(&workflowTransport{ctx: ctx})
}

// ForActivity is the drop-in client for an activity, given the activity's context. Each request is
// a standalone Nexus operation, started with the activity's own Temporal client. Its ID comes from
// the workflow run, the activity and the request itself (see activityIDs), so a retried activity
// rejoins the operation its earlier attempt started, or gets the result of one that succeeded,
// instead of sending the request again; a request whose operation failed is sent again. The endpoint is the one
// the worker's calling plugin holds (httpcaller.Plugin).
func ForActivity(ctx context.Context) *http.Client {
	endpoint, err := callplugin.ActivityEndpoint(ctx, httpapi.HTTPService.ServiceName)
	return newClient(&clientTransport{
		c:        activity.GetClient(ctx),
		endpoint: endpoint,
		err:      err,
		nextID:   activityIDs(ctx),
		logger:   activity.GetLogger(ctx),
		activity: ctx,
	})
}

// New is the drop-in client for any Go program: each request is a standalone Nexus operation,
// started with c on the Nexus endpoint endpoint, with a new random ID.
func New(c client.Client, endpoint string) *http.Client {
	return newClient(&clientTransport{
		c:        c,
		endpoint: endpoint,
		nextID:   func(httpapi.RequestInput) string { return "http-" + rand.Text() },
		logger:   log.NewStructuredLogger(slog.Default()),
	})
}

func newClient(t http.RoundTripper) *http.Client {
	return &http.Client{
		Transport: t,
		// The Outbound Connector follows redirects itself, as HTTP_CONNECTOR_ALLOW_REDIRECTS says; a
		// 3xx it returns wasn't to be followed.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// workflowTransport sends requests from workflow code.
type workflowTransport struct {
	ctx workflow.Context
}

// maxInputBytes is the most a request may take once encoded as JSON, the form the workflow's
// Nexus operation input is stored in. As for the connector's results (httpconnector's
// maxResultBytes), the margin below Temporal's 2 MiB payload limit leaves room for the payload's
// metadata and a codec's overhead.
const maxInputBytes = 2<<20 - 64<<10

// wrongCoroutine is the start of the SDK's panic when a coroutine blocks on another coroutine's
// workflow.Context.
const wrongCoroutine = "trying to block on coroutine which is already blocked"

func (t *workflowTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// The transport waits on the workflow.Context ForWorkflow was given, so it works only in that
	// context's coroutine. From another, the SDK panics without naming the client: say what to do.
	// Any other panic goes on as it was.
	defer func() {
		if r := recover(); r != nil {
			if s, ok := r.(string); ok && strings.HasPrefix(s, wrongCoroutine) {
				msg := "httpclient: a ForWorkflow client was used from a coroutine other than the one whose workflow.Context made it; " +
					"call ForWorkflow with each coroutine's own ctx (one client per coroutine). The SDK says: " + s
				panic(msg) //nolint:forbidigo // the SDK's own panic, re-raised naming the client; an error can't be returned once the SDK has panicked
			}
			panic(r) //nolint:forbidigo // any other panic goes on unchanged
		}
	}()
	in, err := toInput(req, workflow.GetLogger(t.ctx))
	if err != nil {
		return nil, err
	}
	// The input travels in the workflow task's commands: a payload over Temporal's limit makes the
	// server reject the workflow task, which is then retried for ever without the workflow code
	// seeing an error. Refuse it here instead.
	if b, err := json.Marshal(in); err == nil && len(b) > maxInputBytes {
		err := temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"%s %s: the request is %d bytes once encoded, more than the %d a Nexus operation's input can hold within Temporal's "+
				"payload size limit (2 MiB); nothing was sent. JSON writes some characters, such as \" and <, as several bytes",
			req.Method, req.URL.Redacted(), len(b), maxInputBytes), "", nil)
		workflow.GetLogger(t.ctx).Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
		return nil, err
	}
	endpoint, err := callplugin.Endpoint(t.ctx, httpapi.HTTPService.ServiceName)
	if err != nil {
		return nil, err
	}
	var out httpapi.RequestOutput
	err = workflow.NewNexusClient(endpoint, httpapi.HTTPService.ServiceName).
		ExecuteOperation(t.ctx, httpapi.HTTPService.Request, in, workflow.NexusOperationOptions{}).Get(t.ctx, &out)
	return result(req, out, err)
}

// clientTransport sends requests as standalone Nexus operations, with a Temporal client.
type clientTransport struct {
	c        client.Client
	endpoint string
	err      error // why there is no endpoint
	nextID   func(httpapi.RequestInput) string
	logger   log.Logger
	activity context.Context // the activity's context, for ForActivity; nil for New
}

// cancelTimeout is how long a request whose context ended waits to cancel its operation.
const cancelTimeout = 10 * time.Second

func (t *clientTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	in, err := toInput(req, t.logger)
	if err != nil {
		return nil, err
	}
	if t.err != nil {
		return nil, t.err
	}
	ctx := req.Context()
	opts := client.StartNexusOperationOptions{
		ID: t.nextID(in),
		// A start with an ID already used attaches to the operation if it is running (conflict
		// policy), or is refused as already started if it closed successfully (reuse policy); then
		// its result is fetched below. Either way a request that got through isn't sent again.
		//
		// An operation that closed without a result (it failed, timed out or was cancelled) may be
		// started again under the same ID. That is what a retried activity needs: rejoining a
		// failed operation would return the same failure on every attempt, and the request would
		// never be sent again, so the activity's retries could never recover.
		IDConflictPolicy: enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
		IDReusePolicy:    enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		Summary:          string(in.MethodOrDefault()) + " " + in.URL,
	}
	if deadline, ok := t.operationDeadline(ctx); ok {
		opts.ScheduleToCloseTimeout = time.Until(deadline)
		if opts.ScheduleToCloseTimeout <= 0 {
			return nil, context.DeadlineExceeded
		}
	}
	nc, err := t.c.NewNexusClient(client.NexusClientOptions{Endpoint: t.endpoint, Service: httpapi.HTTPService.ServiceName})
	if err != nil {
		return nil, err
	}
	h, err := nc.ExecuteOperation(ctx, httpapi.HTTPService.Request, in, opts)
	var started *serviceerror.NexusOperationExecutionAlreadyStarted
	switch {
	case errors.As(err, &started):
		h = t.c.GetNexusOperationHandle(client.GetNexusOperationHandleOptions{OperationID: opts.ID})
	case err != nil:
		return nil, err
	default: // started, or attached to the running operation
	}
	var out httpapi.RequestOutput
	err = h.Get(ctx, &out)
	if ctx.Err() != nil {
		if t.cancelOnContextEnd() {
			cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
			defer cancel()
			if cerr := h.Cancel(cancelCtx, client.CancelNexusOperationOptions{Reason: "the HTTP request's context ended"}); cerr != nil {
				t.logger.Warn("Couldn't cancel the HTTP connector's operation", "operationID", opts.ID, "error", cerr)
			}
		}
		return nil, context.Cause(ctx)
	}
	return result(req, out, err)
}

// operationDeadline is when the operation for a request with context ctx must end, if it must.
//
// For New it is ctx's deadline. For ForActivity it is not the attempt's deadline, which every
// activity context has: an operation that ended with the attempt would be gone when the retry looks
// for it, and the retry would send the request again. It is the activity's own schedule-to-close
// deadline, which covers every attempt, or none (the Outbound Connector's maximum then applies). A
// deadline the caller set on the request's context, earlier than the attempt's, is kept: the caller
// chose it for this request.
func (t *clientTransport) operationDeadline(ctx context.Context) (time.Time, bool) {
	deadline, ok := ctx.Deadline()
	if t.activity == nil {
		return deadline, ok
	}
	return activityOperationDeadline(deadline, ok, activity.GetInfo(t.activity))
}

// activityOperationDeadline is operationDeadline for ForActivity, given the request context's
// deadline (if ok) and the activity's info.
func activityOperationDeadline(deadline time.Time, ok bool, info activity.Info) (time.Time, bool) {
	if ok && deadline.Before(info.Deadline) {
		return deadline, true
	}
	if info.ScheduleToCloseTimeout > 0 {
		return info.ScheduledTime.Add(info.ScheduleToCloseTimeout), true
	}
	return time.Time{}, false
}

// ActivityError is err as an activity should return it: the *temporal.ApplicationError inside it,
// if there is one, else err unchanged (nil for nil).
//
// The client's errors reach the caller wrapped in a *url.Error, as net/http wraps every transport
// error, and Temporal decides whether to retry an activity from the outer error alone: returned as
// it is, a non-retryable error, such as a request the client or the Outbound Connector refused, is
// retried until the activity times out.
func ActivityError(err error) error {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		return appErr
	}
	return err
}

// cancelOnContextEnd reports whether a request whose context ended should cancel its operation.
//
// For New, always: nothing else will wait for it. For ForActivity, only when the request was given
// up for good: when its own context ended while the activity carries on (the caller cancelled it,
// or a deadline it set passed), or when the activity was cancelled. When the attempt timed out or
// the worker is stopping, the operation is left running, so the activity's retry, on this worker or
// another, rejoins it and gets its result without sending the request again.
func (t *clientTransport) cancelOnContextEnd() bool {
	if t.activity == nil {
		return true
	}
	stopping := false
	select {
	case <-activity.GetWorkerStopChannel(t.activity):
		stopping = true
	default:
	}
	return cancelOnActivityEnd(t.activity.Err(), stopping)
}

// cancelOnActivityEnd is cancelOnContextEnd for ForActivity, given the activity context's error
// (nil while the activity carries on) and whether its worker is stopping.
func cancelOnActivityEnd(activityErr error, stopping bool) bool {
	switch {
	case activityErr == nil:
		return true // the request's own context ended
	case errors.Is(activityErr, context.DeadlineExceeded), stopping:
		return false // the attempt timed out, or the worker is stopping: a retry rejoins it
	default:
		return true // the activity was cancelled
	}
}

// activityIDs returns the function that gives each of an activity's requests its operation ID. A
// retried activity must reach the operations its earlier attempt started, so it gets their results
// instead of sending the requests again; and a request must never reach another request's
// operation, or it would silently get that request's response. The ID is made of:
//
//   - The workflow run (or a standalone activity's run) and the activity ID.
//   - When the workflow scheduled the activity (ScheduledTime), which is the same on every attempt.
//     A workflow may reuse an activity ID it set itself once the earlier activity has closed, such
//     as "check-status" in a polling loop; without this, every poll would rejoin the first poll's
//     operation and get its response, with nothing sent.
//   - A hash of the request (method, URL, headers and body), and how many times the activity has
//     made that same request in this attempt (1, 2, ...). The order of the requests doesn't matter:
//     an activity that makes them from several goroutines, or in a different order on a retry,
//     still matches each request to its own operation. A retry that makes a different request
//     starts a new operation, rather than getting another request's response.
//
// The counts are per attempt, shared by every client ForActivity makes in it, and cleared when the
// attempt's context ends.
func activityIDs(ctx context.Context) func(httpapi.RequestInput) string {
	info := activity.GetInfo(ctx)
	run := info.WorkflowExecution.ID + "/" + info.WorkflowExecution.RunID
	if info.WorkflowExecution.ID == "" { // a standalone activity
		run = info.ActivityRunID
	}
	base := fmt.Sprintf("http-%s/%s/%d", run, info.ActivityID, info.ScheduledTime.UnixNano())
	key := fmt.Sprintf("%s#%d", base, info.Attempt)

	counters.Lock()
	seen, ok := counters.m[key]
	if !ok {
		seen = map[string]int{}
		counters.m[key] = seen
		// The activity's context ends when the attempt does; the counts aren't needed after.
		context.AfterFunc(ctx, func() {
			counters.Lock()
			delete(counters.m, key)
			counters.Unlock()
		})
	}
	counters.Unlock()
	return func(in httpapi.RequestInput) string {
		h := requestHash(in)
		counters.Lock()
		seen[h]++
		n := seen[h]
		counters.Unlock()
		return fmt.Sprintf("%s/%s/%d", base, h, n)
	}
}

// requestHash identifies a request by what it sends: the first 16 hex digits of the SHA-256 of its
// JSON (method, URL, headers, query parameters and body; map keys in sorted order).
func requestHash(in httpapi.RequestInput) string {
	b, err := json.Marshal(in)
	if err != nil { // the input was already checked; fall back to the URL alone
		b = []byte(in.URL)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// counters holds, for each running activity attempt, how many times it has made each request (by
// requestHash).
var counters = struct {
	sync.Mutex
	m map[string]map[string]int
}{m: map[string]map[string]int{}}

// toInput turns req into the connector's input, after checking it can be sent: its body must be
// text, and an Authorization header must name a secret (see authorization). It closes req's body.
// Its errors are non-retryable ApplicationErrors: the request is wrong, and nothing was started.
func toInput(req *http.Request, logger log.Logger) (httpapi.RequestInput, error) {
	if req.URL.User != nil {
		err := temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"%s %s: the URL has a user name or password in it, which would be stored in workflow history and visible to anyone who can read it; "+
				"nothing was sent. Put the password in an %s* variable on the Outbound Connector and use SetBasicAuth(user, \"%sNAME\")",
			req.Method, req.URL.Redacted(), httpconnector.SecretEnvPrefix, httpconnector.SecretEnvPrefix), "", nil)
		logger.Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
		return httpapi.RequestInput{}, err
	}
	in, err := splitQuery(req)
	if err != nil {
		logger.Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
		return in, err
	}
	if in.Method, err = method(req); err != nil {
		logger.Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
		return in, err
	}
	// The Outbound Connector sends the URL's host; a different req.Host would be silently ignored.
	if req.Host != "" && req.Host != req.URL.Host {
		err := temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"%s %s: the request's Host %q differs from the URL's host, and the HTTP connector sends the URL's host; nothing was sent",
			req.Method, req.URL.Redacted(), req.Host), "", nil)
		logger.Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
		return in, err
	}
	if in.Body, err = body(req, logger); err != nil {
		return in, err
	}
	if in.Headers, err = headers(req); err != nil {
		logger.Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
		return in, err
	}
	return in, nil
}

// method is req's method for the input, nil for none (GET). A method the contract doesn't list is
// refused here: encoding would fail anyway, with a validation error that doesn't name the method.
func method(req *http.Request) (*httpapi.RequestInputMethod, error) {
	if req.Method == "" {
		return nil, nil
	}
	m := httpapi.RequestInputMethod(req.Method)
	switch m {
	case httpapi.RequestInputMethodGet, httpapi.RequestInputMethodHead, httpapi.RequestInputMethodPost, httpapi.RequestInputMethodPut,
		httpapi.RequestInputMethodPatch, httpapi.RequestInputMethodDelete, httpapi.RequestInputMethodOptions:
		return &m, nil
	default:
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"%s %s: the HTTP connector can't send method %q; it sends GET, HEAD, POST, PUT, PATCH, DELETE and OPTIONS, "+
				"in upper case; nothing was sent", req.Method, req.URL.Redacted(), req.Method), "", nil)
	}
}

// body reads and closes req's body, which must be text; nil for none or an empty one.
func body(req *http.Request, logger log.Logger) (*string, error) {
	if req.Body == nil {
		return nil, nil
	}
	b, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("reading the request body: %w", err)
	}
	if !utf8.Valid(b) {
		logger.Error("Request body isn't text (UTF-8), so it can't be sent through the HTTP connector",
			"method", req.Method, "url", req.URL.Redacted(), "contentType", req.Header.Get("Content-Type"), "bodyBytes", len(b))
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"%s %s: the request body isn't text (UTF-8), so it can't be sent through the HTTP connector, whose body is a string; nothing was sent",
			req.Method, req.URL.Redacted()), "", nil)
	}
	if len(b) == 0 {
		return nil, nil
	}
	s := string(b)
	return &s, nil
}

// headers is req's headers for the input, one value each, nil for none; an Authorization header
// must name a secret (see authorization).
func headers(req *http.Request) (*httpapi.RequestInputHeaders, error) {
	if len(req.Header) == 0 {
		return nil, nil
	}
	h := make(map[string]string, len(req.Header))
	for k, vs := range req.Header {
		// A redirect hop http.Client makes itself (the caller set its own CheckRedirect) carries the
		// previous URL as Referer; the Outbound Connector never sends one on a redirect, so neither
		// does this.
		if req.Response != nil && http.CanonicalHeaderKey(k) == "Referer" {
			continue
		}
		sep := ", "
		if http.CanonicalHeaderKey(k) == "Cookie" {
			sep = "; " // RFC 6265: cookies go in one Cookie header, separated by "; "
		}
		h[k] = strings.Join(vs, sep)
	}
	// req.Header can hold a key that isn't canonical, such as "authorization": check every
	// spelling, or a credential could reach workflow history.
	for k, v := range h {
		if http.CanonicalHeaderKey(k) != "Authorization" {
			continue
		}
		a, err := authorization(v)
		if err != nil {
			return nil, err
		}
		h[k] = a
	}
	// Every header dropped (only a Referer, on a redirect hop) is the same request as none: an empty
	// map would change requestHash, so the operation ID, for it.
	if len(h) == 0 {
		return nil, nil
	}
	return &httpapi.RequestInputHeaders{AdditionalProperties: h}, nil
}

// checkSecretNames is httpconnector.CheckSecretNames as a non-retryable error: the request is
// wrong, and nothing was started.
func checkSecretNames(v string) error {
	if err := httpconnector.CheckSecretNames(v); err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error()+"; nothing was sent", "", nil)
	}
	return nil
}

// mayNameSecret reports whether v holds the secret prefix in any letter case.
func mayNameSecret(v string) bool {
	return strings.Contains(strings.ToUpper(v), httpconnector.SecretEnvPrefix)
}

// splitQuery is the input for req's URL: every query parameter that names a secret, in any letter
// case, moves to the input's query parameters, where the Outbound Connector fills it in or refuses
// a misspelled name (it never searches the URL), and the rest of the URL stays exactly as written
// (not decoded and re-encoded, which would reorder it and change its escaping). The input holds one
// value per parameter, so a repeated parameter that names a secret is refused.
func splitQuery(req *http.Request) (httpapi.RequestInput, error) {
	// Decoded, so a percent-encoded name is found too.
	q := req.URL.Query()
	params := map[string]string{}
	for k, vs := range q {
		if !slices.ContainsFunc(vs, mayNameSecret) {
			continue
		}
		if len(vs) > 1 {
			return httpapi.RequestInput{}, temporal.NewNonRetryableApplicationError(fmt.Sprintf(
				"query parameter %q is repeated and names an %s* variable; the HTTP connector takes one value per query parameter, so nothing was sent",
				k, httpconnector.SecretEnvPrefix), "", nil)
		}
		params[k] = vs[0]
	}
	if len(params) == 0 {
		return httpapi.RequestInput{URL: req.URL.String()}, nil // the query as it was
	}
	var kept []string
	for _, pair := range strings.Split(req.URL.RawQuery, "&") {
		name, _, _ := strings.Cut(pair, "=")
		if n, err := url.QueryUnescape(name); err == nil {
			if _, moved := params[n]; moved {
				continue
			}
		}
		kept = append(kept, pair)
	}
	u := *req.URL
	u.RawQuery = strings.Join(kept, "&")
	return httpapi.RequestInput{URL: u.String(), QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: params}}, nil
}

// authorization is the Authorization header value v to pass on: v itself if it names a secret
// variable, or for basic auth with the name inside its base64 credentials, the plain form "Basic
// user:NAME", which the Outbound Connector encodes again with the secret in place. Anything else is
// a credential that would be stored in workflow history, so it is refused.
func authorization(v string) (string, error) {
	if err := checkSecretNames(v); err != nil {
		return "", err
	}
	if strings.Contains(v, httpconnector.SecretEnvPrefix) {
		return v, nil
	}
	if scheme, credentials, ok := strings.Cut(v, " "); ok && strings.EqualFold(scheme, "Basic") {
		if plain, err := base64.StdEncoding.DecodeString(credentials); err == nil {
			if err := checkSecretNames(string(plain)); err != nil {
				return "", err
			}
			if strings.Contains(string(plain), httpconnector.SecretEnvPrefix) {
				return "Basic " + string(plain), nil
			}
		}
	}
	return "", temporal.NewNonRetryableApplicationError(
		"the Authorization header doesn't name an "+httpconnector.SecretEnvPrefix+"* variable, so the credential would be stored in "+
			"workflow history and visible to anyone who can read it; nothing was sent. Set the API key to the name of an "+
			httpconnector.SecretEnvPrefix+"* variable on the Outbound Connector, such as "+httpconnector.SecretEnvPrefix+
			"GITHUB: the Outbound Connector puts the key in its place", "", nil)
}

// result is the response for req from the connector's out, or its error: a failure whose response
// has a non-2xx status is that response, as http.Client returns one; any other failure is an error.
// A 2xx failure means the response couldn't be returned (its body was too large or not text), so it
// is an error too.
func result(req *http.Request, out httpapi.RequestOutput, err error) (*http.Response, error) {
	if err != nil {
		var appErr *temporal.ApplicationError
		if !errors.As(err, &appErr) || appErr.Details(&out) != nil || out.StatusCode == 0 ||
			(out.StatusCode >= 200 && out.StatusCode < 300) {
			return nil, err
		}
	}
	header := http.Header{}
	for k, vs := range out.Headers.AdditionalProperties {
		header[k] = append([]string(nil), vs...)
	}
	// As net/http: a HEAD's ContentLength is the server's Content-Length, or -1 without one. Otherwise
	// it is the body returned, which can be shorter than the server's (secrets redacted, or a non-2xx
	// body that couldn't be returned), so a Content-Length header is made to match it.
	contentLength := int64(len(out.Body))
	if req.Method == http.MethodHead {
		contentLength = -1
		if n, err := strconv.ParseInt(header.Get("Content-Length"), 10, 64); err == nil && n >= 0 {
			contentLength = n
		}
	} else if header.Get("Content-Length") != "" {
		header.Set("Content-Length", strconv.Itoa(len(out.Body)))
	}
	return &http.Response{
		Status:        out.Status,
		StatusCode:    int(out.StatusCode),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Body:          io.NopCloser(strings.NewReader(out.Body)),
		ContentLength: contentLength,
		Request:       req,
	}, nil
}
