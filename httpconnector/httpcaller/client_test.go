package httpcaller

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const secret = "HTTP_CONNECTOR_SECRET_PAYMENTS"

// testLogger discards what it is given.
var testLogger = log.NewStructuredLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

// An Authorization header passes only if it names a secret; basic auth is decoded to the plain
// form the Outbound Connector fills in.
func TestAuthorization(t *testing.T) {
	basic := func(user, pass string) string {
		return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	}
	for v, want := range map[string]string{
		secret:                "" + secret,
		"Bearer " + secret:    "Bearer " + secret,
		"Token " + secret:     "Token " + secret,
		basic("bob", secret):  "Basic bob:" + secret,
		"Basic bob:" + secret: "Basic bob:" + secret,
	} {
		got, err := authorization(v)
		require.NoError(t, err, v)
		require.Equal(t, want, got, v)
	}
	// A name in the wrong case is refused as a misspelling, not as a credential.
	_, err := authorization("Bearer http_connector_secret_payments")
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), `write it as "HTTP_CONNECTOR_SECRET_PAYMENTS"`)

	for _, v := range []string{"Bearer sk_live_123", basic("bob", "pw"), "Basic not-base64", ""} {
		_, err := authorization(v)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr, v)
		require.True(t, appErr.NonRetryable())
		require.Contains(t, appErr.Message(), "would be stored in workflow history and visible to anyone who can read it")
		require.Contains(t, appErr.Message(), "Set the API key to the name of an HTTP_CONNECTOR_SECRET_* variable")
		require.NotContains(t, appErr.Message(), "sk_live_123")
	}
}

// A request is turned into the connector's input: method, URL, headers (repeated ones joined) and
// the body as a string.
func TestToInput(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://api.example.com/items?a=b", strings.NewReader(`{"x":1}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Add("Accept", "text/plain")
	req.Header.Add("Accept", "application/json")
	req.SetBasicAuth("bob", secret)

	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, httpapi.RequestInput{
		URL:    "https://api.example.com/items?a=b",
		Method: new(httpapi.RequestInputMethodPost),
		Body:   new(`{"x":1}`),
		Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{
			"Content-Type":  "application/json",
			"Accept":        "text/plain, application/json",
			"Authorization": "Basic bob:" + secret,
		}},
	}, in)
}

// A request whose body isn't text, or whose Authorization header holds a credential, fails from
// the client before anything starts: its Temporal client is nil here, so starting would panic.
func TestRejectedBeforeStarting(t *testing.T) {
	hc := newClient(&clientTransport{logger: testLogger})

	_, err := hc.Post("https://api.example.com/upload", "application/octet-stream", bytes.NewReader([]byte{0xff, 0xfe, 0x00}))
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), "the request body isn't text (UTF-8)")

	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer sk_live_123")
	_, err = hc.Do(req)
	require.ErrorAs(t, err, &appErr)
	require.Contains(t, appErr.Message(), "would be stored in workflow history")
}

// A failure with a non-2xx response is that response, as http.Client returns one; any other
// failure is an error.
func TestResult(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)
	failure := func(out httpapi.RequestOutput) error {
		return temporal.NewApplicationErrorWithOptions("failed", "", temporal.ApplicationErrorOptions{NonRetryable: true, Details: []any{out}})
	}
	notFound := httpapi.RequestOutput{
		StatusCode: 404, Status: "404 Not Found", Body: "no such item",
		Headers: httpapi.RequestOutputHeaders{AdditionalProperties: map[string][]string{"Content-Type": {"text/plain"}}},
	}

	for name, err := range map[string]error{"success": nil, "final HTTP failure": failure(notFound)} {
		out := notFound
		if err != nil {
			out = httpapi.RequestOutput{} // the response comes from the error's detail
		}
		resp, rerr := result(req, out, err)
		require.NoError(t, rerr, name)
		require.Equal(t, 404, resp.StatusCode)
		require.Equal(t, "404 Not Found", resp.Status)
		require.Equal(t, "text/plain", resp.Header.Get("Content-Type"))
		body, _ := io.ReadAll(resp.Body)
		require.Equal(t, "no such item", string(body))
	}

	for name, err := range map[string]error{
		"no response":                     failure(httpapi.RequestOutput{}),
		"a 2xx that couldn't be returned": failure(httpapi.RequestOutput{StatusCode: 200, Status: "200 OK"}),
		"not an ApplicationError":         errors.New("connection refused"),
	} {
		resp, rerr := result(req, httpapi.RequestOutput{}, err)
		require.Nil(t, resp, name)
		require.Equal(t, err, rerr, name)
	}
}

// A query parameter that names a secret goes in the input's query parameters, where the Outbound
// Connector fills it in; it never searches the URL. The rest of the query stays in the URL.
func TestToInput_SecretInQuery(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/x?a=b&api_key="+secret, nil)
	require.NoError(t, err)
	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/x?a=b", in.URL)
	require.Equal(t, &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"api_key": secret}}, in.QueryParams)

	// A percent-encoded name is found in the decoded value, and moves too.
	req, err = http.NewRequest(http.MethodGet, "https://api.example.com/x?a=b&api_key=HTTP%5FCONNECTOR%5FSECRET%5FPAYMENTS", nil)
	require.NoError(t, err)
	in, err = toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/x?a=b", in.URL)
	require.Equal(t, secret, in.QueryParams.AdditionalProperties["api_key"])

	// A query that names no secret is left exactly as it was, unencoded order and all.
	req, err = http.NewRequest(http.MethodGet, "https://api.example.com/x?z=1&a=%41", nil)
	require.NoError(t, err)
	in, err = toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/x?z=1&a=%41", in.URL)
	require.Nil(t, in.QueryParams)

	// A name in the wrong case moves too, so the Outbound Connector refuses it rather than sending
	// it as it is in the URL.
	req, err = http.NewRequest(http.MethodGet, "https://api.example.com/x?api_key=http_connector_secret_payments", nil)
	require.NoError(t, err)
	in, err = toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/x", in.URL)
	require.Equal(t, "http_connector_secret_payments", in.QueryParams.AdditionalProperties["api_key"])

	// The input holds one value per parameter, so a repeated one that names a secret can't be sent.
	req, err = http.NewRequest(http.MethodGet, "https://api.example.com/x?api_key="+secret+"&api_key=2", nil)
	require.NoError(t, err)
	_, err = toInput(req, testLogger)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), `query parameter "api_key" is repeated`)
}

// A URL with a user name or password fails before anything starts: the input would carry the
// credential into workflow history, and the Outbound Connector's client would send it as basic auth.
func TestToInput_URLUserinfoRefused(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://bob:pw-never-shown@api.example.com/items", nil)
	require.NoError(t, err)
	_, err = toInput(req, testLogger)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), "has a user name or password in it")
	require.NotContains(t, appErr.Message(), "pw-never-shown")
}

// The Authorization check finds the header whatever its key's case: req.Header can hold a key that
// isn't canonical, which would otherwise carry a credential into workflow history.
func TestToInput_AuthorizationAnyCase(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)
	req.Header["authorization"] = []string{"Bearer sk_live_123"}
	_, err = toInput(req, testLogger)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Contains(t, appErr.Message(), "would be stored in workflow history")

	req.Header["authorization"] = []string{"Basic " + base64.StdEncoding.EncodeToString([]byte("bob:"+secret))}
	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "Basic bob:"+secret, in.Headers.AdditionalProperties["authorization"])
}

// NewActivityClient cancels a request's operation only when the request was given up for good: its own
// context ended while the activity carries on, or the activity was cancelled. An attempt that timed
// out, or a worker that is stopping, leaves the operation running, for the retry to rejoin.
func TestCancelOnActivityEnd(t *testing.T) {
	require.True(t, cancelOnActivityEnd(nil, false), "the request's own context ended")
	require.True(t, cancelOnActivityEnd(context.Canceled, false), "the activity was cancelled")
	require.False(t, cancelOnActivityEnd(context.DeadlineExceeded, false), "the attempt timed out")
	require.False(t, cancelOnActivityEnd(context.Canceled, true), "the worker is stopping")
}

// A query parameter that names a secret moves to the input's query parameters; the rest of the
// URL's query stays exactly as written, in order and escaping.
func TestToInput_QueryKeptAsWritten(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://x.test/p?z=1&key="+secret+"&s=a%20b&flag&a=1;b=2", nil)
	require.NoError(t, err)
	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://x.test/p?z=1&s=a%20b&flag&a=1;b=2", in.URL)
	require.Equal(t, map[string]string{"key": secret}, in.QueryParams.AdditionalProperties)
}

// Repeated Cookie headers are joined with "; ", as RFC 6265 has a client send them; joined with
// ", " the server would read one cookie. Other repeated headers are joined with ", ".
func TestToInput_CookieJoinedWithSemicolon(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)
	req.Header.Add("Cookie", "a=1")
	req.Header.Add("Cookie", "b=2")
	req.Header.Add("Accept", "text/plain")
	req.Header.Add("Accept", "application/json")
	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "a=1; b=2", in.Headers.AdditionalProperties["Cookie"])
	require.Equal(t, "text/plain, application/json", in.Headers.AdditionalProperties["Accept"])
}

// A method the contract doesn't list fails before anything starts, naming the method.
func TestToInput_UnlistedMethodNamed(t *testing.T) {
	for _, method := range []string{"get", "PROPFIND"} {
		req, err := http.NewRequest(method, "https://api.example.com/items", nil)
		require.NoError(t, err)
		_, err = toInput(req, testLogger)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr, method)
		require.True(t, appErr.NonRetryable())
		require.Contains(t, appErr.Message(), `can't send method "`+method+`"`)
	}
}

// A req.Host other than the URL's fails before anything starts: the Outbound Connector sends the
// URL's host, so it would otherwise be ignored.
func TestToInput_HostDiffersRefused(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)
	require.Equal(t, "api.example.com", req.Host, "NewRequest sets Host to the URL's")
	_, err = toInput(req, testLogger)
	require.NoError(t, err)

	req.Host = "other.example.com"
	_, err = toInput(req, testLogger)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), `the request's Host "other.example.com" differs from the URL's host`)
}

// A redirect hop that http.Client makes itself, when the caller set its own CheckRedirect, doesn't
// send the Referer net/http adds, as the Outbound Connector doesn't on its own redirects. A
// Referer the caller set on a first request is sent.
func TestToInput_RefererDroppedOnRedirectHop(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/next", nil)
	require.NoError(t, err)
	req.Header.Set("Referer", "https://api.example.com/start?key=x")
	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/start?key=x", in.Headers.AdditionalProperties["Referer"])

	req.Response = &http.Response{StatusCode: http.StatusFound} // what http.Client sets on a hop
	in, err = toInput(req, testLogger)
	require.NoError(t, err)
	require.Nil(t, in.Headers, "no headers left is no headers, not an empty map")

	// So the hop is the same request, with the same hash, as one made with no headers at all.
	plain, err := http.NewRequest(http.MethodGet, "https://api.example.com/next", nil)
	require.NoError(t, err)
	plainIn, err := toInput(plain, testLogger)
	require.NoError(t, err)
	require.Equal(t, requestHash(plainIn), requestHash(in))

	req.Header.Set("Accept", "text/plain")
	in, err = toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"Accept": "text/plain"}, in.Headers.AdditionalProperties)
}

// End to end through http.Client: with the caller's own CheckRedirect, the client follows the 3xx
// itself, and the hop it makes carries no Referer.
func TestClient_OwnCheckRedirectHopHasNoReferer(t *testing.T) {
	var got []httpapi.RequestInput
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		in, err := toInput(req, testLogger)
		if err != nil {
			return nil, err
		}
		got = append(got, in)
		if len(got) == 1 {
			return result(req, httpapi.RequestOutput{StatusCode: 302, Status: "302 Found",
				Headers: httpapi.RequestOutputHeaders{AdditionalProperties: map[string][]string{"Location": {"/next"}}}}, nil)
		}
		return result(req, httpapi.RequestOutput{StatusCode: 200, Status: "200 OK"}, nil)
	})
	hc := newClient(rt)
	hc.CheckRedirect = nil // the caller's own: net/http's default policy
	_, err := hc.Get("https://api.example.com/start?a=b")
	require.NoError(t, err)
	require.Len(t, got, 2)
	if got[1].Headers != nil {
		require.NotContains(t, got[1].Headers.AdditionalProperties, "Referer")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// The response's lengths match net/http's: a HEAD's ContentLength is the server's Content-Length,
// or -1 without one; otherwise ContentLength and Content-Length are the body returned, which
// redaction may have shortened.
func TestResult_ContentLength(t *testing.T) {
	out := func(contentLength, body string) httpapi.RequestOutput {
		h := map[string][]string{}
		if contentLength != "" {
			h["Content-Length"] = []string{contentLength}
		}
		return httpapi.RequestOutput{StatusCode: 200, Status: "200 OK", Body: body, Headers: httpapi.RequestOutputHeaders{AdditionalProperties: h}}
	}
	head, err := http.NewRequest(http.MethodHead, "https://api.example.com/items", nil)
	require.NoError(t, err)
	get, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)

	resp, err := result(head, out("1234", ""), nil)
	require.NoError(t, err)
	require.Equal(t, int64(1234), resp.ContentLength)
	require.Equal(t, "1234", resp.Header.Get("Content-Length"))

	resp, err = result(head, out("", ""), nil)
	require.NoError(t, err)
	require.Equal(t, int64(-1), resp.ContentLength)

	// The server sent 30 bytes; a secret redacted to "[REDACTED]" left 10.
	resp, err = result(get, out("30", "[REDACTED]"), nil)
	require.NoError(t, err)
	require.Equal(t, int64(10), resp.ContentLength)
	require.Equal(t, "10", resp.Header.Get("Content-Length"))

	resp, err = result(get, out("", "chunked"), nil)
	require.NoError(t, err)
	require.Equal(t, int64(7), resp.ContentLength)
	require.Empty(t, resp.Header.Get("Content-Length"))
}

// NewActivityClient's operation lasts until a deadline the caller set on the request's context, if it is
// earlier than the attempt's; otherwise until the activity's schedule-to-close deadline, which
// covers every attempt; otherwise it has none (the Outbound Connector's maximum applies). It never
// ends with the attempt, or a retry couldn't rejoin it.
func TestActivityOperationDeadline(t *testing.T) {
	scheduled := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	attemptEnd := scheduled.Add(time.Minute)
	info := activity.Info{ScheduledTime: scheduled, Deadline: attemptEnd, ScheduleToCloseTimeout: time.Hour}

	callers := attemptEnd.Add(-time.Second)
	got, ok := activityOperationDeadline(callers, true, info)
	require.True(t, ok)
	require.Equal(t, callers, got, "the caller's earlier deadline is kept")

	// The request's context has the attempt's deadline (every activity context does), or none.
	for _, ctxDeadline := range []struct {
		t  time.Time
		ok bool
	}{{attemptEnd, true}, {attemptEnd.Add(time.Minute), true}, {time.Time{}, false}} {
		got, ok = activityOperationDeadline(ctxDeadline.t, ctxDeadline.ok, info)
		require.True(t, ok)
		require.Equal(t, scheduled.Add(time.Hour), got, "the schedule-to-close deadline")
	}

	info.ScheduleToCloseTimeout = 0
	_, ok = activityOperationDeadline(attemptEnd, true, info)
	require.False(t, ok, "no schedule-to-close timeout: no deadline")
}

// ActivityError finds the ApplicationError inside the *url.Error net/http wraps it in, so an
// activity returning it keeps it non-retryable. Any other error is returned unchanged.
func TestActivityError(t *testing.T) {
	require.NoError(t, ActivityError(nil))

	hc := newClient(&clientTransport{logger: testLogger})
	_, err := hc.Get("https://bob:pw@api.example.com/")
	var urlErr *url.Error
	require.ErrorAs(t, err, &urlErr, "net/http wraps the transport's error")
	got := ActivityError(err)
	appErr, ok := got.(*temporal.ApplicationError)
	require.True(t, ok, "the outer error is the ApplicationError: %T", got)
	require.True(t, appErr.NonRetryable())

	plain := errors.New("connection refused")
	require.Equal(t, plain, ActivityError(plain))
}

// NewActivityClient outside an activity gives a client whose every request fails, saying why, rather than
// panicking in the SDK.
func TestNewActivityClient_OutsideActivity(t *testing.T) {
	_, err := NewActivityClient(context.Background()).Get("https://api.example.com/items")
	require.ErrorContains(t, err, "ctx isn't an activity's context")
}

// A request too large for Temporal's payload limit once encoded fails in workflow code before the
// operation is scheduled; otherwise the server would reject the workflow task, and the task would
// be retried for ever without the workflow seeing an error. 1.2 MB of '"' is 2.4 MB as JSON.
func TestNewWorkflowClient_RequestTooLargeOnceEncoded(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		_, err := NewWorkflowClient(ctx).Post("https://api.example.com/upload", "text/plain", strings.NewReader(strings.Repeat(`"`, 1_200_000)))
		return "", err
	})
	err := env.GetWorkflowError()
	require.ErrorContains(t, err, "bytes once encoded, more than the")
}

// A NewWorkflowClient client used from a coroutine other than the one whose context made it panics, as
// the SDK does, but saying what to do.
func TestNewWorkflowClient_SharedAcrossCoroutinesPanicsClearly(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	svc := nexus.NewService(httpapi.HTTPService.ServiceName)
	require.NoError(t, svc.Register(nexus.NewSyncOperation(httpapi.HTTPService.Request.Name(),
		func(context.Context, httpapi.RequestInput, nexus.StartOperationOptions) (httpapi.RequestOutput, error) {
			return httpapi.RequestOutput{StatusCode: 200, Status: "200 OK"}, nil
		})))
	run := func(shared bool) error {
		env := s.NewTestWorkflowEnvironment()
		env.SetWorkerOptions(worker.Options{Plugins: []worker.Plugin{Plugin("http-endpoint")}})
		env.RegisterNexusService(svc)
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			hc := NewWorkflowClient(ctx)
			done := workflow.NewChannel(ctx)
			var err error
			workflow.Go(ctx, func(gctx workflow.Context) {
				if !shared {
					hc = NewWorkflowClient(gctx)
				}
				_, err = hc.Get("https://api.example.com/items")
				done.Send(gctx, true)
			})
			done.Receive(ctx, nil)
			return err
		})
		return env.GetWorkflowError()
	}
	require.NoError(t, run(false), "a client made with the coroutine's own ctx")
	err := run(true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "call NewWorkflowClient with each coroutine's own ctx")
}
