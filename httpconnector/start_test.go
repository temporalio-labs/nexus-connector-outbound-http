package httpconnector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
)

// A request rejected at start is a BAD_REQUEST whose message, the one thing the caller sees, says
// why, naming the secret variable but never its value.
func TestCheckStart_BadRequestSaysWhy(t *testing.T) {
	const secret = "sk_live_start_secret"
	a := New(Config{
		AllowedDomains: []string{"allowed.example", "other.example"},
		AttemptTimeout: DefaultAttemptTimeout,
		MaxDuration:    time.Hour,
		SecretDomains:  map[string][]string{testSecretVar: {"other.example"}},
	}, settings.Map{testSecretVar: secret})

	for _, tc := range []struct {
		name    string
		req     httpapi.RequestInput
		timeout string
		want    string
	}{
		{"bad URL", httpapi.RequestInput{URL: "ftp://allowed.example/"}, "", "the scheme must be http or https"},
		{"host not allowed", httpapi.RequestInput{URL: "https://evil.example/"}, "", `domain "evil.example" is not on`},
		{"secret's host", httpapi.RequestInput{URL: "https://allowed.example/",
			Headers: headers(map[string]string{"Authorization": testSecretVar})}, "", testSecretVar + ` may not be sent to "allowed.example"`},
		{"timeout too short", httpapi.RequestInput{URL: "https://allowed.example/"}, "30s", "leaves no time for an attempt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := a.checkStart(t.Context(), tc.req, tc.timeout)
			var he *nexus.HandlerError
			require.ErrorAs(t, err, &he)
			require.Equal(t, nexus.HandlerErrorTypeBadRequest, he.Type)
			require.Contains(t, he.Error(), "handler error (BAD_REQUEST): ")
			require.Contains(t, he.Message, tc.want)
			require.NotContains(t, he.Error(), secret)
			requireKind(t, kindFinal, appErr(t, he.Cause))
		})
	}

	total, err := a.checkStart(t.Context(), httpapi.RequestInput{URL: "https://other.example/",
		Headers: headers(map[string]string{"Authorization": testSecretVar})}, "")
	require.NoError(t, err)
	require.Equal(t, time.Hour, total)
}

// While the request is in flight, Request heartbeats, which is how an activity learns it was
// cancelled; cancelled, it stops the request and ends Canceled, not as a retryable failure.
func TestRequest_HeartbeatsAndEndsCanceled(t *testing.T) {
	old := heartbeatInterval
	heartbeatInterval = 10 * time.Millisecond
	t.Cleanup(func() { heartbeatInterval = old })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // never answers
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.SetWorkerOptions(worker.Options{BackgroundActivityContext: ctx})
	var heartbeats atomic.Int32
	env.SetOnActivityHeartbeatListener(func(*activity.Info, converter.EncodedValues) {
		// Cancel at the first heartbeat, as the server answers one after the caller cancelled. (The
		// SDK sends the next only after its 30s throttle.)
		if heartbeats.Add(1) == 1 {
			cancel()
		}
	})
	a := newWithWindow(testWindow)
	env.RegisterActivity(a.Request)

	_, err := env.ExecuteActivity(a.Request, httpapi.RequestInput{URL: srv.URL})
	require.Positive(t, heartbeats.Load(), "heartbeats while the request is in flight")
	var canceled *temporal.CanceledError
	require.ErrorAs(t, err, &canceled)
}

// An IP address with a trailing dot is refused at start: looked up as a name, it fails as a
// network error, retried until the caller's timeout. A name with one resolves, so it is kept.
func TestValidate_TrailingDotIP(t *testing.T) {
	for _, rawURL := range []string{"http://127.0.0.1./", "https://10.0.0.5.:8443/x"} {
		_, err := build(t.Context(), settings.Map{}, httpapi.RequestInput{URL: rawURL})
		require.ErrorContains(t, err, "its host is an IP address followed by a dot", rawURL)
	}
	for _, rawURL := range []string{"https://example.com./", "http://127.0.0.1/a."} {
		_, err := build(t.Context(), settings.Map{}, httpapi.RequestInput{URL: rawURL})
		require.NoError(t, err, rawURL)
	}
}

// Host, Content-Length and Transfer-Encoding, which Go sets itself, are refused unless they match
// what is sent anyway, rather than silently changed.
func TestBuild_FramingHeaders(t *testing.T) {
	body := "hello"
	for _, tc := range []struct {
		name, v, want string
	}{
		{"Host", "other.example", `header "Host" differs from the URL's host`},
		{"content-length", "99", `header "content-length" doesn't match the body's length, 5 bytes`},
		{"Transfer-Encoding", "chunked", `header "Transfer-Encoding" can't be set`},
	} {
		_, err := build(t.Context(), settings.Map{}, httpapi.RequestInput{URL: "https://api.example:8443/x", Method: new(httpapi.RequestInputMethodPost),
			Body: &body, Headers: headers(map[string]string{tc.name: tc.v})})
		require.ErrorContains(t, err, tc.want, tc.name)
	}
	for name, v := range map[string]string{"Host": "API.example:8443", "Content-Length": "5"} {
		_, err := build(t.Context(), settings.Map{}, httpapi.RequestInput{URL: "https://api.example:8443/x", Method: new(httpapi.RequestInputMethodPost),
			Body: &body, Headers: headers(map[string]string{name: v})})
		require.NoError(t, err, name)
	}
}
