package httpconnector

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector/httpcaller"
)

// Every kind of failure is an ApplicationError with its httpcaller type, classified by
// NonRetryable and NextRetryDelay, with exactly one detail: a RequestOutput holding the response,
// or StatusCode 0 when no response was received.
func TestErrors_TypeAndOneRequestOutput(t *testing.T) {
	hang := func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	partial := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "partial")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()

	for _, tc := range []struct {
		name       string
		handler    http.HandlerFunc // nil: no server
		url        string           // when handler is nil
		setup      func(a *HTTPActivities, req httpapi.RequestInput)
		remap      int // when non-zero, a 2xx is remapped to this status with ApplyStatus
		wantKind   failureKind
		wantStatus int64
		wantType   string
	}{
		{name: "invalid request", wantType: httpcaller.ErrorTypeInvalidRequest, url: "ftp://x.test", wantKind: kindFinal},
		{
			name: "rate limited by the cache", wantType: httpcaller.ErrorTypeRateLimited, handler: func(http.ResponseWriter, *http.Request) {},
			setup: func(a *HTTPActivities, req httpapi.RequestInput) {
				a.lim.mark(RateLimitKey(req), time.Now(), a.lim.ttl)
			},
			wantKind: kindRateLimited,
		},
		{name: "429", wantType: httpcaller.ErrorTypeRateLimited, handler: statusHandler(http.StatusTooManyRequests), wantKind: kindRateLimited, wantStatus: 429},
		{name: "404", wantType: httpcaller.ErrorTypeHTTPError, handler: statusHandler(http.StatusNotFound), wantKind: kindFinal, wantStatus: 404},
		{name: "503", wantType: httpcaller.ErrorTypeHTTPError, handler: statusHandler(http.StatusServiceUnavailable), wantKind: kindRetry, wantStatus: 503},
		{name: "2xx remapped to 503", wantType: httpcaller.ErrorTypeHTTPError, handler: statusHandler(http.StatusOK), remap: 503, wantKind: kindRetry, wantStatus: 200},
		{name: "network failure", wantType: httpcaller.ErrorTypeRequestFailed, url: closed.URL, wantKind: kindRetry},
		{name: "no response in time", wantType: httpcaller.ErrorTypeRequestFailed, handler: hang, wantKind: kindRetry},
		{name: "body not finished in time", wantType: httpcaller.ErrorTypeRequestFailed, handler: partial, wantKind: kindRetry, wantStatus: 200},
		{name: "body over the limit", wantType: httpcaller.ErrorTypeResponseUnusable, handler: func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, strings.Repeat("x", maxResponseBytes+1))
		}, wantKind: kindFinal, wantStatus: 200},
		{name: "unfollowed redirect", wantType: httpcaller.ErrorTypeHTTPError, handler: statusHandler(http.StatusFound), wantKind: kindFinal, wantStatus: 302},
		{
			name: "too many redirects", wantType: httpcaller.ErrorTypeRequestFailed, handler: func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "/again", http.StatusFound)
			},
			setup:    func(a *HTTPActivities, _ httpapi.RequestInput) { a.allowRedirects = true },
			wantKind: kindRetry, wantStatus: 302,
		},
		{
			name: "redirect off the allowlist", wantType: httpcaller.ErrorTypeRedirectRefused, handler: func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "http://localhost/elsewhere", http.StatusFound)
			},
			setup: func(a *HTTPActivities, _ httpapi.RequestInput) {
				a.allowRedirects = true
				a.domains = []string{"127.0.0.1"}
			},
			wantKind: kindFinal, wantStatus: 302,
		},
		{
			name: "unparseable redirect", wantType: httpcaller.ErrorTypeHTTPError, handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", "/%zz")
				w.WriteHeader(http.StatusFound)
			},
			setup:      func(a *HTTPActivities, _ httpapi.RequestInput) { a.allowRedirects = true },
			wantKind:   kindFinal,
			wantStatus: http.StatusFound,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			url := tc.url
			if tc.handler != nil {
				srv := httptest.NewServer(tc.handler)
				t.Cleanup(srv.Close)
				url = srv.URL
			}
			a := shortRequests(newWithWindow(testWindow))
			req := httpapi.RequestInput{URL: url}
			if tc.setup != nil {
				tc.setup(a, req)
			}
			var err error
			if tc.remap != 0 {
				err = runRemapped(t, a, req, tc.remap)
			} else {
				_, err = runRequest(t, a, req)
			}
			ae := appErr(t, err)
			require.Equal(t, tc.wantType, ae.Type())
			out := requireKind(t, tc.wantKind, ae)
			require.Equal(t, tc.wantStatus, out.StatusCode)
		})
	}

	// A TLS certificate that doesn't verify: no response.
	tlsSrv := httptest.NewTLSServer(http.NotFoundHandler())
	defer tlsSrv.Close()
	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: tlsSrv.URL})
	require.Equal(t, httpcaller.ErrorTypeRequestFailed, appErr(t, err).Type())
	require.Zero(t, requireKind(t, kindFinal, appErr(t, err)).StatusCode)

	// The cause of the request operation's BAD_REQUEST handler error (see Register).
	ae := appErr(t, InvalidRequestError(errors.New("bad")))
	require.Equal(t, httpcaller.ErrorTypeInvalidRequest, ae.Type())
	require.Equal(t, httpapi.RequestOutput{}, requireKind(t, kindFinal, ae))
}

// statusHandler answers every request with status.
func statusHandler(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }
}
