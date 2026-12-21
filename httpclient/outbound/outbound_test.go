package outbound

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/config"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
)

// newActivities is Activities with any host allowed, http allowed (the test servers are http), no
// secret allowed anywhere, the given attempt timeout and a 25-hour maximum.
func newActivities(attempt time.Duration) *Activities {
	return New(config.Config{
		RateLimitWindow: 2 * time.Minute,
		AttemptTimeout:  attempt,
		MaxDuration:     25 * time.Hour,
		SecretDomains:   map[string][]string{},
		AllowHTTP:       true,
	}, settings.OS())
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
	a := newActivities(config.DefaultAttemptTimeout)
	env.RegisterActivity(a.Request)

	_, err := env.ExecuteActivity(a.Request, httpapi.RequestInput{URL: srv.URL})
	require.Positive(t, heartbeats.Load(), "heartbeats while the request is in flight")
	var canceled *temporal.CanceledError
	require.ErrorAs(t, err, &canceled)
}

// The retry policy backs off 5s, then three times longer each attempt, at most 5m apart.
func TestActivityOptions_RetryPolicy(t *testing.T) {
	p := newActivities(config.DefaultAttemptTimeout).ActivityOptions("id", time.Hour).RetryPolicy
	require.Equal(t, 5*time.Second, p.InitialInterval)
	require.InDelta(t, 3.0, p.BackoffCoefficient, 0)
	require.Equal(t, 5*time.Minute, p.MaximumInterval)
	require.Zero(t, p.MaximumAttempts, "only the ScheduleToCloseTimeout ends the retries")
}

// Each attempt may take the attempt timeout; the whole call, scheduleToClose.
func TestActivityOptions_Timeouts(t *testing.T) {
	opts := newActivities(45*time.Second).ActivityOptions("id", 10*time.Minute)
	require.Equal(t, 45*time.Second, opts.StartToCloseTimeout)
	require.Equal(t, 10*time.Minute, opts.ScheduleToCloseTimeout)
}
