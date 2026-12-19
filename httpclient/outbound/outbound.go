// Package outbound is the HTTP connector's Outbound Connector: the HTTPService Nexus service, whose
// one operation, request, runs httpclient's Send as a standalone activity, Request, which the
// operation starts and completes with. There is no handler workflow. runnersteps.go is what the
// runner calls to run it.
package outbound

import (
	"context"
	"errors"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/config"
	"github.com/temporalio/nexus-connector-outbound-http/httpclient"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
)

// Activities is the Request activity and the Nexus service that starts it, around one
// httpclient.Client, whose rate-limit cache every call on a worker shares. Register one instance
// per worker.
type Activities struct {
	*httpclient.Client
}

// New returns Activities with cfg and an empty rate-limit cache. Requests' secrets are read from
// env when a request names one.
func New(cfg config.Config, env settings.Env) *Activities {
	return &Activities{Client: httpclient.New(cfg, env)}
}

// Register registers the HTTPService Nexus service and the Request activity on w. Everything uses
// a, so every call on the worker shares one rate-limit cache.
//
// The request operation rejects a request that can't be made, whose host isn't an allowed
// domain (see CheckDomain), that names a secret its host may not be sent (see CheckSecretDomains),
// or for which the caller's Nexus operation has too little time left
// (see ScheduleToClose), with a BadRequest handler error, without starting an activity; otherwise
// it starts Request as a standalone activity that ends shortly before the operation times out.
// The activity ID comes from the Nexus request ID, so a retried start of the same operation
// reaches the same activity.
func (a *Activities) Register(w worker.Registry) {
	svc := nexus.NewService(httpapi.HTTPService.ServiceName)
	op := temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[httpapi.RequestInput, httpapi.RequestOutput]{
		Name: httpapi.HTTPService.Request.Name(),
		Start: func(
			ctx context.Context,
			nc temporalnexus.NexusClient,
			req httpapi.RequestInput,
			opts temporalnexus.StartTemporalOperationOptions,
		) (temporalnexus.TemporalOperationResult[httpapi.RequestOutput], error) {
			total, err := a.CheckStart(ctx, req, opts.Header.Get(nexus.HeaderOperationTimeout))
			if err != nil {
				return temporalnexus.TemporalOperationResult[httpapi.RequestOutput]{}, err
			}
			return temporalnexus.StartActivity(ctx, nc, a.ActivityOptions("http-"+opts.RequestID, total), a.Request, req)
		},
	})
	svc.MustRegister(op)
	w.RegisterNexusService(svc)
	w.RegisterActivityWithOptions(a.Request, activity.RegisterOptions{})
}

// The retry policy backs off from backoffInitial, three times longer each attempt, up to
// backoffMax: 5s, 15s, 45s, 2m15s, then every 5m. A failing endpoint is rarely helped by being
// called more often.
const (
	backoffInitial     = 5 * time.Second
	backoffCoefficient = 3.0
	backoffMax         = 5 * time.Minute
)

// ActivityOptions are the options for starting Request as a standalone activity with the
// given ID. Retryable errors and attempt timeouts retry with the policy's backoff; rate-limited
// errors after the rest of the rate-limit window, or a 429's shorter Retry-After, which they set
// themselves with NextRetryDelay (see httpclient's errors.go).
// scheduleToClose, from ScheduleToClose, bounds the whole call, including every retry and
// rate-limit wait.
func (a *Activities) ActivityOptions(id string, scheduleToClose time.Duration) client.StartActivityOptions {
	return client.StartActivityOptions{
		ID:                     id,
		StartToCloseTimeout:    a.AttemptTimeout(),
		ScheduleToCloseTimeout: scheduleToClose,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    backoffInitial,
			BackoffCoefficient: backoffCoefficient,
			MaximumInterval:    backoffMax,
		},
	}
}

// heartbeatInterval is how often Request heartbeats while Send runs. The SDK sends heartbeats to
// the server at most every 30s when the activity has no HeartbeatTimeout, so cancellation reaches
// the attempt within about that.
var heartbeatInterval = 5 * time.Second

// Request is the activity behind the request operation: Send, once per activity
// attempt. The activity's retry policy and the errors' NextRetryDelay do the retrying.
//
// It heartbeats while Send runs: an activity learns that it was cancelled, such as when the
// caller's workflow is cancelled, only from the server's answer to a heartbeat. Cancelled, the
// activity's context ends, which stops the request, and Request returns a CanceledError, so the
// activity ends Canceled rather than failed. ActivityOptions sets no HeartbeatTimeout: one would
// fail an attempt whose heartbeats were delayed, such as by a blip in the connection to Temporal,
// and its retry would send the request again while the first may still be in flight.
func (a *Activities) Request(ctx context.Context, req httpapi.RequestInput) (httpapi.RequestOutput, error) {
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				activity.RecordHeartbeat(ctx)
			}
		}
	}()
	out, err := a.Send(ctx, req)
	if err != nil && errors.Is(ctx.Err(), context.Canceled) && !workerStopping(ctx) {
		return httpapi.RequestOutput{}, temporal.NewCanceledError()
	}
	return out, err
}

// workerStopping reports whether the worker running the activity with ctx is stopping, which also
// ends the activity's context: the attempt then fails as it would have, and is retried, rather
// than ending the activity as cancelled.
func workerStopping(ctx context.Context) bool {
	select {
	case <-activity.GetWorkerStopChannel(ctx):
		return true
	default:
		return false
	}
}
