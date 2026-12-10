package weather

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/nexushost"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const (
	endpoint      = "weather-endpoint"
	taskQueue     = "weather"
	callerQueue   = "weather-caller"
	testKey       = "k3y-for-tests"
	callerTimeout = 30 * time.Second
)

// callerWorkflow is what a caller writes: a typed call, with no URL or key.
func callerWorkflow(ctx workflow.Context, zip string) (Weather, error) {
	var w Weather
	err := workflow.NewNexusClient(endpoint, ServiceName).
		ExecuteOperation(ctx, GetWeatherByZip, WeatherInput{Zip: zip}, workflow.NexusOperationOptions{ScheduleToCloseTimeout: callerTimeout}).
		Get(ctx, &w)
	return w, err
}

// TestEndToEnd runs the wrapper and a caller on a dev server against a fake of the weather API,
// which answers every request with a 200. It needs the temporal CLI on the PATH.
func TestEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a dev server")
	}
	cli, err := exec.LookPath("temporal")
	if err != nil {
		t.Skip("the temporal CLI is not on the PATH")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	var sent atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sent.Add(1)
		if r.Header.Get("X-Api-Key") != testKey {
			http.Error(w, "bad key", http.StatusUnauthorized)
			return
		}
		switch r.URL.Query().Get("zip") {
		case "94107":
			_, _ = w.Write([]byte(`{"tempF": 61.5, "conditions": "Fog"}`))
		case "11111":
			_, _ = w.Write([]byte(`{"error": "rate_limited"}`))
		default:
			_, _ = w.Write([]byte(`{"error": "not_found"}`))
		}
	}))
	t.Cleanup(api.Close)

	server, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: cli,
		ExtraArgs:    []string{"--dynamic-config-value", "activity.enableCallbacks=true"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Stop() })
	c := server.Client()
	_, err = c.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpoint,
			Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{
				Namespace: "default", TaskQueue: taskQueue,
			}}},
		},
	})
	require.NoError(t, err)

	// The wrapper, loaded as the worker loads it, calling the fake instead of the real API.
	t.Setenv(nexushost.TaskQueueEnvVar, taskQueue)
	t.Setenv(httpconnector.AllowedDomainsEnvVar, "127.0.0.1")
	t.Setenv(httpconnector.AttemptTimeoutEnvVar, "10")
	t.Setenv(apiKey, testKey)
	t.Setenv(apiKey+httpconnector.SecretDomainsSuffix, "127.0.0.1")
	vals, err := nexushost.Program(Connector{}).Load(settings.OS())
	require.NoError(t, err)
	inst, err := Connector{}.New(vals, settings.OS())
	require.NoError(t, err)
	inst.(*Activities).baseURL = api.URL
	w := worker.New(c, taskQueue, worker.Options{})
	inst.Register(w)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	cw := worker.New(c, callerQueue, worker.Options{})
	cw.RegisterWorkflow(callerWorkflow)
	require.NoError(t, cw.Start())
	t.Cleanup(cw.Stop)

	call := func(zip string) (Weather, error) {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: callerQueue}, callerWorkflow, zip)
		require.NoError(t, err)
		var w Weather
		err = run.Get(ctx, &w)
		return w, err
	}

	t.Run("weather", func(t *testing.T) {
		w, err := call("94107")
		require.NoError(t, err)
		require.Equal(t, Weather{TempF: 61.5, Conditions: "Fog"}, w)
	})

	t.Run("zip not found is the wrapper's own error", func(t *testing.T) {
		_, err := call("00000")
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		require.Equal(t, ZipNotFound, appErr.Type())
		require.True(t, appErr.NonRetryable())
	})

	// Last: the 429 it is treated as holds back every later call with the same key.
	t.Run("rate limit in a 200 is treated as a 429", func(t *testing.T) {
		_, err := call("11111")
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		require.Contains(t, appErr.Error(), "returned status 200, treated as 429")

		before := sent.Load()
		_, err = call("94107")
		require.ErrorContains(t, err, "rate limited (cached)")
		require.Equal(t, before, sent.Load(), "a rate-limited call was sent")
	})
}
