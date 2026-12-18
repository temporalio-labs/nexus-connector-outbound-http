package github

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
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
	endpoint      = "github-endpoint"
	taskQueue     = "github"
	callerQueue   = "github-caller"
	callerTimeout = 30 * time.Second
)

// callerWorkflow is what a caller writes: a typed call, with no URL or token.
func callerWorkflow(ctx workflow.Context, in ReleaseInput) (Release, error) {
	var r Release
	err := workflow.NewNexusClient(endpoint, ServiceName).
		ExecuteOperation(ctx, GetLatestRelease, in, workflow.NexusOperationOptions{ScheduleToCloseTimeout: callerTimeout}).
		Get(ctx, &r)
	return r, err
}

func TestRequest_TokenOnlyWhenSet(t *testing.T) {
	in := ReleaseInput{Owner: "temporalio", Repo: "temporal"}
	without := (&Activities{baseURL: apiURL}).request(in)
	require.Equal(t, "https://api.github.com/repos/temporalio/temporal/releases/latest", without.URL)
	require.NotContains(t, without.Headers.AdditionalProperties, "Authorization")
	with := (&Activities{baseURL: apiURL, useToken: true}).request(in)
	require.Equal(t, tokenVar, with.Headers.AdditionalProperties["Authorization"])
}

// TestEndToEnd runs the typed connector, with no token, and a caller on a dev server against a
// fake of GitHub's latest-release endpoint. It needs the temporal CLI on the PATH.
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

	var limited atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			http.Error(w, "unexpected token", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/repos/temporalio/temporal/releases/latest":
		case "/repos/limited/repo/releases/latest":
			// The first request hits GitHub's primary rate limit, which resets in a second.
			if limited.Add(1) == 1 {
				w.Header().Set("X-Ratelimit-Remaining", "0")
				w.Header().Set("X-Ratelimit-Reset", strconv.FormatInt(time.Now().Add(time.Second).Unix(), 10))
				http.Error(w, `{"message": "API rate limit exceeded"}`, http.StatusForbidden)
				return
			}
		default:
			http.Error(w, `{"message": "Not Found"}`, http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"tag_name": "v1.2.3", "name": "v1.2.3", "published_at": "2026-01-02T03:04:05Z",
			"html_url": "https://github.com/temporalio/temporal/releases/tag/v1.2.3"}`))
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

	// The typed connector, loaded as the worker loads it, calling the fake instead of GitHub.
	t.Setenv(runner.TaskQueueEnvVar, taskQueue)
	t.Setenv(httpconnector.AllowedDomainsEnvVar, "127.0.0.1")
	t.Setenv(httpconnector.AllowHTTPEnvVar, "true")
	t.Setenv(httpconnector.AttemptTimeoutEnvVar, "10")
	vals, err := runner.OutboundSettings(OutboundProgram).Load(settings.OS())
	require.NoError(t, err)
	inst := OutboundProgram.NewConnector().(*Activities)
	require.NoError(t, inst.ConfigureConnector(vals, settings.OS()))
	inst.baseURL = api.URL
	w := worker.New(c, taskQueue, worker.Options{})
	inst.RegisterNexusOperationHandlers(w)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	cw := worker.New(c, callerQueue, worker.Options{})
	cw.RegisterWorkflow(callerWorkflow)
	require.NoError(t, cw.Start())
	t.Cleanup(cw.Stop)

	call := func(owner, repo string) (Release, error) {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: callerQueue}, callerWorkflow, ReleaseInput{Owner: owner, Repo: repo})
		require.NoError(t, err)
		var r Release
		err = run.Get(ctx, &r)
		return r, err
	}
	want := Release{
		Tag: "v1.2.3", Name: "v1.2.3", PublishedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		URL: "https://github.com/temporalio/temporal/releases/tag/v1.2.3",
	}

	t.Run("latest release", func(t *testing.T) {
		r, err := call("temporalio", "temporal")
		require.NoError(t, err)
		require.Equal(t, want, r)
	})

	t.Run("404 is the typed connector's own error", func(t *testing.T) {
		_, err := call("temporalio", "no-such-repo")
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		require.Equal(t, ReleaseNotFound, appErr.Type())
		require.True(t, appErr.NonRetryable())
	})

	t.Run("rate limit 403 is retried after the reset", func(t *testing.T) {
		r, err := call("limited", "repo")
		require.NoError(t, err)
		require.Equal(t, want, r)
		require.EqualValues(t, 2, limited.Load())
	})
}
