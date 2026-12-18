package testcaller_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/connector"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector/httpcaller"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/temporalclient"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/test/codectest"
	"github.com/temporalio/nexus-connector-outbound-http/testcaller"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// The Outbound Connector's namespace and task queue in these tests. Neither has a default.
const (
	connectorNamespace = "connectors"
	connectorTaskQueue = "nexus-connector-outbound-http"
)

// TestEndToEnd runs the Outbound Connector and the test caller in separate namespaces on a dev server, as
// the README describes, and makes requests through the Nexus endpoint. It needs the temporal CLI
// on the PATH.
func TestEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := startDevServer(ctx, t)

	connectorClient := server.Client()

	// The httptest servers listen on 127.0.0.1, so only they are allowed.
	t.Setenv(httpconnector.AllowedDomainsEnvVar, "127.0.0.1")
	t.Setenv(httpconnector.AllowHTTPEnvVar, "true")
	// Attempts of 10s, so requests of 5s, and callers need at least 10s + 10s margin.
	t.Setenv(httpconnector.AttemptTimeoutEnvVar, "10")
	// One secret may go to the httptest servers, the other only to a host they aren't.
	t.Setenv(httpconnector.SecretEnvPrefix+"LOCAL", "l0cal")
	t.Setenv(httpconnector.SecretEnvPrefix+"LOCAL"+httpconnector.SecretDomainsSuffix, "127.0.0.1")
	t.Setenv(httpconnector.SecretEnvPrefix+"ELSEWHERE", "elsewh3re")
	t.Setenv(httpconnector.SecretEnvPrefix+"ELSEWHERE"+httpconnector.SecretDomainsSuffix, "api.example.com")
	connectorWorker := worker.New(connectorClient, connectorTaskQueue, worker.Options{})
	registerConnector(t, connectorWorker)
	require.NoError(t, connectorWorker.Start())
	t.Cleanup(connectorWorker.Stop)

	callerClient, err := client.Dial(client.Options{HostPort: server.FrontendHostPort(), Namespace: testcaller.Namespace})
	require.NoError(t, err)
	t.Cleanup(callerClient.Close)
	callerWorker := worker.New(callerClient, testcaller.TaskQueue, worker.Options{})
	callerWorker.RegisterWorkflow(testcaller.CallerWorkflow)
	require.NoError(t, callerWorker.Start())
	t.Cleanup(callerWorker.Stop)

	// callWithTimeout runs CallerWorkflow with a Nexus operation timeout; call, with none.
	callWithTimeout := func(t *testing.T, req httpapi.RequestInput, timeout time.Duration) (httpapi.RequestOutput, error) {
		t.Helper()
		run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue}, testcaller.CallerWorkflow, req, timeout)
		require.NoError(t, err)
		var resp httpapi.RequestOutput
		err = run.Get(ctx, &resp)
		return resp, err
	}
	call := func(t *testing.T, req httpapi.RequestInput) (httpapi.RequestOutput, error) {
		t.Helper()
		return callWithTimeout(t, req, 0)
	}

	t.Run("success", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "echo "+r.URL.Query().Get("q")+" "+r.Header.Get("X-H"))
		}))
		defer srv.Close()

		resp, err := call(t, httpapi.RequestInput{
			URL:         srv.URL,
			QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"q": "one"}},
			Headers:     &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"X-H": "two"}},
		})
		require.NoError(t, err)
		require.Equal(t, int64(200), resp.StatusCode)
		require.Equal(t, "echo one two", resp.Body)
	})

	// The server waits the retry policy's 5s before the second attempt.
	t.Run("retryable failure is retried after 5s", func(t *testing.T) {
		var mu sync.Mutex
		var times []time.Time
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			times = append(times, time.Now())
			n := len(times)
			mu.Unlock()
			if n == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, "second time")
		}))
		defer srv.Close()

		resp, err := call(t, httpapi.RequestInput{URL: srv.URL})
		require.NoError(t, err)
		require.Equal(t, "second time", resp.Body)
		mu.Lock()
		defer mu.Unlock()
		require.Len(t, times, 2)
		require.InDelta(t, 5*time.Second, times[1].Sub(times[0]), float64(time.Second))
	})

	t.Run("retries stop before the caller's timeout, with the Outbound Connector's error", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		// The Outbound Connector retries for 25s - 10s margin = 15s: attempts at 0s and 5s, then the next
		// 15s wait doesn't fit, so it fails with the last 503. Had it kept retrying, the caller
		// would time out at 25s with no ApplicationError.
		const timeout = 25 * time.Second
		start := time.Now()
		_, err := callWithTimeout(t, httpapi.RequestInput{URL: srv.URL}, timeout)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		require.Equal(t, httpcaller.ErrorTypeHTTPError, appErr.Type())
		require.False(t, appErr.NonRetryable())
		require.Contains(t, appErr.Message(), "returned status 503")
		var out httpapi.RequestOutput
		require.NoError(t, appErr.Details(&out))
		require.Equal(t, int64(503), out.StatusCode)
		require.Less(t, time.Since(start), timeout)
		require.Equal(t, int32(2), hits.Load())
	})

	t.Run("client error reaches the caller with the response", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "no such thing")
		}))
		defer srv.Close()

		_, err := call(t, httpapi.RequestInput{URL: srv.URL})
		var opErr *temporal.NexusOperationError
		require.ErrorAs(t, err, &opErr)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		require.Equal(t, httpcaller.ErrorTypeHTTPError, appErr.Type())
		require.True(t, appErr.NonRetryable())
		var resp httpapi.RequestOutput
		require.NoError(t, appErr.Details(&resp))
		require.Equal(t, int64(404), resp.StatusCode)
		require.Equal(t, "no such thing", resp.Body)
		require.Equal(t, int32(1), hits.Load(), "a client error must not be retried")
	})

	t.Run("caller timeout too short for one attempt is rejected", func(t *testing.T) {
		// One 10s attempt plus the 10s margin is more than 15s.
		_, err := callWithTimeout(t, httpapi.RequestInput{URL: "http://127.0.0.1:1/never"}, 15*time.Second)
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, err, &handlerErr)
		require.Equal(t, nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		requireRejected(t, appErr)
		require.Contains(t, appErr.Message(), "which leaves no time for an attempt: it needs at least one attempt (10s) plus 10s")
		require.Contains(t, appErr.Message(), "(one attempt's time is "+httpconnector.AttemptTimeoutEnvVar+")")
	})

	t.Run("invalid request fails when the operation starts", func(t *testing.T) {
		_, err := call(t, httpapi.RequestInput{URL: "ftp://example.com/file"})
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, err, &handlerErr)
		require.Equal(t, nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		requireRejected(t, appErr)
		require.Contains(t, appErr.Message(), "scheme must be http or https")
	})

	t.Run("secret is sent to a host in its list", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, r.Header.Get("Authorization"))
		}))
		defer srv.Close()
		resp, err := call(t, httpapi.RequestInput{URL: srv.URL, Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"Authorization": httpconnector.SecretEnvPrefix + "LOCAL"},
		}})
		require.NoError(t, err)
		// The server got the key; the Outbound Connector redacts it where the server echoes it back.
		require.Equal(t, "Bearer [REDACTED]", resp.Body)
	})

	t.Run("secret not sent to a host outside its list, rejected when the operation starts", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
		defer srv.Close()
		_, err := call(t, httpapi.RequestInput{URL: srv.URL, Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"X-Api-Key": httpconnector.SecretEnvPrefix + "ELSEWHERE"},
		}})
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, err, &handlerErr)
		require.Equal(t, nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		requireRejected(t, appErr)
		require.Contains(t, appErr.Message(), httpconnector.SecretEnvPrefix+`ELSEWHERE may not be sent to "127.0.0.1"`)
		require.NotContains(t, appErr.Message(), "elsewh3re")
		require.Zero(t, hits.Load(), "nothing sent")
	})

	// The response can't be returned as the contract's string body, so the call fails, not
	// retried, saying the server received the request.
	t.Run("non-text response fails, saying the request was received", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write([]byte{0x89, 'P', 'N', 'G', 0xff, 0x00})
		}))
		defer srv.Close()

		_, err := call(t, httpapi.RequestInput{URL: srv.URL})
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		require.True(t, appErr.NonRetryable())
		require.Contains(t, appErr.Message(), "received the request and answered with status 200, but the response body isn't text")
		var out httpapi.RequestOutput
		require.NoError(t, appErr.Details(&out))
		require.Equal(t, int64(200), out.StatusCode)
		require.Equal(t, []string{"image/png"}, out.Headers.AdditionalProperties["Content-Type"])
		require.Empty(t, out.Body)
		require.Equal(t, int32(1), hits.Load(), "not retried")
	})

	// The secrets rule end to end: a secret name in a header or query parameter is replaced with
	// the key in place; Authorization that is only the name gets Bearer; Basic user:NAME is encoded.
	t.Run("secrets are filled in place", func(t *testing.T) {
		type seen struct{ auth, user, pass, key, query string }
		got := make(chan seen, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			u, p, _ := r.BasicAuth()
			got <- seen{r.Header.Get("Authorization"), u, p, r.Header.Get("X-Api-Key"), r.URL.Query().Get("key")}
		}))
		defer srv.Close()
		local := httpconnector.SecretEnvPrefix + "LOCAL"

		_, err := call(t, httpapi.RequestInput{
			URL:         srv.URL,
			Headers:     &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"Authorization": local, "X-Api-Key": "k-" + local}},
			QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"key": local}},
		})
		require.NoError(t, err)
		require.Equal(t, seen{auth: "Bearer l0cal", key: "k-l0cal", query: "l0cal"}, <-got)

		_, err = call(t, httpapi.RequestInput{URL: srv.URL, Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"Authorization": "Basic bob:" + local},
		}})
		require.NoError(t, err)
		s := <-got
		require.Equal(t, "bob", s.user)
		require.Equal(t, "l0cal", s.pass)
	})

	t.Run("domain not allowed fails when the operation starts", func(t *testing.T) {
		_, err := call(t, httpapi.RequestInput{URL: "https://example.com/file"})
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, err, &handlerErr)
		require.Equal(t, nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr)
		requireRejected(t, appErr)
		require.Contains(t, appErr.Message(), `domain "example.com" is not on the Outbound Connector's list of allowed domains`)
	})
}

// requireRejected asserts that appErr, the cause of a BAD_REQUEST handler error, is a
// non-retryable InvalidRequest ApplicationError with an empty RequestOutput (StatusCode 0) as its
// detail.
func requireRejected(t *testing.T, appErr *temporal.ApplicationError) {
	t.Helper()
	require.Equal(t, httpcaller.ErrorTypeInvalidRequest, appErr.Type())
	require.True(t, appErr.NonRetryable())
	var out httpapi.RequestOutput
	require.NoError(t, appErr.Details(&out))
	require.Zero(t, out.StatusCode, "no response")
	require.Empty(t, out.Status)
	require.Empty(t, out.Body)
}

// startDevServer starts a dev server with the temporal CLI, with the Outbound Connector's namespace
// and the test caller's, and creates the endpoint to the Outbound Connector's task queue. It skips
// the test with -short or without the CLI on the PATH.
func startDevServer(ctx context.Context, t *testing.T) *testsuite.DevServer {
	t.Helper()
	if testing.Short() {
		t.Skip("starts a dev server")
	}
	cli, err := exec.LookPath("temporal")
	if err != nil {
		t.Skip("the temporal CLI is not on the PATH")
	}
	server, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  cli,
		ClientOptions: &client.Options{Namespace: connectorNamespace},
		ExtraArgs: []string{
			"--namespace", testcaller.Namespace,
			"--dynamic-config-value", "activity.enableCallbacks=true",
			// For the drop-in client in activities (httpcaller.NewActivityClient).
			"--dynamic-config-value", "nexusoperation.enableStandalone=true",
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Stop() })

	_, err = server.Client().OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: testcaller.EndpointName,
			Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{
				Namespace: connectorNamespace,
				TaskQueue: connectorTaskQueue,
			}}},
		},
	})
	require.NoError(t, err)
	return server
}

// TestEndToEnd_EncryptedRequest runs the Outbound Connector with a payload codec server set, as
// temporalclient.Options applies TEMPORAL_CODEC_ENDPOINT, and the test caller encrypting with the same key,
// as the demo does with DEMO_ENCRYPTION_KEY. The request works, and Temporal holds only ciphertext.
func TestEndToEnd_EncryptedRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := startDevServer(ctx, t)
	t.Setenv(httpconnector.AllowedDomainsEnvVar, "127.0.0.1")
	t.Setenv(httpconnector.AllowHTTPEnvVar, "true")

	// The Outbound Connector's client options, loaded as it loads them, with the codec server set
	// as it would be in its environment.
	env := codectest.Server(t)
	env["TEMPORAL_NAMESPACE"] = connectorNamespace
	opts, err := temporalclient.Options(env)
	require.NoError(t, err)
	require.Equal(t, connectorNamespace, opts.Namespace)
	connectorClient, err := client.NewClientFromExisting(server.Client(), opts)
	require.NoError(t, err)
	t.Cleanup(connectorClient.Close)
	connectorWorker := worker.New(connectorClient, connectorTaskQueue, worker.Options{})
	registerConnector(t, connectorWorker)
	require.NoError(t, connectorWorker.Start())
	t.Cleanup(connectorWorker.Stop)

	// The caller, encrypting with the same key.
	callerClient := codectest.WithDemoCodec(t, server.Client(), testcaller.Namespace)
	callerWorker := worker.New(callerClient, testcaller.TaskQueue, worker.Options{})
	callerWorker.RegisterWorkflow(testcaller.CallerWorkflow)
	require.NoError(t, callerWorker.Start())
	t.Cleanup(callerWorker.Stop)

	const body, reply, errorBody = "plaintext request body", "plaintext response body", "plaintext error body"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/missing" {
			http.Error(w, errorBody, http.StatusNotFound)
			return
		}
		got, _ := io.ReadAll(r.Body)
		_, _ = io.WriteString(w, reply+" to "+string(got))
	}))
	defer srv.Close()
	run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue},
		testcaller.CallerWorkflow, httpapi.RequestInput{URL: srv.URL, Method: new(httpapi.RequestInputMethodPost), Body: new(body)}, time.Duration(0))
	require.NoError(t, err)
	var resp httpapi.RequestOutput
	require.NoError(t, run.Get(ctx, &resp))
	require.Equal(t, reply+" to "+body, resp.Body)

	// In Temporal, the Nexus operation's input and result are ciphertext.
	history := callerClient.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, 0)
	var scheduled *historypb.NexusOperationScheduledEventAttributes
	var completed *historypb.NexusOperationCompletedEventAttributes
	for history.HasNext() {
		event, err := history.Next()
		require.NoError(t, err)
		if a := event.GetNexusOperationScheduledEventAttributes(); a != nil {
			scheduled = a
		}
		if a := event.GetNexusOperationCompletedEventAttributes(); a != nil {
			completed = a
		}
	}
	require.NotNil(t, scheduled, "no Nexus operation in the caller's history")
	codectest.RequireEncrypted(t, scheduled.GetInput(), body)
	require.NotNil(t, completed, "the Nexus operation didn't complete")
	codectest.RequireEncrypted(t, completed.GetResult(), reply)

	// So are the standalone activity's, whose ID comes from the Nexus request ID.
	activityDesc, err := server.Client().WorkflowService().DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace: connectorNamespace, ActivityId: "http-" + scheduled.GetRequestId(), IncludeInput: true, IncludeOutcome: true,
	})
	require.NoError(t, err)
	require.Len(t, activityDesc.GetInput().GetPayloads(), 1)
	codectest.RequireEncrypted(t, activityDesc.GetInput().GetPayloads()[0], body)
	require.Len(t, activityDesc.GetOutcome().GetResult().GetPayloads(), 1)
	codectest.RequireEncrypted(t, activityDesc.GetOutcome().GetResult().GetPayloads()[0], reply)

	// A failed request's error is ciphertext too: its details (status, headers, body) and its
	// message, which names the URL. The caller, with the same codec, reads the message.
	run, err = callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue},
		testcaller.CallerWorkflow, httpapi.RequestInput{URL: srv.URL + "/missing"}, time.Duration(0))
	require.NoError(t, err)
	runErr := run.Get(ctx, nil)
	require.ErrorContains(t, runErr, "/missing", "the caller reads the decrypted message")
	history = callerClient.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, 0)
	var details []*commonpb.Payload
	appFailures := 0
	for history.HasNext() {
		event, err := history.Next()
		require.NoError(t, err)
		for f := event.GetNexusOperationFailedEventAttributes().GetFailure(); f != nil; f = f.GetCause() {
			if f.GetApplicationFailureInfo() == nil {
				continue
			}
			appFailures++
			require.Equal(t, "Encoded failure", f.GetMessage(), "the error message is stored in plaintext")
			codectest.RequireEncrypted(t, f.GetEncodedAttributes(), "/missing")
			details = append(details, f.GetApplicationFailureInfo().GetDetails().GetPayloads()...)
		}
	}
	require.Positive(t, appFailures, "the failed operation has no application error")
	require.NotEmpty(t, details, "the failed operation's error has no details")
	for _, d := range details {
		codectest.RequireEncrypted(t, d, errorBody)
	}
}

// registerConnector registers the Outbound Connector on w, configured from the process's
// environment as the program configures itself.
func registerConnector(t *testing.T, w worker.Registry) {
	t.Helper()
	t.Setenv(runner.TaskQueueEnvVar, connectorTaskQueue)
	vals, err := runner.OutboundSettings(connector.OutboundProgram).Load(settings.OS())
	require.NoError(t, err)
	conn := connector.OutboundProgram.NewConnector()
	require.NoError(t, conn.ConfigureConnector(vals, settings.OS()))
	conn.RegisterNexusOperationHandlers(w)
}

// TestEndToEnd_CallingForms calls the Outbound Connector each way a Go caller can: DemoWorkflow
// with the calling plugin, the drop-in http.Client in workflow code and Nexus directly (and
// replays its history); and the drop-in client in activities whose retries rejoin their first
// attempt's operations instead of sending again.
func TestEndToEnd_CallingForms(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := startDevServer(ctx, t)

	t.Setenv(httpconnector.AllowedDomainsEnvVar, "127.0.0.1")
	t.Setenv(httpconnector.AllowHTTPEnvVar, "true")
	t.Setenv(httpconnector.AttemptTimeoutEnvVar, "10")
	connectorWorker := worker.New(server.Client(), connectorTaskQueue, worker.Options{})
	registerConnector(t, connectorWorker)
	require.NoError(t, connectorWorker.Start())
	t.Cleanup(connectorWorker.Stop)

	callerClient, err := client.Dial(client.Options{HostPort: server.FrontendHostPort(), Namespace: testcaller.Namespace})
	require.NoError(t, err)
	t.Cleanup(callerClient.Close)
	callerWorker := worker.New(callerClient, testcaller.TaskQueue, worker.Options{
		Plugins: []worker.Plugin{httpcaller.Plugin(testcaller.EndpointName)},
	})
	callerWorker.RegisterWorkflow(testcaller.DemoWorkflow)
	callerWorker.RegisterWorkflow(fetchWorkflow)
	callerWorker.RegisterActivity(fetchTwice)
	callerWorker.RegisterActivity(fetchReordered)
	callerWorker.RegisterActivity(fetchUntil200)
	callerWorker.RegisterWorkflow(pollWorkflow)
	callerWorker.RegisterActivity(fetchOnce)
	callerWorker.RegisterWorkflow(largeRequestWorkflow)
	callerWorker.RegisterWorkflow(refusedWorkflow)
	callerWorker.RegisterActivity(fetchRefused)
	callerWorker.RegisterActivity(fetchResponse)
	require.NoError(t, callerWorker.Start())
	t.Cleanup(callerWorker.Stop)

	// counting answers "<path><via> #<n>", n counting the requests with that path and via query
	// parameter, and 404 for /missing and for the first request to /flaky.
	counting := func(t *testing.T) (*httptest.Server, func(key string) int) {
		var mu sync.Mutex
		hits := map[string]int{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.URL.Path + r.URL.Query().Get("via")
			mu.Lock()
			hits[key]++
			n := hits[key]
			mu.Unlock()
			if r.URL.Path == "/missing" || (r.URL.Path == "/flaky" && n == 1) {
				http.Error(w, "no such thing", http.StatusNotFound)
				return
			}
			_, _ = fmt.Fprintf(w, "%s #%d", key, n)
		}))
		t.Cleanup(srv.Close)
		return srv, func(key string) int {
			mu.Lock()
			defer mu.Unlock()
			return hits[key]
		}
	}

	t.Run("a workflow calls three ways, and its history replays", func(t *testing.T) {
		srv, hits := counting(t)
		run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue},
			testcaller.DemoWorkflow, srv.URL+"/demo")
		require.NoError(t, err)
		var result testcaller.DemoResult
		require.NoError(t, run.Get(ctx, &result))
		require.Equal(t, testcaller.DemoResult{
			Plugin: "200 OK: /demoplugin #1",
			DropIn: "200 OK: /demodrop-in #1",
			Direct: "200 OK: /demodirect #1",
		}, result)
		for _, via := range []string{"plugin", "drop-in", "direct"} {
			require.Equal(t, 1, hits("/demo"+via), via)
		}

		// The recorded history replays without a nondeterminism error, so the drop-in client is
		// replay-safe in workflow code.
		history := &historypb.History{}
		iter := callerClient.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, 0)
		for iter.HasNext() {
			event, err := iter.Next()
			require.NoError(t, err)
			history.Events = append(history.Events, event)
		}
		replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{
			Plugins: []worker.Plugin{httpcaller.Plugin(testcaller.EndpointName)},
		})
		require.NoError(t, err)
		replayer.RegisterWorkflow(testcaller.DemoWorkflow)
		require.NoError(t, replayer.ReplayWorkflowHistory(nil, history))
	})

	t.Run("a retried activity rejoins its operations instead of sending again", func(t *testing.T) {
		srv, hits := counting(t)
		run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue}, fetchWorkflow, srv.URL, "")
		require.NoError(t, err)
		var got []string
		require.NoError(t, run.Get(ctx, &got))
		// The second attempt got the first attempt's responses, and each request was sent once.
		require.Equal(t, []string{"/first #1", "/second #1"}, got)
		require.Equal(t, 1, hits("/first"))
		require.Equal(t, 1, hits("/second"))
	})

	t.Run("a retry that makes its requests in another order gets each request's own response", func(t *testing.T) {
		srv, hits := counting(t)
		run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue},
			fetchWorkflow, srv.URL, "fetchReordered")
		require.NoError(t, err)
		var got []string
		require.NoError(t, run.Get(ctx, &got))
		// The second attempt asked for /b first: it got /b's response, not /a's.
		require.Equal(t, []string{"/b #1", "/a #1"}, got)
		require.Equal(t, 1, hits("/a"))
		require.Equal(t, 1, hits("/b"))
	})

	t.Run("a retry sends a request again when its earlier operation failed", func(t *testing.T) {
		srv, hits := counting(t)
		run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue},
			fetchWorkflow, srv.URL, "fetchUntil200")
		require.NoError(t, err)
		var got []string
		require.NoError(t, run.Get(ctx, &got))
		// The first attempt got a 404, a failed operation; the retry started a new one.
		require.Equal(t, []string{"/flaky #2"}, got)
		require.Equal(t, 2, hits("/flaky"))
	})

	t.Run("an activity ID the workflow reuses sends each request", func(t *testing.T) {
		srv, hits := counting(t)
		run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue},
			pollWorkflow, srv.URL+"/poll")
		require.NoError(t, err)
		var got []string
		require.NoError(t, run.Get(ctx, &got))
		require.Equal(t, []string{"/poll #1", "/poll #2"}, got)
		require.Equal(t, 2, hits("/poll"))
	})

	t.Run("a workflow's request too large once encoded fails in the workflow", func(t *testing.T) {
		// Without the client's check, the server rejects the workflow task, which is retried until
		// the run times out, and the workflow never sees an error.
		run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			TaskQueue: testcaller.TaskQueue, WorkflowRunTimeout: 20 * time.Second,
		}, largeRequestWorkflow, "http://127.0.0.1:1/upload")
		require.NoError(t, err)
		var got string
		require.NoError(t, run.Get(ctx, &got))
		require.Contains(t, got, "bytes once encoded, more than the")
	})

	t.Run("an activity returning ActivityError isn't retried; returning the error as it is, it is", func(t *testing.T) {
		for _, tc := range []struct {
			wrap     bool
			attempts int32
		}{{true, 1}, {false, 3}} {
			refusedAttempts.Store(0)
			run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue}, refusedWorkflow, tc.wrap)
			require.NoError(t, err)
			err = run.Get(ctx, nil)
			require.ErrorContains(t, err, "not on the Outbound Connector's list of allowed domains", "wrap %v", tc.wrap)
			require.Equal(t, tc.attempts, refusedAttempts.Load(), "wrap %v", tc.wrap)
		}
	})

	t.Run("a final HTTP failure is a response, not an error", func(t *testing.T) {
		srv, hits := counting(t)
		run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: testcaller.TaskQueue},
			fetchWorkflow, srv.URL+"/missing", "fetchResponse")
		require.NoError(t, err)
		var got []string
		require.NoError(t, run.Get(ctx, &got))
		require.Equal(t, []string{"404 Not Found", "no such thing\n"}, got)
		require.Equal(t, 1, hits("/missing"), "not retried")
	})
}

// fetchWorkflow runs the activity named by activityName, fetchTwice by default, retrying it once
// it fails.
func fetchWorkflow(ctx workflow.Context, url string, activityName string) ([]string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute, // at least one Outbound Connector attempt (10s here) plus 10s
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second},
	})
	if activityName == "" {
		activityName = "fetchTwice"
	}
	var got []string
	err := workflow.ExecuteActivity(ctx, activityName, url).Get(ctx, &got)
	return got, err
}

// fetch GETs url with hc and returns its body.
func fetch(ctx context.Context, hc *http.Client, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}

// fetchReordered GETs url's /a then /b on its first attempt, which then fails, and /b then /a on
// the next.
func fetchReordered(ctx context.Context, url string) ([]string, error) {
	hc := httpcaller.NewActivityClient(ctx)
	paths := []string{"/a", "/b"}
	if activity.GetInfo(ctx).Attempt > 1 {
		paths = []string{"/b", "/a"}
	}
	var got []string
	for _, path := range paths {
		body, err := fetch(ctx, hc, url+path)
		if err != nil {
			return nil, err
		}
		got = append(got, body)
	}
	if activity.GetInfo(ctx).Attempt == 1 {
		return nil, errors.New("the first attempt fails after its requests")
	}
	return got, nil
}

// fetchUntil200 GETs url's /flaky, which answers 404 the first time, and fails the attempt on
// anything but a 200.
func fetchUntil200(ctx context.Context, url string) ([]string, error) {
	// Not fetch, which doesn't return the status.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/flaky", nil)
	if err != nil {
		return nil, err
	}
	resp, err := httpcaller.NewActivityClient(ctx).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("got %d", resp.StatusCode)
	}
	return []string{string(body)}, nil
}

// pollWorkflow runs fetchOnce twice, one after the other, with the same activity ID, as a polling
// loop with an ID of its own choosing would.
func pollWorkflow(ctx workflow.Context, url string) ([]string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ActivityID:          "poll",
		StartToCloseTimeout: time.Minute,
	})
	var got []string
	for range 2 {
		var body string
		if err := workflow.ExecuteActivity(ctx, fetchOnce, url).Get(ctx, &body); err != nil {
			return nil, err
		}
		got = append(got, body)
	}
	return got, nil
}

// fetchOnce GETs url with the drop-in client.
func fetchOnce(ctx context.Context, url string) (string, error) {
	return fetch(ctx, httpcaller.NewActivityClient(ctx), url)
}

// fetchTwice GETs url's /first and /second with the drop-in client, then fails its first attempt,
// so the second makes the same requests.
func fetchTwice(ctx context.Context, url string) ([]string, error) {
	hc := httpcaller.NewActivityClient(ctx)
	var got []string
	for _, path := range []string{"/first", "/second"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+path, nil)
		if err != nil {
			return nil, err
		}
		resp, err := hc.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}
		got = append(got, string(body))
	}
	if activity.GetInfo(ctx).Attempt == 1 {
		return nil, errors.New("the first attempt fails after its requests")
	}
	return got, nil
}

// largeRequestWorkflow POSTs 1.2 MB of '"', 2.4 MB once JSON-encoded, to url with NewWorkflowClient, and
// returns the error it gets as its result.
//
// workflowcheck flags any net/http call in this test package (in package testcaller, DemoWorkflow's
// passes), though the drop-in's requests are Nexus operations and replay-safe: TestEndToEnd_CallingForms
// replays DemoWorkflow's history to prove it.
//
//workflowcheck:ignore
func largeRequestWorkflow(ctx workflow.Context, url string) (string, error) {
	_, err := httpcaller.NewWorkflowClient(ctx).Post(url, "text/plain", strings.NewReader(strings.Repeat(`"`, 1_200_000)))
	if err == nil {
		return "", errors.New("the request was sent")
	}
	return err.Error(), nil
}

// refusedAttempts counts fetchRefused's attempts.
var refusedAttempts atomic.Int32

// refusedWorkflow runs fetchRefused with up to 3 attempts.
func refusedWorkflow(ctx workflow.Context, wrap bool) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond, MaximumAttempts: 3},
	})
	return workflow.ExecuteActivity(ctx, fetchRefused, wrap).Get(ctx, nil)
}

// fetchRefused GETs a host the Outbound Connector doesn't allow, and returns the error through
// httpcaller.ActivityError if wrap, else as it is.
func fetchRefused(ctx context.Context, wrap bool) error {
	refusedAttempts.Add(1)
	_, err := fetch(ctx, httpcaller.NewActivityClient(ctx), "https://example.com/")
	if wrap {
		return httpcaller.ActivityError(err)
	}
	return err
}

// fetchResponse GETs url and returns the response's status and body.
func fetchResponse(ctx context.Context, url string) ([]string, error) {
	resp, err := httpcaller.NewActivityClient(ctx).Get(url)
	if err != nil {
		return nil, httpcaller.ActivityError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return []string{resp.Status, string(body)}, err
}
