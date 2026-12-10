package httpconnector

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
)

// runRequestLogging runs Request as runRequest does, at debug level, and returns
// every line it logged, decoded from JSON and as written, and its error.
func runRequestLogging(t *testing.T, a *HTTPActivities, req httpapi.RequestInput) ([]map[string]any, string, error) {
	t.Helper()
	var logs bytes.Buffer
	var ts testsuite.WorkflowTestSuite
	ts.SetLogger(log.NewStructuredLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(a.Request)
	_, err := env.ExecuteActivity(a.Request, req)
	var lines []map[string]any
	for line := range strings.Lines(logs.String()) {
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &m))
		lines = append(lines, m)
	}
	return lines, logs.String(), err
}

// linesWith are the lines whose message is msg.
func linesWith(lines []map[string]any, msg string) []map[string]any {
	var found []map[string]any
	for _, l := range lines {
		if l["msg"] == msg {
			found = append(found, l)
		}
	}
	return found
}

// requireNothingSensitive checks that line, the request's own line, has nothing from
// sensitiveRequest's headers, path, query or body, nor the response's body, and that no line of
// raw, everything logged, has the secret. (The SDK's own line for a failed attempt has the error's
// message, which names the caller's URL as given, as the caller's error does.)
func requireNothingSensitive(t *testing.T, line map[string]any, raw string) {
	t.Helper()
	b, err := json.Marshal(line)
	require.NoError(t, err)
	for _, v := range []string{"header-value", "query-value", "body-value", "response-value", "/items", testSecretVar} {
		require.NotContains(t, string(b), v)
	}
	require.NotContains(t, raw, "s3cr3t-value")
}

// sensitiveRequest names a secret in a header and a query parameter, and has a header, a query and
// a body whose values must never be logged.
func sensitiveRequest(target string) httpapi.RequestInput {
	return httpapi.RequestInput{
		URL:    target + "/items?q=query-value",
		Method: new(httpapi.RequestInputMethodPost),
		Headers: headers(map[string]string{
			"Authorization": testSecretVar,
			"X-Custom":      "header-value",
		}),
		QueryParams: query("key", testSecretVar),
		Body:        new("body-value"),
	}
}

// Each request sent is logged once on completion, at info, with its method, host, status and
// duration, and nothing from its headers, query or body, nor a secret.
func TestSend_LogsEachRequestWithoutSecrets(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t-value")
	srv, _ := countingServer(t, 201, "response-value")
	lines, raw, err := runRequestLogging(t, anySecretHost(newWithWindow(testWindow)), sensitiveRequest(srv.URL))
	require.NoError(t, err)

	got := linesWith(lines, "HTTP request")
	require.Len(t, got, 1, raw)
	u, _ := url.Parse(srv.URL)
	require.Equal(t, "INFO", got[0]["level"])
	require.Equal(t, "POST", got[0]["method"])
	require.Equal(t, u.Host, got[0]["host"])
	require.EqualValues(t, 201, got[0]["status"])
	require.Contains(t, got[0], "durationMillis")
	requireNothingSensitive(t, got[0], raw)
}

// A request that gets no response is logged at warn with the error, and nothing it shouldn't.
func TestSend_LogsTransportErrorWithoutSecrets(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t-value")
	srv, _ := countingServer(t, 200, "")
	srv.Close()
	lines, raw, err := runRequestLogging(t, anySecretHost(newWithWindow(testWindow)), sensitiveRequest(srv.URL))
	require.Error(t, err)

	got := linesWith(lines, "HTTP request failed")
	require.Len(t, got, 1, raw)
	require.Equal(t, "WARN", got[0]["level"])
	require.Equal(t, "POST", got[0]["method"])
	require.EqualValues(t, 0, got[0]["status"])
	require.Contains(t, got[0]["error"], "connection refused")
	requireNothingSensitive(t, got[0], raw)
}
