package connector

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
)

// The startup log, which the runner writes before connecting to Temporal, lists the HTTP
// connector's settings as given, marking defaults, names secrets but never their values, and
// includes VerifyConfigurationValues' warnings.
func TestStartupLog(t *testing.T) {
	env := settings.Map{
		"TEMPORAL_CONFIG_FILE":                   filepath.Join(t.TempDir(), "none.toml"),
		"TEMPORAL_NAMESPACE":                     "connectors",
		"TEMPORAL_ADDRESS":                       "127.0.0.1:1", // nothing answers: it stops once the log is written
		runner.TaskQueueEnvVar:                   "nexus-connector-outbound-http",
		httpconnector.AllowedDomainsEnvVar:       "api.payments.example",
		httpconnector.AttemptTimeoutEnvVar:       "60",
		httpconnector.MaxDurationEnvVar:          "1", // shorter than one attempt plus 10s: a warning
		"HTTP_CONNECTOR_SECRET_PAYMENTS":         "sk_live_never_logged",
		"HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS": "api.payments.example",
	}
	var log bytes.Buffer
	err := runner.RunOutbound(context.Background(), OutboundProgram, env, &log)
	require.ErrorContains(t, err, "Failed to connect to Temporal")
	got := log.String()
	for _, want := range []string{
		`NEXUS_TASK_QUEUE                        nexus-connector-outbound-http`,
		`HTTP_CONNECTOR_ALLOWED_DOMAINS          api.payments.example`,
		`HTTP_CONNECTOR_SECRET_PAYMENTS          set (hidden)`,
		`HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS  api.payments.example`,
		`HTTP_CONNECTOR_ALLOW_REDIRECTS          false (default)`,
		`HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS  60`,
		`HTTP_CONNECTOR_MAX_DURATION_MINUTES     1`,
		`Take Nexus requests on the task queue "nexus-connector-outbound-http"`,
		"Warning: HTTP_CONNECTOR_MAX_DURATION_MINUTES (1m0s) is shorter than one attempt",
	} {
		require.Contains(t, got, want)
	}
	require.NotContains(t, got, "sk_live_never_logged")
	require.NotContains(t, got, "invalid")
}

// A secret too short to redact safely stops the Outbound Connector at startup, named in its
// problems, never shown.
func TestStartupLog_ShortSecretStopsIt(t *testing.T) {
	env := settings.Map{
		"TEMPORAL_CONFIG_FILE":                filepath.Join(t.TempDir(), "none.toml"),
		"TEMPORAL_NAMESPACE":                  "connectors",
		"TEMPORAL_ADDRESS":                    "127.0.0.1:1",
		runner.TaskQueueEnvVar:                "nexus-connector-outbound-http",
		httpconnector.AllowedDomainsEnvVar:    "api.payments.example",
		"HTTP_CONNECTOR_SECRET_SHORT":         "s3cr",
		"HTTP_CONNECTOR_SECRET_SHORT_DOMAINS": "api.payments.example",
	}
	var log bytes.Buffer
	err := runner.RunOutbound(context.Background(), OutboundProgram, env, &log)
	require.ErrorContains(t, err, "HTTP_CONNECTOR_SECRET_SHORT is shorter than 8 characters")
	require.NotContains(t, err.Error()+log.String(), "s3cr")
}
