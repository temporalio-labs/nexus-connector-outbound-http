package httpconnector

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/nexushost"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/temporalclient"
)

func TestDescribe(t *testing.T) {
	a := newWithWindow(testWindow)
	a.domains = []string{"api.payments.example", "maps-api.example", "10.0.0.5"}
	a.secretDomains = map[string][]string{
		"HTTP_CONNECTOR_SECRET_PAYMENTS": {"api.payments.example"},
		"HTTP_CONNECTOR_SECRET_MAPS":     {"maps.example", "maps-api.example"},
		"HTTP_CONNECTOR_SECRET_PROXY":    nil,
	}
	require.Equal(t, []string{
		"Only calls to these domains are allowed (HTTP_CONNECTOR_ALLOWED_DOMAINS): api.payments.example, maps-api.example, 10.0.0.5",
		"Secret HTTP_CONNECTOR_SECRET_MAPS may be sent to: maps.example, maps-api.example",
		"Secret HTTP_CONNECTOR_SECRET_PAYMENTS may be sent to: api.payments.example",
		"Secret HTTP_CONNECTOR_SECRET_PROXY may be sent to: any allowed domain (DISABLE ALLOWLIST)",
	}, a.Describe())

	a.domains = nil
	a.secretDomains = map[string][]string{"HTTP_CONNECTOR_SECRET_PROXY": nil}
	require.Equal(t, []string{
		`Calls to any domain are allowed: the allowlist is disabled (HTTP_CONNECTOR_ALLOWED_DOMAINS is "DISABLE ALLOWLIST")`,
		"Secret HTTP_CONNECTOR_SECRET_PROXY may be sent to: any host (DISABLE ALLOWLIST)",
	}, a.Describe())

	a.secretDomains = map[string][]string{}
	require.Equal(t, "Secrets: none", a.Describe()[1])
}

// Describe names secrets and domains, never a secret's value.
func TestDescribe_NoSecretValues(t *testing.T) {
	a := New(Config{
		AllowedDomains: []string{"api.payments.example"},
		SecretDomains:  map[string][]string{"HTTP_CONNECTOR_SECRET_DESCRIBE": {"api.payments.example"}},
	}, settings.Map{"HTTP_CONNECTOR_SECRET_DESCRIBE": "sk_live_never_logged"})
	for _, line := range a.Describe() {
		require.NotContains(t, line, "sk_live_never_logged")
	}
	require.Contains(t, a.Describe(), "Secret HTTP_CONNECTOR_SECRET_DESCRIBE may be sent to: api.payments.example")
}

// The startup report, as nexushost logs it, lists the settings, marking defaults, the Temporal connection, and what the
// Outbound Connector will do, naming secrets but never their values.
func TestReport(t *testing.T) {
	env := settings.Map{
		"TEMPORAL_CONFIG_FILE":                   filepath.Join(t.TempDir(), "none.toml"),
		"TEMPORAL_NAMESPACE":                     "connectors",
		"NEXUS_TASK_QUEUE":                       "nexus-connector-outbound-http",
		AllowedDomainsEnvVar:                     "api.payments.example",
		AttemptTimeoutEnvVar:                     "30",
		"HTTP_CONNECTOR_SECRET_PAYMENTS":         "sk_live_never_logged",
		"HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS": "api.payments.example",
	}
	a := New(Config{
		AllowedDomains:  []string{"api.payments.example"},
		AttemptTimeout:  30 * time.Second,
		RateLimitWindow: 5 * time.Minute,
		MaxDuration:     25 * time.Hour,
		SecretDomains:   map[string][]string{"HTTP_CONNECTOR_SECRET_PAYMENTS": {"api.payments.example"}},
	}, env)
	opts, err := temporalclient.Options(env)
	require.NoError(t, err)
	require.Equal(t, `Outbound Connector configuration (values marked "default" come from variables that aren't set):
  Nexus service
    NEXUS_TASK_QUEUE                        nexus-connector-outbound-http
  Allowed hosts
    HTTP_CONNECTOR_ALLOWED_DOMAINS          api.payments.example
  Requests
    HTTP_CONNECTOR_ALLOW_REDIRECTS          false (default)
    HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS  30s
    HTTP_CONNECTOR_RATE_LIMIT_MINUTES       5m (default)
    HTTP_CONNECTOR_MAX_DURATION_MINUTES     25h (default)
  Logging
    LOG_LEVEL                               info (default)
    LOG_FORMAT                              text (default)
  Temporal
    namespace                               connectors
    address                                 localhost:7233 (default)
    payload codec                           none: payloads go to Temporal as they are, unencrypted (set TEMPORAL_CODEC_ENDPOINT to encrypt them)
What the Outbound Connector will do:
  - Take Nexus requests on the task queue "nexus-connector-outbound-http": point the Outbound Connector's Nexus endpoint at it.
  - Serve the HTTPService Nexus service, with the operation request.
  - Run each call as a standalone activity, retried with this connector's policy until 10 seconds before the caller's Nexus operation times out, or HTTP_CONNECTOR_MAX_DURATION_MINUTES.
  - Only calls to these domains are allowed (HTTP_CONNECTOR_ALLOWED_DOMAINS): api.payments.example
  - Secret HTTP_CONNECTOR_SECRET_PAYMENTS may be sent to: api.payments.example`, nexushost.Report(env, "nexus-connector-outbound-http", opts, a))
	require.NotContains(t, nexushost.Report(env, "nexus-connector-outbound-http", opts, a), "sk_live_never_logged")
}

// The report warns about settings that are allowed but probably mistakes: a maximum duration too
// short for one attempt, and a secret so short that redacting it changes responses.
func TestReport_Warnings(t *testing.T) {
	env := settings.Map{"HTTP_CONNECTOR_SECRET_SHORT": "1", "HTTP_CONNECTOR_SECRET_LONG": "sk_live_long_enough"}
	a := New(Config{
		AttemptTimeout:  10 * time.Minute,
		RateLimitWindow: 5 * time.Minute,
		MaxDuration:     time.Minute,
		SecretDomains:   map[string][]string{"HTTP_CONNECTOR_SECRET_SHORT": nil, "HTTP_CONNECTOR_SECRET_LONG": nil},
	}, env)
	_, lines := a.Report(env)
	require.Contains(t, lines, "Warning: HTTP_CONNECTOR_MAX_DURATION_MINUTES (1m0s) is shorter than one attempt "+
		"(HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS, 10m0s) plus 10s, so a call with no timeout of its own, or a longer one, can't finish even one attempt.")
	require.Contains(t, lines, "Warning: HTTP_CONNECTOR_SECRET_SHORT is shorter than 8 characters. Every place it appears in a response "+
		"is redacted, so text that merely holds it is changed too.")
	for _, line := range lines {
		require.NotContains(t, line, "SECRET_LONG is shorter")
	}
}
