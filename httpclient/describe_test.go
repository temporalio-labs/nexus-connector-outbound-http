package httpclient

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/config"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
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
	a := New(config.Config{
		AllowedDomains: []string{"api.payments.example"},
		SecretDomains:  map[string][]string{"HTTP_CONNECTOR_SECRET_DESCRIBE": {"api.payments.example"}},
	}, settings.Map{"HTTP_CONNECTOR_SECRET_DESCRIBE": "sk_live_never_logged"})
	for _, line := range a.Describe() {
		require.NotContains(t, line, "sk_live_never_logged")
	}
	require.Contains(t, a.Describe(), "Secret HTTP_CONNECTOR_SECRET_DESCRIBE may be sent to: api.payments.example")
}

// A maximum duration too short for one attempt is a warning; a secret so short that redacting it
// changes responses is a problem, which stops the Outbound Connector.
func TestWarningsAndProblems(t *testing.T) {
	env := settings.Map{"HTTP_CONNECTOR_SECRET_SHORT": "1", "HTTP_CONNECTOR_SECRET_LONG": "sk_live_long_enough"}
	a := New(config.Config{
		AttemptTimeout:  10 * time.Minute,
		RateLimitWindow: 5 * time.Minute,
		MaxDuration:     time.Minute,
		SecretDomains:   map[string][]string{"HTTP_CONNECTOR_SECRET_SHORT": nil, "HTTP_CONNECTOR_SECRET_LONG": nil},
	}, env)
	lines := a.Warnings(env)
	require.Contains(t, lines, "HTTP_CONNECTOR_MAX_DURATION_MINUTES (1m0s) is shorter than one attempt "+
		"(HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS, 10m0s) plus 10s, so a call with no timeout of its own, or a longer one, can't finish even one attempt.")
	require.Len(t, lines, 1)
	require.EqualError(t, a.Problems(env), "HTTP_CONNECTOR_SECRET_SHORT is shorter than 8 characters. Every place a secret "+
		"appears in a response is redacted, so text that merely holds a short one would be changed too")
}
