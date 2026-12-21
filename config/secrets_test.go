package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
)

func TestReadSecretDomains(t *testing.T) {
	domains, err := ReadSecretDomains([]string{
		"HOME=/home/x",
		"HTTP_CONNECTOR_ALLOWED_DOMAINS=example.com",
		"HTTP_CONNECTOR_SECRET_PAYMENTS=sk_test",
		"HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS=api.payments.example",
		"HTTP_CONNECTOR_SECRET_MAPS=AIza",
		"HTTP_CONNECTOR_SECRET_MAPS_DOMAINS= Maps.example , maps-api.example. ",
		"HTTP_CONNECTOR_SECRET_LAN=t0ken",
		"HTTP_CONNECTOR_SECRET_LAN_DOMAINS=10.0.0.5",
		"HTTP_CONNECTOR_SECRET_PROXY=p",
		"HTTP_CONNECTOR_SECRET_PROXY_DOMAINS=disable allowlist",
		"HTTP_CONNECTOR_SECRET_BLANK=", // empty: not a secret, and needs no list
	})
	require.NoError(t, err)
	require.Equal(t, map[string][]string{
		"HTTP_CONNECTOR_SECRET_PAYMENTS": {"api.payments.example"},
		"HTTP_CONNECTOR_SECRET_MAPS":     {"maps.example", "maps-api.example"},
		"HTTP_CONNECTOR_SECRET_LAN":      {"10.0.0.5"},
		"HTTP_CONNECTOR_SECRET_PROXY":    nil,
	}, domains)
}

// Every problem is reported at once, naming variables but never a value, even a secret put in a
// list's variable by mistake.
func TestReadSecretDomains_ReportsEveryProblem(t *testing.T) {
	_, err := ReadSecretDomains([]string{
		"HTTP_CONNECTOR_SECRET_NOLIST=a",
		"HTTP_CONNECTOR_SECRET_EMPTYLIST=b",
		"HTTP_CONNECTOR_SECRET_EMPTYLIST_DOMAINS=  ",
		"HTTP_CONNECTOR_SECRET_SWAPPED=api.example.com",
		"HTTP_CONNECTOR_SECRET_SWAPPED_DOMAINS=sk_live_abc123",
		"HTTP_CONNECTOR_SECRET_PARTIAL=c",
		"HTTP_CONNECTOR_SECRET_PARTIAL_DOMAINS=10.0",
		"HTTP_CONNECTOR_SECRET_ORPHAN_DOMAINS=example.com",
		"HTTP_CONNECTOR_SECRET_UNSET_DOMAINS=example.com",
		"HTTP_CONNECTOR_SECRET_UNSET=",
		"HTTP_CONNECTOR_SECRET_X_DOMAINS_DOMAINS=example.com", // X_DOMAINS is a list, never a secret
		"HTTP_CONNECTOR_SECRET_X=d",
		"HTTP_CONNECTOR_SECRET_X_DOMAINS=example.com",
	})
	require.Error(t, err)
	for _, want := range []string{
		"HTTP_CONNECTOR_SECRET_NOLIST needs HTTP_CONNECTOR_SECRET_NOLIST_DOMAINS",
		"HTTP_CONNECTOR_SECRET_EMPTYLIST needs HTTP_CONNECTOR_SECRET_EMPTYLIST_DOMAINS",
		"HTTP_CONNECTOR_SECRET_SWAPPED_DOMAINS must be a comma-separated list of domains",
		"HTTP_CONNECTOR_SECRET_PARTIAL_DOMAINS must be a comma-separated list of domains",
		"HTTP_CONNECTOR_SECRET_ORPHAN_DOMAINS is set, but HTTP_CONNECTOR_SECRET_ORPHAN",
		"HTTP_CONNECTOR_SECRET_UNSET_DOMAINS is set, but HTTP_CONNECTOR_SECRET_UNSET",
		"HTTP_CONNECTOR_SECRET_X_DOMAINS_DOMAINS is set, but HTTP_CONNECTOR_SECRET_X_DOMAINS",
	} {
		require.ErrorContains(t, err, want)
	}
	require.Len(t, strings.Split(err.Error(), "\n"), 7, "one line per problem: %v", err)
	require.NotContains(t, err.Error(), "sk_live_abc123")
	require.NotContains(t, err.Error(), "HTTP_CONNECTOR_SECRET_X needs", "X has its list")
}

// A secret holding a scheme, as the old docs had it hold the whole header, stops startup: the
// variable holds only the key. The error names the variable, never its value, and the check runs
// as part of the startup checks, with every other problem.
func TestReadSecretDomains_SecretWithScheme(t *testing.T) {
	_, err := ReadSecretDomains([]string{
		"HTTP_CONNECTOR_SECRET_PAYMENTS=Bearer sk_live_never_shown",
		"HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS=api.payments.example",
		"HTTP_CONNECTOR_SECRET_JIRA=bASIC dXNlcjpwdw==",
		"HTTP_CONNECTOR_SECRET_JIRA_DOMAINS=jira.example.com",
		"HTTP_CONNECTOR_SECRET_GH=token ghp_never_shown",
		"HTTP_CONNECTOR_SECRET_GH_DOMAINS=api.github.com",
		"HTTP_CONNECTOR_SECRET_OK=BearerToken",
		"HTTP_CONNECTOR_SECRET_OK_DOMAINS=example.com",
	})
	require.EqualError(t, err,
		`HTTP_CONNECTOR_SECRET_GH looks like "<scheme> <key>": it should hold only the key; the Outbound Connector adds the scheme (Bearer for a bare name in Authorization)`+"\n"+
			`HTTP_CONNECTOR_SECRET_JIRA starts with "Basic ": it should hold only the key; the Outbound Connector adds the scheme`+"\n"+
			`HTTP_CONNECTOR_SECRET_PAYMENTS starts with "Bearer ": it should hold only the key; the Outbound Connector adds the scheme`)

	_, err = load(settings.Map{
		allowedDomains: "example.com", taskQueue: "q", rateLimit: "0",
		"HTTP_CONNECTOR_SECRET_PAYMENTS": "Bearer sk_live_never_shown", "HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS": "api.payments.example",
	})
	require.ErrorContains(t, err, `HTTP_CONNECTOR_SECRET_PAYMENTS starts with "Bearer "`)
	require.ErrorContains(t, err, rateLimit, "reported with the other problems")
	require.NotContains(t, err.Error(), "sk_live_never_shown")
}

// _DOMAIN for _DOMAINS is reported as a misspelling, not as a secret needing a list of its own.
func TestReadSecretDomains_SingularSuffixIsAMisspelling(t *testing.T) {
	_, err := ReadSecretDomains([]string{
		"HTTP_CONNECTOR_SECRET_MAPS=AIza",
		"HTTP_CONNECTOR_SECRET_MAPS_DOMAIN=maps-api.example",
	})
	require.ErrorContains(t, err, "HTTP_CONNECTOR_SECRET_MAPS_DOMAIN looks like a misspelling of HTTP_CONNECTOR_SECRET_MAPS_DOMAINS")
	require.NotContains(t, err.Error(), "_DOMAIN_DOMAINS")

	// A secret whose own name ends in _DOMAIN, with its list, is fine.
	_, err = ReadSecretDomains([]string{
		"HTTP_CONNECTOR_SECRET_CUSTOM_DOMAIN=v",
		"HTTP_CONNECTOR_SECRET_CUSTOM_DOMAIN_DOMAINS=api.example.com",
	})
	require.NoError(t, err)
}

// A secret variable's name may use only upper-case letters, digits and underscores after the
// prefix: a request names it with those characters (see secretName), so any other name could never
// be filled in, or would match a shorter variable's name. Its list's name is reported too.
func TestReadSecretDomains_NameNotUpperCase(t *testing.T) {
	_, err := ReadSecretDomains([]string{
		"HTTP_CONNECTOR_SECRET_Payments=sk_never_shown",
		"HTTP_CONNECTOR_SECRET_Payments_DOMAINS=api.payments.example",
		"HTTP_CONNECTOR_SECRET_JIRA-KEY=k",
		"HTTP_CONNECTOR_SECRET_JIRA-KEY_DOMAINS=jira.example.com",
		"HTTP_CONNECTOR_SECRET_OK_2=k",
		"HTTP_CONNECTOR_SECRET_OK_2_DOMAINS=example.com",
	})
	require.EqualError(t, err,
		`HTTP_CONNECTOR_SECRET_JIRA-KEY: after HTTP_CONNECTOR_SECRET_, a secret's name may use only A-Z, 0-9 and _, so a request can name it; rename it`+"\n"+
			`HTTP_CONNECTOR_SECRET_Payments: after HTTP_CONNECTOR_SECRET_, a secret's name may use only A-Z, 0-9 and _, so a request can name it; rename it`)
	require.NotContains(t, err.Error(), "never_shown")
}

// A secret with spaces around it or a control character in it, often from a file with a trailing
// newline, stops startup: no header can carry it.
func TestReadSecretDomains_SecretWithWhitespaceOrControl(t *testing.T) {
	for v, want := range map[string]string{
		"sk_live_x\n":  "starts or ends with a space or line break",
		" sk_live_x":   "starts or ends with a space or line break",
		"   ":          "starts or ends with a space or line break",
		"sk_live\tx":   "holds a control character",
		"bearer\tsk_x": "holds a control character",
		"sk\x00live":   "holds a control character",
	} {
		_, err := ReadSecretDomains([]string{"HTTP_CONNECTOR_SECRET_X=" + v, "HTTP_CONNECTOR_SECRET_X_DOMAINS=example.com"})
		require.ErrorContains(t, err, "HTTP_CONNECTOR_SECRET_X "+want, "%q", v)
		require.NotContains(t, err.Error(), "sk_live", "names the variable, never the value")
	}
}
