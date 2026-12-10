package httpconnector

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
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

func TestCheckSecretDomains(t *testing.T) {
	a := newWithWindow(testWindow)
	a.secretDomains = map[string][]string{
		"HTTP_CONNECTOR_SECRET_PAYMENTS": {"api.payments.example"},
		"HTTP_CONNECTOR_SECRET_MAPS":     {"maps.example", "maps-api.example"},
		"HTTP_CONNECTOR_SECRET_LAN":      {"127.0.0.1"},
		"HTTP_CONNECTOR_SECRET_ANY":      nil,
	}
	key := func(url, envVar string) httpapi.RequestInput {
		return httpapi.RequestInput{URL: url, QueryParams: query("key", envVar)}
	}
	// header names the variable inside the value, not as all of it.
	header := func(url, envVar string) httpapi.RequestInput {
		return httpapi.RequestInput{URL: url, Headers: headers(map[string]string{"X-Api-Key": "key=" + envVar})}
	}

	for _, ok := range []httpapi.RequestInput{
		{URL: "https://anything.example/"}, // no secret
		key("https://api.payments.example/v1/charges", "HTTP_CONNECTOR_SECRET_PAYMENTS"),
		key("https://API.Payments.EXAMPLE.:443/v1", "HTTP_CONNECTOR_SECRET_PAYMENTS"),
		key("https://eu.api.payments.example/", "HTTP_CONNECTOR_SECRET_PAYMENTS"),
		header("https://www.maps-api.example/x", "HTTP_CONNECTOR_SECRET_MAPS"),
		header("https://maps.example/x", "HTTP_CONNECTOR_SECRET_MAPS"),
		key("http://127.0.0.1:8080/", "HTTP_CONNECTOR_SECRET_LAN"),
		key("https://anywhere.example/", "HTTP_CONNECTOR_SECRET_ANY"),
	} {
		require.NoError(t, a.CheckSecretDomains(ok), ok.URL)
	}

	for _, tc := range []struct {
		req  httpapi.RequestInput
		host string
	}{
		{key("https://payments.example/", "HTTP_CONNECTOR_SECRET_PAYMENTS"), "payments.example"}, // a parent isn't in the list
		{key("https://evil.example/", "HTTP_CONNECTOR_SECRET_PAYMENTS"), "evil.example"},
		{key("https://api.payments.example.evil.example/", "HTTP_CONNECTOR_SECRET_PAYMENTS"), "api.payments.example.evil.example"},
		{key("https://evil.example/api.payments.example", "HTTP_CONNECTOR_SECRET_PAYMENTS"), "evil.example"},
		{key("https://evilapi.payments.example.test/", "HTTP_CONNECTOR_SECRET_PAYMENTS"), "evilapi.payments.example.test"},
		{header("https://api.payments.example/", "HTTP_CONNECTOR_SECRET_MAPS"), "api.payments.example"}, // another allowed host's secret
		{key("http://localhost:8080/", "HTTP_CONNECTOR_SECRET_LAN"), "localhost"},
		{key("http://x.127.0.0.1/", "HTTP_CONNECTOR_SECRET_LAN"), "x.127.0.0.1"},
		{key("http://127.0.0.2/", "HTTP_CONNECTOR_SECRET_LAN"), "127.0.0.2"},
		{key("http://[::ffff:127.0.0.1]/", "HTTP_CONNECTOR_SECRET_LAN"), "::ffff:127.0.0.1"},
	} {
		err := a.CheckSecretDomains(tc.req)
		require.Error(t, err, tc.req.URL)
		require.Contains(t, err.Error(), `may not be sent to "`+tc.host+`"`, tc.req.URL)
	}

	// A URL with userinfo, which can make another host look like the secret's, is refused.
	require.ErrorContains(t, a.CheckSecretDomains(key("https://api.payments.example@evil.example/", "HTTP_CONNECTOR_SECRET_PAYMENTS")),
		"has a user name or password in it")

	// A variable without a list, such as one set after the Outbound Connector started, isn't sent anywhere.
	err := a.CheckSecretDomains(key("https://api.payments.example/", "HTTP_CONNECTOR_SECRET_LATER"))
	require.ErrorContains(t, err, "HTTP_CONNECTOR_SECRET_LATER has no HTTP_CONNECTOR_SECRET_LATER_DOMAINS")

	// Both a key and a header are checked, and each one not allowed is named.
	req := key("https://api.payments.example/", "HTTP_CONNECTOR_SECRET_PAYMENTS")
	req.Headers = &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{
		"X-Goog-Api-Key": "HTTP_CONNECTOR_SECRET_MAPS",
		"X-Lan":          "HTTP_CONNECTOR_SECRET_LAN",
	}}
	err = a.CheckSecretDomains(req)
	require.ErrorContains(t, err, "HTTP_CONNECTOR_SECRET_MAPS may not be sent")
	require.ErrorContains(t, err, "HTTP_CONNECTOR_SECRET_LAN may not be sent")
	require.NotContains(t, err.Error(), "HTTP_CONNECTOR_SECRET_PAYMENTS")
}

// A list's variable can't be sent as a secret, in a query parameter or a header.
func TestValidate_ListIsNotASecret(t *testing.T) {
	t.Setenv("HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS", "api.payments.example")
	for _, req := range []httpapi.RequestInput{
		{URL: "https://api.payments.example/", QueryParams: query("key", "HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS")},
		{URL: "https://api.payments.example/", Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"X-Api-Key": "HTTP_CONNECTOR_SECRET_PAYMENTS_DOMAINS"},
		}},
	} {
		require.ErrorContains(t, Validate(req), "lists the domains a secret may be sent to; it isn't a secret")
	}
}

// Request itself refuses a secret its host may not be sent, without sending anything, as a
// non-retryable error: the path a library caller that calls Send or Request its own way takes.
func TestRequest_SecretNotSentToOtherHost(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	srv, hits := countingServer(t, http.StatusOK, "ok")
	a := newWithWindow(testWindow)
	a.secretDomains[testSecretVar] = []string{"api.example.com"}
	_, err := runRequest(t, a, httpapi.RequestInput{URL: srv.URL, Headers: headers(map[string]string{"Authorization": testSecretVar})})
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	require.True(t, ae.NonRetryable())
	require.Contains(t, ae.Message(), testSecretVar+` may not be sent to "127.0.0.1"`)
	require.NotContains(t, ae.Message(), "s3cr3t")
	require.Zero(t, hits.Load(), "nothing sent")

	a.secretDomains[testSecretVar] = []string{"127.0.0.1"}
	_, err = runRequest(t, a, httpapi.RequestInput{URL: srv.URL, Headers: headers(map[string]string{"Authorization": testSecretVar})})
	require.NoError(t, err)
	require.EqualValues(t, 1, hits.Load())
}

// Header names that differ only in case are one header. A request with two is refused before
// anything is sent: otherwise the check could pass one secret while the other, chosen at random,
// is sent and left unredacted.
func TestRequest_HeaderNamesDifferingInCaseRefused(t *testing.T) {
	t.Setenv(SecretEnvPrefix+"PERMISSIVE", "permissive_value")
	t.Setenv(SecretEnvPrefix+"RESTRICTED", "restricted_value")
	srv, hits := countingServer(t, http.StatusOK, "ok")
	a := newWithWindow(testWindow)
	a.secretDomains = map[string][]string{
		SecretEnvPrefix + "PERMISSIVE": nil,
		SecretEnvPrefix + "RESTRICTED": {"api.payments.example"},
	}
	req := httpapi.RequestInput{URL: srv.URL, Headers: &httpapi.RequestInputHeaders{
		AdditionalProperties: map[string]string{
			"X-Api-Key": SecretEnvPrefix + "PERMISSIVE",
			"x-api-key": SecretEnvPrefix + "RESTRICTED",
		},
	}}
	require.ErrorContains(t, Validate(req), `headers "X-Api-Key" and "x-api-key" are the same header`)
	// Map order is random, so try enough times that each order comes up.
	for range 50 {
		_, err := runRequest(t, a, req)
		requireKind(t, kindFinal, appErr(t, err))
	}
	require.Zero(t, hits.Load(), "nothing sent")

	// Literal values collide the same way.
	req.Headers.AdditionalProperties = map[string]string{"X-Mode": "a", "x-mode": "b"}
	require.Error(t, Validate(req))
}

// A bad entry in a secret's list is explained without being quoted, since it can be a secret.
func TestParseDomains_SaysWhatIsWrong(t *testing.T) {
	for entry, want := range map[string]string{
		"https://api.example.com": "has a scheme",
		"api.example.com/v1":      "has a path",
		"api.example.com:443":     "has a port",
		"*.example.com":           "has a wildcard",
		"api example.com":         "has a space",
		"intranet":                "is a single label",
		"192.168":                 "isn't a complete one",
		".example.com":            "has an empty label",
		"sk_live_abc123":          "is a secret in this variable by mistake?",
		"api.example.com,":        "entry 2 isn't a domain: it is empty",
	} {
		_, err := ParseDomains("HTTP_CONNECTOR_SECRET_X_DOMAINS", entry, false)
		require.ErrorContains(t, err, want, entry)
		require.NotContains(t, err.Error(), strings.TrimSuffix(entry, ","), "the entry isn't quoted")
	}
	// The allowlist holds no secrets, so it quotes the entry, with the same reason.
	_, err := ParseDomains(AllowedDomainsEnvVar, "https://api.example.com", true)
	require.ErrorContains(t, err, `"https://api.example.com" isn't a domain: it has a scheme`)
}

// Entries no host can match are refused: the unspecified addresses and labels starting or ending
// with a hyphen. Every bad entry is reported in one error.
func TestParseDomains_RefusesNonHostsAndReportsAll(t *testing.T) {
	for entry, want := range map[string]string{
		"0.0.0.0":        "is the unspecified address 0.0.0.0",
		"::":             "is an IPv6 address",
		"-bad-.example":  "starts or ends with a hyphen",
		"api.-x.example": "starts or ends with a hyphen",
		"api.x-.example": "starts or ends with a hyphen",
	} {
		_, err := ParseDomains(AllowedDomainsEnvVar, "ok.example, "+entry, true)
		require.ErrorContains(t, err, want, entry)
	}
	domains, err := ParseDomains(AllowedDomainsEnvVar, "xn--bcher-kva.example, a-b.example, 10.0.0.5", true)
	require.NoError(t, err)
	require.Equal(t, []string{"xn--bcher-kva.example", "a-b.example", "10.0.0.5"}, domains)

	_, err = ParseDomains(AllowedDomainsEnvVar, "ok.example, 0.0.0.0, -bad-.example, https://x.example", true)
	for _, entry := range []string{`"0.0.0.0"`, `"-bad-.example"`, `"https://x.example"`} {
		require.ErrorContains(t, err, entry+" isn't a domain")
	}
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

func TestCheckSecretsAllowed(t *testing.T) {
	a := newWithWindow(testWindow)
	a.domains = []string{"payments.example", "10.0.0.5"}
	a.secretDomains = map[string][]string{
		SecretEnvPrefix + "PAYMENTS": {"api.payments.example", "payments.example"},
		SecretEnvPrefix + "ANY":      nil,
		SecretEnvPrefix + "LAN":      {"10.0.0.5", "10.0.0.6"},
		SecretEnvPrefix + "OTHER":    {"example.com"},
	}
	require.EqualError(t, a.CheckSecretsAllowed(),
		`HTTP_CONNECTOR_SECRET_LAN_DOMAINS lists "10.0.0.6", which isn't within HTTP_CONNECTOR_ALLOWED_DOMAINS, so the Outbound Connector won't call it`+"\n"+
			`HTTP_CONNECTOR_SECRET_OTHER_DOMAINS lists "example.com", which isn't within HTTP_CONNECTOR_ALLOWED_DOMAINS, so the Outbound Connector won't call it`)

	a.domains = nil
	require.NoError(t, a.CheckSecretsAllowed(), "the allowlist is disabled")

	// A secret domain the allowlist excludes is never called; one the allowlist excludes only part
	// of is, and a secret's own exclusion is never reported.
	a.domains = []string{"example.com", "!internal.example.com"}
	a.secretDomains = map[string][]string{
		SecretEnvPrefix + "API":      {"example.com", "!billing.example.com"},
		SecretEnvPrefix + "INTERNAL": {"db.internal.example.com"},
		SecretEnvPrefix + "OTHER":    {"example.org", "!x.example.org"},
	}
	require.EqualError(t, a.CheckSecretsAllowed(),
		`HTTP_CONNECTOR_SECRET_INTERNAL_DOMAINS lists "db.internal.example.com", which isn't within HTTP_CONNECTOR_ALLOWED_DOMAINS, so the Outbound Connector won't call it`+"\n"+
			`HTTP_CONNECTOR_SECRET_OTHER_DOMAINS lists "example.org", which isn't within HTTP_CONNECTOR_ALLOWED_DOMAINS, so the Outbound Connector won't call it`)
}

// A secret's list can exclude hosts too: the secret isn't sent to them.
func TestCheckSecretDomains_Exclusions(t *testing.T) {
	a := newWithWindow(testWindow)
	a.secretDomains[testSecretVar] = []string{"example.com", "!untrusted.example.com"}
	require.NoError(t, a.CheckSecretDomains(httpapi.RequestInput{URL: "https://api.example.com/", QueryParams: query("key", testSecretVar)}))
	err := a.CheckSecretDomains(httpapi.RequestInput{URL: "https://x.untrusted.example.com/", QueryParams: query("key", testSecretVar)})
	require.ErrorContains(t, err, testSecretVar+` may not be sent to "x.untrusted.example.com"`)
}

// An exclusion is parsed like any entry, and must be a subdomain of a domain the list allows.
func TestParseDomains_Exclusions(t *testing.T) {
	d, err := ParseDomains(AllowedDomainsEnvVar, "MyDomain.test, !SubDomain.mydomain.test., ! other.mydomain.test", true)
	require.NoError(t, err)
	require.Equal(t, []string{"mydomain.test", "!subdomain.mydomain.test", "!other.mydomain.test"}, d)

	for v, want := range map[string]string{
		"!sub.example.com":                    "has only exclusions",
		"example.com, !":                      "entry 2 isn't a domain: it is empty",
		"example.com, !!sub.example.com":      "has a character other than",
		"example.com, !https://x.example.com": "has a scheme",
		"example.com, !example.com":           "entry 2 excludes a host no other entry allows",
		"example.com, !sub.example.org":       "entry 2 excludes a host no other entry allows",
		"10.0.0.5, !10.0.0.5":                 "entry 2 excludes a host no other entry allows",
		"example.com, sub!.example.com":       "has a character other than",
	} {
		_, err := ParseDomains("HTTP_CONNECTOR_SECRET_X_DOMAINS", v, false)
		require.ErrorContains(t, err, want, v)
	}
	_, err = ParseDomains(AllowedDomainsEnvVar, "example.com, !sub.example.org", true)
	require.ErrorContains(t, err, `"!sub.example.org" excludes a host no other entry allows`)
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
