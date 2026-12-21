package httpclient

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/config"
)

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
	t.Setenv(config.SecretEnvPrefix+"PERMISSIVE", "permissive_value")
	t.Setenv(config.SecretEnvPrefix+"RESTRICTED", "restricted_value")
	srv, hits := countingServer(t, http.StatusOK, "ok")
	a := newWithWindow(testWindow)
	a.secretDomains = map[string][]string{
		config.SecretEnvPrefix + "PERMISSIVE": nil,
		config.SecretEnvPrefix + "RESTRICTED": {"api.payments.example"},
	}
	req := httpapi.RequestInput{URL: srv.URL, Headers: &httpapi.RequestInputHeaders{
		AdditionalProperties: map[string]string{
			"X-Api-Key": config.SecretEnvPrefix + "PERMISSIVE",
			"x-api-key": config.SecretEnvPrefix + "RESTRICTED",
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

func TestCheckSecretsAllowed(t *testing.T) {
	a := newWithWindow(testWindow)
	a.domains = []string{"payments.example", "10.0.0.5"}
	a.secretDomains = map[string][]string{
		config.SecretEnvPrefix + "PAYMENTS": {"api.payments.example", "payments.example"},
		config.SecretEnvPrefix + "ANY":      nil,
		config.SecretEnvPrefix + "LAN":      {"10.0.0.5", "10.0.0.6"},
		config.SecretEnvPrefix + "OTHER":    {"example.com"},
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
		config.SecretEnvPrefix + "API":      {"example.com", "!billing.example.com"},
		config.SecretEnvPrefix + "INTERNAL": {"db.internal.example.com"},
		config.SecretEnvPrefix + "OTHER":    {"example.org", "!x.example.org"},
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
