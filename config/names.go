package config

import (
	"time"

	"github.com/temporalio/nexus-connector-outbound-http/internal/secretname"
)

// AllowedDomainsEnvVar names the environment variable on the Outbound Connector that limits which
// hosts requests can go to: a comma-separated list of domains, such as
// "example.com, api.github.com". A domain allows itself and its subdomains. An entry with a leading
// Exclude, such as "!internal.example.com", excludes that host and its subdomains, whatever the
// order of the entries. It is required: unset
// or empty, the Outbound Connector doesn't start. Set to DisableAllowlist, any host is allowed. When redirects
// are followed (AllowRedirectsEnvVar), every redirect is checked too: one to a host that isn't
// allowed isn't followed.
const AllowedDomainsEnvVar = "HTTP_CONNECTOR_ALLOWED_DOMAINS"

// DisableAllowlist is the value of AllowedDomainsEnvVar that turns the allowlist off, so the
// Outbound Connector calls any host. It must be the whole value; case and surrounding spaces are ignored.
const DisableAllowlist = "DISABLE ALLOWLIST"

// Exclude starts an entry in a list of domains that excludes a host and its subdomains from the
// ones the list's other entries allow, such as "!internal.example.com" with "example.com".
const Exclude = "!"

// SecretEnvPrefix starts the name of every variable a request can name as a secret. Callers choose
// the URL and the variable, so without it any caller could send any of the Outbound Connector's
// environment variables, such as its Temporal API key, to a server of its choosing.
const SecretEnvPrefix = secretname.Prefix

// SecretDomainsSuffix ends the name of the variable that lists the hosts a secret may be sent to:
// HTTP_CONNECTOR_SECRET_GITHUB may be sent only to the hosts in
// HTTP_CONNECTOR_SECRET_GITHUB_DOMAINS, a list like AllowedDomainsEnvVar's, such as
// "api.github.com" or "example.com, example.net", or DisableAllowlist for any allowed host.
// Every secret variable must have one, or the Outbound Connector doesn't start. A variable with this suffix is
// a list, never a secret.
const SecretDomainsSuffix = "_DOMAINS"

// TLSEnvPrefix starts the variables of a TLS setup: a private CA, a client certificate for mTLS, or
// both, for requests to the hosts in its list. HTTP_CONNECTOR_TLS_<NAME>_DOMAINS lists the hosts;
// _SERVER_CA_CERT_PATH, _CLIENT_CERT_PATH and _CLIENT_KEY_PATH name the PEM files.
const TLSEnvPrefix = "HTTP_CONNECTOR_TLS_"

// The suffixes of a TLS setup's variables, after TLSEnvPrefix and its name.
const (
	TLSDomainsSuffix    = "_DOMAINS"
	TLSServerCASuffix   = "_SERVER_CA_CERT_PATH"
	TLSClientCertSuffix = "_CLIENT_CERT_PATH"
	TLSClientKeySuffix  = "_CLIENT_KEY_PATH"
)

// AllowHTTPEnvVar names the environment variable on the Outbound Connector that decides whether
// requests may use http: true or false (any value strconv.ParseBool accepts). Unset or empty, only
// https is allowed.
const AllowHTTPEnvVar = "HTTP_CONNECTOR_ALLOW_HTTP"

// AllowRedirectsEnvVar names the environment variable on the Outbound Connector that decides whether
// requests follow redirects: true or false (any value strconv.ParseBool accepts). Unset or empty,
// they don't, even within the same host, and a 3xx fails, not retried, with its response, so
// the caller can see its Location. When true, see httpclient's checkRedirect.
const AllowRedirectsEnvVar = "HTTP_CONNECTOR_ALLOW_REDIRECTS"

// RateLimitMinutesEnvVar names the environment variable on the Outbound Connector that sets how
// many minutes a key stays rate-limited after a 429. It must be a whole number, at least 1.
const RateLimitMinutesEnvVar = "HTTP_CONNECTOR_RATE_LIMIT_MINUTES"

// MaxDurationEnvVar names the environment variable on the Outbound Connector that sets the longest
// a call may take in all, including every retry and rate-limit wait, in whole minutes, at least
// 1. It applies when the caller's Nexus operation has longer left, or no timeout.
const MaxDurationEnvVar = "HTTP_CONNECTOR_MAX_DURATION_MINUTES"

// AttemptTimeoutEnvVar names the environment variable on the Outbound Connector that sets how long one
// attempt may take, in whole seconds, at least MinAttemptTimeout. Each HTTP request gets
// requestMargin less, so it times out, with the Outbound Connector's own error, before the attempt does.
const AttemptTimeoutEnvVar = "HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS"

const (
	// DefaultAttemptTimeout is the attempt timeout when AttemptTimeoutEnvVar is unset or empty.
	DefaultAttemptTimeout = 60 * time.Second
	// MinAttemptTimeout is the shortest AttemptTimeoutEnvVar allows: it leaves each request at
	// least 5s.
	MinAttemptTimeout = 10 * time.Second
)
