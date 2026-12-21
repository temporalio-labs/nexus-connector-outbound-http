package config

import (
	"crypto/tls"
	"time"
)

// Config is the HTTP connector's configuration. ConfigFrom reads it from the environment variables
// named here (see Sections), checking each.
type Config struct {
	// AllowedDomains are the hosts requests may go to, each with its subdomains
	// (AllowedDomainsEnvVar), lower case; nil allows any host (DisableAllowlist).
	AllowedDomains []string
	// AllowRedirects is whether redirects are followed (AllowRedirectsEnvVar; see httpclient's checkRedirect).
	AllowRedirects bool
	// AllowHTTP is whether requests and redirects may use http; false allows only https
	// (AllowHTTPEnvVar; see httpclient.Client.CheckTLS).
	AllowHTTP bool
	// AttemptTimeout is the longest one attempt may take (AttemptTimeoutEnvVar), at least
	// MinAttemptTimeout.
	AttemptTimeout time.Duration
	// RateLimitWindow is how long a key stays rate-limited after a 429 (RateLimitMinutesEnvVar).
	RateLimitWindow time.Duration
	// MaxDuration is the longest a call may take in all (MaxDurationEnvVar).
	MaxDuration time.Duration
	// SecretDomains maps each secret variable to the domains it may be sent to, from its
	// SecretDomainsSuffix variable (see ReadSecretDomains); nil allows any allowed host.
	SecretDomains map[string][]string
	// TLS maps each TLS setup's name to the hosts it is for and their TLS configuration
	// (TLSEnvPrefix; see readTLS). Hosts with none use the system's CAs and no client certificate.
	TLS map[string]TLS
}

// TLS is how requests to some hosts make their TLS connection.
type TLS struct {
	// Domains are the hosts it is for, a list like AllowedDomains (each with its subdomains, `!`
	// exclusions), never nil.
	Domains []string
	// Config is the TLS configuration for those hosts, such as tlsfiles.Files.Load returns: its
	// RootCAs (nil: the system's) check the server, its Certificates are shown to it.
	Config *tls.Config
}
