package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// An IP address matches only itself, as entry or host: neither is a subdomain of anything.
func TestIsDomainOrSubdomain_IPAddressesMatchExactly(t *testing.T) {
	require.True(t, IsDomainOrSubdomain("10.0.0.5", "10.0.0.5"))
	require.False(t, IsDomainOrSubdomain("x.10.0.0.5", "10.0.0.5"), "a name under an IP address")
	require.False(t, IsDomainOrSubdomain("10.0.0.5", "0.0.5"), "an IP address under a partial one")
	require.False(t, IsDomainOrSubdomain("192.168.0.5", "0.5"), "an IP address under a partial one")
	require.True(t, IsDomainOrSubdomain("api.example.com", "example.com"))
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
