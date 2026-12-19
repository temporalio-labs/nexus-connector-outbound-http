package httpclient

import (
	"fmt"
	"net/netip"
	"strings"
	"unicode/utf8"

	"github.com/temporalio/nexus-connector-outbound-http/config"
	"golang.org/x/net/idna"
)

// CheckDomain reports an error if rawURL's host isn't allowed by AllowedDomainsEnvVar: it must be
// one of the domains or a subdomain of one, and not excluded. With the allowlist disabled, every host is allowed. The
// request operation calls it before starting the activity, and Request before sending.
func (a *Client) CheckDomain(rawURL string) error {
	if a.domains == nil {
		return nil
	}
	u, err := parseURL(rawURL)
	if err != nil {
		return err
	}
	host := normalHost(u.Hostname())
	if a.allowedHost(host) {
		return nil
	}
	return fmt.Errorf("domain %q is not on the Outbound Connector's list of allowed domains (%s)", host, config.AllowedDomainsEnvVar)
}

// allowedHost reports whether host, from normalHost, is one of the allowed domains or a subdomain
// of one, and not excluded. With the allowlist disabled (nil domains), every host is allowed.
func (a *Client) allowedHost(host string) bool {
	return config.HostIn(host, a.domains)
}

// normalHost is a URL's host name as the allowed domains are matched against it: in the ASCII form
// Go's transport dials (an internationalized name such as bücher.example.com becomes
// xn--bcher-kva.example.com, as list entries are written), lower case, without a port or trailing
// dot. parseURL refuses a host with no ASCII form, so the conversion doesn't fail here.
func normalHost(hostname string) string {
	if ascii, err := asciiHost(hostname); err == nil {
		hostname = ascii
	}
	return strings.TrimSuffix(strings.ToLower(hostname), ".")
}

// asciiHost is hostname in ASCII, converted as Go's transport converts it before dialing.
func asciiHost(hostname string) (string, error) {
	for i := range len(hostname) {
		if hostname[i] >= utf8.RuneSelf {
			return idna.Lookup.ToASCII(hostname)
		}
	}
	return hostname, nil
}

// isIP reports whether s is an IP address.
func isIP(s string) bool {
	_, err := netip.ParseAddr(s)
	return err == nil
}
