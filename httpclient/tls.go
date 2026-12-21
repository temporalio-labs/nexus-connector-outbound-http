package httpclient

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/temporalio/nexus-connector-outbound-http/config"
)

// tlsRoute is one TLS setup as the transport uses it.
type tlsRoute struct {
	name      string
	domains   []string
	transport *http.Transport
}

// tlsRouter sends each request through the transport of its host's TLS setup, or base if it has
// none. It chooses per request, so each hop of a redirect gets its own host's setup, and a client
// certificate never reaches another host.
type tlsRouter struct {
	base   http.RoundTripper
	routes []tlsRoute
}

// newTransport is base when there are no TLS setups, else a tlsRouter with a copy of Go's default
// transport per setup, keeping its proxy and timeouts.
func newTransport(base http.RoundTripper, setups map[string]config.TLS) http.RoundTripper {
	if len(setups) == 0 {
		return base
	}
	r := &tlsRouter{base: base}
	for _, name := range slices.Sorted(maps.Keys(setups)) {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = setups[name].Config.Clone()
		r.routes = append(r.routes, tlsRoute{name: name, domains: setups[name].Domains, transport: t})
	}
	return r
}

func (r *tlsRouter) RoundTrip(req *http.Request) (*http.Response, error) {
	if route := r.route(normalHost(req.URL.Hostname())); route != nil {
		return route.transport.RoundTrip(req)
	}
	return r.base.RoundTrip(req)
}

// route is the setup for host, from normalHost: of the setups whose list holds it, the one whose
// matching entry is longest, or nil if none does.
func (r *tlsRouter) route(host string) *tlsRoute {
	var best *tlsRoute
	bestLen := -1
	for i, rt := range r.routes {
		if !config.HostIn(host, rt.domains) {
			continue
		}
		for _, d := range rt.domains {
			if !strings.HasPrefix(d, config.Exclude) && config.IsDomainOrSubdomain(host, d) && len(d) > bestLen {
				best, bestLen = &r.routes[i], len(d)
			}
		}
	}
	return best
}

// tlsSetupFor is the name of host's TLS setup, from normalHost, or "" if it has none.
func (a *Client) tlsSetupFor(host string) string {
	if r, ok := a.transport.(*tlsRouter); ok {
		if route := r.route(host); route != nil {
			return route.name
		}
	}
	return ""
}

// CheckTLS reports an error if rawURL is http and either http isn't allowed (AllowHTTPEnvVar) or
// its host has a TLS setup, which says the host is reached over TLS: the request is refused
// rather than sent unencrypted. The request operation calls it before starting the activity,
// Request before sending, and checkRedirect for every redirect.
func (a *Client) CheckTLS(rawURL string) error {
	u, err := parseURL(rawURL)
	if err != nil {
		return err
	}
	return a.checkTLSScheme(u.Scheme, normalHost(u.Hostname()))
}

func (a *Client) checkTLSScheme(scheme, host string) error {
	if scheme == "https" {
		return nil
	}
	if !a.allowHTTP {
		return fmt.Errorf("%q is an http URL, and the Outbound Connector allows only https unless %s is true", host, config.AllowHTTPEnvVar)
	}
	if name := a.tlsSetupFor(host); name != "" {
		return fmt.Errorf("%q has a TLS setup (%s), so requests to it must use https", host, config.TLSEnvPrefix+name+config.TLSDomainsSuffix)
	}
	return nil
}
