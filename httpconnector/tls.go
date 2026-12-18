package httpconnector

import (
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/tlsfiles"
)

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

// TLS is how requests to some hosts make their TLS connection.
type TLS struct {
	// Domains are the hosts it is for, a list like AllowedDomains (each with its subdomains, `!`
	// exclusions), never nil.
	Domains []string
	// Config is the TLS configuration for those hosts, such as tlsfiles.Files.Load returns: its
	// RootCAs (nil: the system's) check the server, its Certificates are shown to it.
	Config *tls.Config
}

// tlsFamilySpec is the TLS setups' variables; readTLS reads them through it (tlsFamily, which
// refers to readTLS, can't be used there).
var tlsFamilySpec = settings.Family{
	Prefix: TLSEnvPrefix,
	Members: []settings.Member{
		{
			Suffix:      TLSDomainsSuffix,
			Label:       "Hosts",
			Required:    "for each TLS setup",
			Placeholder: "internal.example.com",
			Help: "The hosts this TLS setup is for: a list like `" + AllowedDomainsEnvVar + "`, such as `internal.example.com`. " +
				"Requests to them use its CA and client certificate, and must use https. A host on two setups' lists uses " +
				"the one whose entry is most specific; the same entry on two lists stops the Outbound Connector at startup.",
		},
		{
			Suffix:      TLSServerCASuffix,
			Label:       "Server CA certificate path",
			Placeholder: "/etc/certs/ca.pem",
			Help: "The path to the certificate (PEM) of the authority that signed these hosts' certificates, if it isn't " +
				"a public one. Unset: the system's certificate authorities.",
		},
		{
			Suffix:      TLSClientCertSuffix,
			Label:       "Client certificate path",
			Placeholder: "/etc/certs/client.pem",
			Help:        "For mTLS: the path to the client certificate (PEM) shown to these hosts, with its key.",
		},
		{
			Suffix:      TLSClientKeySuffix,
			Label:       "Client key path",
			Placeholder: "/etc/certs/client-key.pem",
			Help:        "For mTLS: the path to the client certificate's private key (PEM).",
		},
	},
	Help: "Private certificate authorities and client certificates (mTLS) for some hosts. Each setup has a name, its " +
		"hosts and its files; every file is read and checked at startup, and a client certificate is shown only to " +
		"its setup's hosts, including on a redirect. Hosts with no setup use the system's certificate authorities " +
		"and no client certificate.",
	AddButton: "Add TLS setup",
	AddHelp: "Name the setup after the service it is for, such as INTERNAL, in upper-case letters, digits and " +
		"underscores. This adds " + TLSEnvPrefix + "<NAME>" + TLSDomainsSuffix + ", the hosts it is for, and the paths " +
		"of its CA certificate and client certificate and key.",
	Example: "INTERNAL",
	Docs:    "See [Usage — private CAs and client certificates](usage.md#private-cas-and-client-certificates).",
}

var tlsFamily = settings.DefineFamily(tlsFamilySpec, readTLS)

// readTLS reads every TLS setup in env, loading its files, and reports every problem at once: a
// setup with no hosts, or no file, or a file that doesn't load, and an entry on two setups' lists.
func readTLS(env settings.Env) (map[string]TLS, error) {
	var errs []error
	setups := map[string]TLS{}
	owner := map[string]string{} // a list entry → the setup that has it
	for _, name := range tlsFamilySpec.Instances(env) {
		v := func(suffix string) string {
			val, _ := tlsFamilySpec.Lookup(env, TLSEnvPrefix+name+suffix)
			return strings.TrimSpace(val)
		}
		prefix := TLSEnvPrefix + name
		domainsVar := prefix + TLSDomainsSuffix
		files := tlsfiles.Files{ServerCA: v(TLSServerCASuffix), ClientCert: v(TLSClientCertSuffix), ClientKey: v(TLSClientKeySuffix)}
		var domains []string
		switch list := v(TLSDomainsSuffix); {
		case list == "":
			errs = append(errs, fmt.Errorf("%s needs %s: set it to the hosts this TLS setup is for, such as \"internal.example.com\"", prefix, domainsVar))
		case strings.EqualFold(list, DisableAllowlist):
			errs = append(errs, fmt.Errorf("%s can't be %q: list the hosts this TLS setup is for", domainsVar, DisableAllowlist))
		default:
			d, err := ParseDomains(domainsVar, list, true)
			if err != nil {
				errs = append(errs, err)
			}
			domains = d
		}
		if files.IsZero() {
			errs = append(errs, fmt.Errorf("%s has no files: set %s, or %s and %s, or all three",
				prefix, prefix+TLSServerCASuffix, prefix+TLSClientCertSuffix, prefix+TLSClientKeySuffix))
			continue
		}
		cfg, err := files.Load()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", prefix, err))
			continue
		}
		for _, d := range domains {
			if strings.HasPrefix(d, Exclude) {
				continue
			}
			if other, ok := owner[d]; ok {
				errs = append(errs, fmt.Errorf("%q is on both %s and %s: a host may have only one TLS setup",
					d, TLSEnvPrefix+other+TLSDomainsSuffix, domainsVar))
			}
			owner[d] = name
		}
		if domains != nil {
			setups[name] = TLS{Domains: domains, Config: cfg}
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return setups, nil
}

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
func newTransport(base http.RoundTripper, setups map[string]TLS) http.RoundTripper {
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
		if !hostIn(host, rt.domains) {
			continue
		}
		for _, d := range rt.domains {
			if !strings.HasPrefix(d, Exclude) && isDomainOrSubdomain(host, d) && len(d) > bestLen {
				best, bestLen = &r.routes[i], len(d)
			}
		}
	}
	return best
}

// tlsSetupFor is the name of host's TLS setup, from normalHost, or "" if it has none.
func (a *HTTPActivities) tlsSetupFor(host string) string {
	if r, ok := a.transport.(*tlsRouter); ok {
		if route := r.route(host); route != nil {
			return route.name
		}
	}
	return ""
}

// AllowHTTPEnvVar names the environment variable on the Outbound Connector that decides whether
// requests may use http: true or false (any value strconv.ParseBool accepts). Unset or empty, only
// https is allowed.
const AllowHTTPEnvVar = "HTTP_CONNECTOR_ALLOW_HTTP"

// CheckTLS reports an error if rawURL is http and either http isn't allowed (AllowHTTPEnvVar) or
// its host has a TLS setup, which says the host is reached over TLS: the request is refused
// rather than sent unencrypted. The request operation calls it before starting the activity,
// Request before sending, and checkRedirect for every redirect.
func (a *HTTPActivities) CheckTLS(rawURL string) error {
	u, err := parseURL(rawURL)
	if err != nil {
		return err
	}
	return a.checkTLSScheme(u.Scheme, normalHost(u.Hostname()))
}

func (a *HTTPActivities) checkTLSScheme(scheme, host string) error {
	if scheme == "https" {
		return nil
	}
	if !a.allowHTTP {
		return fmt.Errorf("%q is an http URL, and the Outbound Connector allows only https unless %s is true", host, AllowHTTPEnvVar)
	}
	if name := a.tlsSetupFor(host); name != "" {
		return fmt.Errorf("%q has a TLS setup (%s), so requests to it must use https", host, TLSEnvPrefix+name+TLSDomainsSuffix)
	}
	return nil
}
