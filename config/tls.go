package config

import (
	"errors"
	"fmt"
	"strings"

	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/tlsfiles"
)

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
