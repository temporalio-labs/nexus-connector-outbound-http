package httpclient

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/config"
)

// CheckSecretDomains reports an error if req names a secret variable, in a header or query
// parameter value, that may not be sent to req's host: the host must be one of the domains in
// the variable's SecretDomainsSuffix list or a subdomain of one, matched as for
// AllowedDomainsEnvVar. The request operation calls it before starting the activity, and
// Request before sending. The error names variables and the host, never a value.
//
// A redirect is sent a secret header only while it stays on the original host or its subdomains
// and every secret in the header may go to its host: an exclusion in the list can rule out a
// subdomain of the original host. checkRedirect checks each redirect, and a key in the query isn't
// carried over.
func (a *Client) CheckSecretDomains(req httpapi.RequestInput) error {
	vars := requestSecretVars(req)
	if len(vars) == 0 {
		return nil
	}
	u, err := parseURL(req.URL)
	if err != nil {
		return err
	}
	host := normalHost(u.Hostname())
	var errs []error
	for _, name := range vars {
		domains, ok := a.secretDomains[name]
		switch {
		case !ok:
			errs = append(errs, fmt.Errorf("%s has no %s on the Outbound Connector, so it isn't sent", name, name+config.SecretDomainsSuffix))
		case !config.HostIn(host, domains):
			errs = append(errs, fmt.Errorf("%s may not be sent to %q: it isn't in %s", name, host, name+config.SecretDomainsSuffix))
		default: // the host is on the secret's list
		}
	}
	return errors.Join(errs...)
}

// CheckSecretsAllowed reports each domain in a secret's SecretDomainsSuffix list, other than its
// exclusions, that the allowed domains (AllowedDomainsEnvVar) don't hold: the Outbound Connector never calls it, so the secret is never
// sent there, which usually means one of the two lists is wrong. With the allowlist disabled, or a
// secret's list DisableAllowlist, there is nothing to report. The Outbound Connector starts either way; the
// setup page's Test reports it. The error names variables and domains, never a value.
func (a *Client) CheckSecretsAllowed() error {
	if a.domains == nil {
		return nil
	}
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(a.secretDomains)) {
		for _, d := range a.secretDomains[name] {
			if !strings.HasPrefix(d, config.Exclude) && !config.HostIn(d, a.domains) {
				errs = append(errs, fmt.Errorf("%s lists %q, which isn't within %s, so the Outbound Connector won't call it",
					name+config.SecretDomainsSuffix, d, config.AllowedDomainsEnvVar))
			}
		}
	}
	return errors.Join(errs...)
}

// requestSecretVars are the secret variables req names, sorted, once each: every name in a header or
// query parameter value (see secretName). The URL and the body are never searched.
func requestSecretVars(req httpapi.RequestInput) []string {
	set := make(map[string]bool)
	if req.Headers != nil {
		for _, v := range req.Headers.AdditionalProperties {
			for _, name := range secretNames(v) {
				set[name] = true
			}
		}
	}
	if req.QueryParams != nil {
		for _, v := range req.QueryParams.AdditionalProperties {
			for _, name := range secretNames(v) {
				set[name] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(set))
}
