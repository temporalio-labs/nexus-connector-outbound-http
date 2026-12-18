package httpconnector

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/deadline"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
)

// minSecretLength is the shortest secret allowed. Every place a secret appears in a response is
// redacted, so a short one, such as "1", would also redact text that merely holds it, changing the
// data the caller gets.
const minSecretLength = 8

// Problems are settings no single variable's check can refuse, each of which stops the Outbound
// Connector at startup (through VerifyConfigurationValues): a secret shorter than minSecretLength.
// They name variables, never a secret's value.
func (a *HTTPActivities) Problems(env settings.Env) error {
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(a.secretDomains)) {
		if len(lookupSecret(env, name)) < minSecretLength {
			errs = append(errs, fmt.Errorf("%s is shorter than %d characters. Every place a secret appears in a response "+
				"is redacted, so text that merely holds a short one would be changed too", name, minSecretLength))
		}
	}
	return errors.Join(errs...)
}

// Warnings are settings that are allowed but probably mistakes, for the startup log (through
// VerifyConfigurationValues) and the setup page. They name variables, never a secret's value.
func (a *HTTPActivities) Warnings(env settings.Env) []string {
	var lines []string
	if a.maxTotal < a.attemptTimeout+deadline.CallbackMargin {
		lines = append(lines, fmt.Sprintf("%s (%s) is shorter than one attempt (%s, %s) plus %s, so a call "+
			"with no timeout of its own, or a longer one, can't finish even one attempt.",
			MaxDurationEnvVar, a.maxTotal, AttemptTimeoutEnvVar, a.attemptTimeout, deadline.CallbackMargin))
	}
	return lines
}

// Describe is the Outbound Connector's setup as lines for the setup page's Test: the allowed domains, or that the
// allowlist is disabled, then each secret variable and the hosts it may be sent to, then each TLS
// setup, its hosts, and whether it has its own CA and a client certificate. It names
// variables and domains, never a secret's value.
func (a *HTTPActivities) Describe() []string {
	lines := []string{allowlistLine(a.domains)}
	if len(a.secretDomains) == 0 {
		lines = append(lines, "Secrets: none")
	}
	for _, name := range slices.Sorted(maps.Keys(a.secretDomains)) {
		lines = append(lines, fmt.Sprintf("Secret %s may be sent to: %s", name, secretHostsLine(a.secretDomains[name], a.domains)))
	}
	r, ok := a.transport.(*tlsRouter)
	if !ok {
		return lines
	}
	for _, rt := range r.routes {
		cfg := rt.transport.TLSClientConfig
		ca, cert := "the system's certificate authorities", "no client certificate"
		if cfg.RootCAs != nil {
			ca = "its own CA"
		}
		if len(cfg.Certificates) > 0 {
			cert = "a client certificate (mTLS)"
		}
		lines = append(lines, fmt.Sprintf("TLS setup %s, for %s: %s, %s", TLSEnvPrefix+rt.name, strings.Join(rt.domains, ", "), ca, cert))
	}
	return lines
}

func allowlistLine(domains []string) string {
	if domains == nil {
		return fmt.Sprintf("Calls to any domain are allowed: the allowlist is disabled (%s is %q)", AllowedDomainsEnvVar, DisableAllowlist)
	}
	return fmt.Sprintf("Only calls to these domains are allowed (%s): %s", AllowedDomainsEnvVar, strings.Join(domains, ", "))
}

func secretHostsLine(secretDomains, allowed []string) string {
	switch {
	case secretDomains != nil:
		return strings.Join(secretDomains, ", ")
	case allowed == nil:
		return fmt.Sprintf("any host (%s)", DisableAllowlist)
	default:
		return fmt.Sprintf("any allowed domain (%s)", DisableAllowlist)
	}
}

// ActivityLine says how each call runs, for the setup page's Test.
var ActivityLine = fmt.Sprintf("Run each call as a standalone activity, retried with this connector's policy until 10 seconds "+
	"before the caller's Nexus operation times out, or %s.", MaxDurationEnvVar)
