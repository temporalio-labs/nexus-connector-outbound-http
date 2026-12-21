package config

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/temporalio/nexus-connector-outbound-http/internal/secretname"
)

// ReadSecretDomains reads, for each secret variable in environ (name=value pairs, as
// settings.Env.Environ returns them), the domains in its SecretDomainsSuffix variable: the
// secrets' check in settings.go, which ConfigFrom gives to httpclient.New as Config.SecretDomains. A
// secret variable is one that
// starts with SecretEnvPrefix, doesn't end with SecretDomainsSuffix, and isn't empty. A nil list,
// from DisableAllowlist, allows any host the allowlist allows. It reports every secret without a
// valid list, every list whose secret is unset or empty, and every secret that starts with a scheme
// (see checkNoScheme), in one error. The error names variables, never values, in case a secret was
// put in a list's variable by mistake.
func ReadSecretDomains(environ []string) (map[string][]string, error) {
	secretVars := make(map[string]bool)
	lists := make(map[string]string) // secret variable → its list's value
	badNames := make(map[string]bool)
	var schemeErrs []error
	for _, kv := range environ {
		name, v, _ := strings.Cut(kv, "=")
		if !strings.HasPrefix(name, SecretEnvPrefix) {
			continue
		}
		if base := strings.TrimSuffix(name, SecretDomainsSuffix); !secretname.Is(base) {
			badNames[base] = true
			continue
		}
		if secretVar, ok := strings.CutSuffix(name, SecretDomainsSuffix); ok {
			lists[secretVar] = v
		} else if v != "" {
			secretVars[name] = true
			if err := checkNoScheme(name, v); err != nil {
				schemeErrs = append(schemeErrs, err)
			}
		}
	}
	domains := make(map[string][]string, len(secretVars))
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(badNames)) {
		errs = append(errs, fmt.Errorf("%s: after %s, a secret's name may use only A-Z, 0-9 and _, so a request can name it; rename it",
			name, SecretEnvPrefix))
	}
	slices.SortFunc(schemeErrs, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })
	errs = append(errs, schemeErrs...)
	for _, name := range slices.Sorted(maps.Keys(secretVars)) {
		listVar := name + SecretDomainsSuffix
		v, ok := lists[name]
		if base, typo := strings.CutSuffix(name, "_DOMAIN"); typo && !ok && secretVars[base] {
			errs = append(errs, fmt.Errorf("%s looks like a misspelling of %s: a list's name ends in %s",
				name, base+SecretDomainsSuffix, SecretDomainsSuffix))
			continue
		}
		if !ok || strings.TrimSpace(v) == "" {
			errs = append(errs, fmt.Errorf("%s needs %s: set it to the domains the secret may be sent to, such as \"api.example.com\", or to %q to allow any host the Outbound Connector may call",
				name, listVar, DisableAllowlist))
			continue
		}
		d, err := ParseDomains(listVar, v, false)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		domains[name] = d
	}
	for _, name := range slices.Sorted(maps.Keys(lists)) {
		if !secretVars[name] {
			errs = append(errs, fmt.Errorf("%s is set, but %s, the secret it is for, is unset or empty", name+SecretDomainsSuffix, name))
		}
	}
	return domains, errors.Join(errs...)
}

// checkNoScheme reports an error if the secret variable name's value, v, starts with a scheme: the
// variable holds only the key, and the Outbound Connector adds the scheme (see fillHeader). This
// also catches a variable set up the old way, holding the whole Authorization header. Bearer and
// Basic, in any letter case, are named; any other value of the form "<scheme> <key>", one word and
// a space then text with no space, such as "token ghp_x", is refused too, or it would be sent as
// "Bearer token ghp_x". The error names the variable, never its value.
func checkNoScheme(name, v string) error {
	// A key never has spaces around it or control characters in it, and a header can't carry them:
	// such a value, often from a file with a trailing newline, would fail every request that names it.
	if v != strings.TrimSpace(v) {
		return fmt.Errorf("%s starts or ends with a space or line break: it should hold only the key", name)
	}
	if strings.ContainsFunc(v, unicode.IsControl) {
		return fmt.Errorf("%s holds a control character, such as a tab or line break: it should hold only the key", name)
	}
	for _, scheme := range []string{"Bearer ", "Basic "} {
		if len(v) >= len(scheme) && strings.EqualFold(v[:len(scheme)], scheme) {
			return fmt.Errorf("%s starts with %q: it should hold only the key; the Outbound Connector adds the scheme", name, scheme)
		}
	}
	if schemeAndKey.MatchString(v) {
		return fmt.Errorf("%s looks like \"<scheme> <key>\": it should hold only the key; the Outbound Connector adds the scheme (Bearer for a bare name in Authorization)", name)
	}
	return nil
}

// schemeAndKey matches a value of the form "<scheme> <key>": an HTTP auth scheme name (RFC 9110
// token characters), one space, then a key with no space.
var schemeAndKey = regexp.MustCompile(`^[A-Za-z0-9!#$%&'*+.^_|~-]+ [^ ]+$`)
