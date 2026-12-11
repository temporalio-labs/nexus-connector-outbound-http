// Package secretname holds the rules for naming a secret in a request, shared by the Outbound
// Connector (package httpconnector), which fills secrets in, and the drop-in client (package
// httpcaller), which checks names before anything is sent.
package secretname

import (
	"fmt"
	"regexp"
	"strings"
)

// Prefix starts the name of every variable a request can name as a secret. Callers choose the URL
// and the variable, so without it any caller could send any of the Outbound Connector's
// environment variables, such as its Temporal API key, to a server of its choosing.
const Prefix = "HTTP_CONNECTOR_SECRET_"

// Pattern matches a secret variable's name inside a header or query parameter value. The Outbound
// Connector replaces each match with the variable's value.
var Pattern = regexp.MustCompile(Prefix + `[A-Z0-9_]+`)

// anyCase matches what a caller may have meant as a secret name: the prefix and the name after it,
// in any letter case. Check refuses each match that isn't a Pattern.
var anyCase = regexp.MustCompile(`(?i)` + Prefix + `[A-Z0-9_]*`)

// Is reports whether v is a secret variable's name and nothing else.
func Is(v string) bool {
	loc := Pattern.FindStringIndex(v)
	return loc != nil && loc[0] == 0 && loc[1] == len(v)
}

// Check reports an error if v holds the prefix, in any letter case, in a name the Outbound
// Connector can't fill in, such as "http_connector_secret_github" or
// "HTTP_CONNECTOR_SECRET_GitHub". The error names the name, never a value.
func Check(v string) error {
	for _, name := range anyCase.FindAllString(v, -1) {
		if Is(name) {
			continue
		}
		fix := fmt.Sprintf("write it as %q, in upper case, as the variable on the Outbound Connector is named", strings.ToUpper(name))
		if len(name) == len(Prefix) {
			fix = "put the variable's name after it"
		}
		return fmt.Errorf("%q isn't a secret name the Outbound Connector can fill in: %s", name, fix)
	}
	return nil
}
