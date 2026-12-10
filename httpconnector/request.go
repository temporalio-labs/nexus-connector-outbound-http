package httpconnector

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"golang.org/x/net/http/httpguts"
)

// SecretEnvPrefix starts the name of every variable a request can name as a secret. Callers choose
// the URL and the variable, so without it any caller could send any of the Outbound Connector's
// environment variables, such as its Temporal API key, to a server of its choosing.
const SecretEnvPrefix = "HTTP_CONNECTOR_SECRET_"

// secretName matches a secret variable's name inside a header or query parameter value. The
// Outbound Connector replaces each match with the variable's value (see fillSecrets).
var secretName = regexp.MustCompile(SecretEnvPrefix + `[A-Z0-9_]+`)

// secretNameAnyCase matches what a caller may have meant as a secret name: the prefix and the name
// after it, in any letter case. CheckSecretNames refuses each match that isn't a secretName.
var secretNameAnyCase = regexp.MustCompile(`(?i)` + SecretEnvPrefix + `[A-Z0-9_]*`)

// CheckSecretNames reports an error if v holds the prefix, in any letter case, in a name the
// Outbound Connector can't fill in, such as "http_connector_secret_stripe" or
// "HTTP_CONNECTOR_SECRET_Stripe". Secret variables' names are upper case (see ReadSecretDomains),
// so such a name is a mistake: sent as it is, it would reach the API as literal text, or match a
// shorter variable's name. Header and query parameter values are checked; the URL and body never
// are. The error names the name, never a value.
func CheckSecretNames(v string) error {
	for _, name := range secretNameAnyCase.FindAllString(v, -1) {
		if isSecretName(name) {
			continue
		}
		fix := fmt.Sprintf("write it as %q, in upper case, as the variable on the Outbound Connector is named", strings.ToUpper(name))
		if len(name) == len(SecretEnvPrefix) {
			fix = "put the variable's name after it"
		}
		return fmt.Errorf("%q isn't a secret name the Outbound Connector can fill in: %s", name, fix)
	}
	return nil
}

// Validate reports why req can't be made, or nil if it can. The operation calls it before starting
// the activity, so a bad request fails at once without an activity.
// It reads any secret req names from the process's environment.
func Validate(req httpapi.RequestInput) error {
	_, err := build(context.Background(), settings.OS(), req)
	return err
}

// build turns req into an HTTP request, reading any secret it names from env. An error means the
// request can't be made as given.
func build(ctx context.Context, env settings.Env, req httpapi.RequestInput) (*http.Request, error) {
	u, err := parseURL(req.URL)
	if err != nil {
		return nil, err
	}
	if err := setQuery(u, env, req); err != nil {
		return nil, err
	}
	var body io.Reader // stays a nil interface with no body, which NewRequestWithContext needs
	if b := value(req.Body); b != "" {
		body = strings.NewReader(b)
	}
	httpReq, err := http.NewRequestWithContext(ctx, string(req.MethodOrDefault()), u.String(), body)
	if err != nil {
		return nil, fmt.Errorf("can't build the request: %w", err)
	}
	if err := setHeaders(httpReq, env, req); err != nil {
		return nil, err
	}
	return httpReq, nil
}

// parseURL parses rawURL, which must be an absolute http or https URL.
func parseURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL %q: %w", rawURL, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("invalid URL %q: the scheme must be http or https", rawURL)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("invalid URL %q: it has no host", rawURL)
	}
	// An IP address with a trailing dot, such as "10.0.0.5.", matches the allowlist as the address,
	// but is looked up as a name, which fails as a network error, retried until the caller's
	// timeout. Caught here, it fails at once. A name with one, such as "example.com.", resolves.
	if h, ok := strings.CutSuffix(u.Hostname(), "."); ok && isIP(h) {
		return nil, fmt.Errorf("invalid URL %q: its host is an IP address followed by a dot; write it without the dot", rawURL)
	}
	if u.User != nil {
		// The input, and so workflow history, holds the URL, and Go's client would send it as basic
		// auth. The error shows the URL without the password.
		return nil, fmt.Errorf("invalid URL %q: it has a user name or password in it, which would be stored in workflow history; "+
			"put the password in an %s* variable on the Outbound Connector and send it in Authorization, as \"Basic user:%sNAME\"",
			u.Redacted(), SecretEnvPrefix, SecretEnvPrefix)
	}
	if _, err := asciiHost(u.Hostname()); err != nil {
		return nil, fmt.Errorf("invalid URL %q: its host isn't a valid internationalized domain name: %w", rawURL, err)
	}
	// Caught here, it fails at once; at dial time it would be a network error, retried until the
	// caller's timeout.
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return nil, fmt.Errorf("invalid URL %q: the port must be from 1 to 65535", rawURL)
		}
	}
	return u, nil
}

// setQuery adds req's query parameters to u's, with every secret name in their values replaced by
// the secret (see fillSecrets). They are appended after the URL's own query, which is left exactly
// as the caller wrote it: decoding and re-encoding it would drop what Go can't parse (a pair with
// ";" or a bad escape), reorder it, and change its escaping, breaking signed URLs. A name already
// in the URL gets one more value.
func setQuery(u *url.URL, env settings.Env, req httpapi.RequestInput) error {
	if req.QueryParams == nil || len(req.QueryParams.AdditionalProperties) == 0 {
		return nil
	}
	extra := url.Values{}
	for k, v := range req.QueryParams.AdditionalProperties {
		filled, err := fillSecrets(env, v)
		if err != nil {
			return err
		}
		extra.Set(k, filled)
	}
	if u.RawQuery == "" {
		u.RawQuery = extra.Encode()
	} else {
		u.RawQuery += "&" + extra.Encode()
	}
	return nil
}

// setHeaders sets req's headers on httpReq, with every secret name in their values replaced by the
// secret (see fillHeader).
func setHeaders(httpReq *http.Request, env settings.Env, req httpapi.RequestInput) error {
	if req.Headers != nil {
		// Names that differ only in case are one header, and only one value could be sent, chosen
		// at random. Refuse them, so the header that is sent is the one checked (see
		// CheckSecretDomains) and redacted (see secrets).
		if err := checkDuplicateHeaders(req.Headers.AdditionalProperties); err != nil {
			return err
		}
		for k, v := range req.Headers.AdditionalProperties {
			// Go asks for gzip and decompresses the response only when it sets Accept-Encoding itself.
			// With the caller's, the body would arrive compressed, fail the text check, and the
			// request, already received, would fail for good. Bodies are returned as text, so the
			// caller gets the same response either way.
			if http.CanonicalHeaderKey(k) == "Accept-Encoding" {
				continue
			}
			if err := checkFramingHeader(httpReq, k, v); err != nil {
				return err
			}
			filled, err := fillHeader(env, k, v)
			if err != nil {
				return err
			}
			httpReq.Header.Set(k, filled)
		}
	}
	return checkHeaderSyntax(httpReq.Header)
}

// checkFramingHeader refuses header name with value v if it is one Go sets itself from the request
// and doesn't send as given, so the request would silently differ from the caller's: Host (Go sends
// the URL's host), Content-Length (the body's length) and Transfer-Encoding (Go sends the body with a
// Content-Length). A Host or Content-Length that matches what is sent anyway is accepted. The error
// never quotes the value.
func checkFramingHeader(httpReq *http.Request, name, v string) error {
	switch http.CanonicalHeaderKey(name) {
	case "Host":
		if !strings.EqualFold(v, httpReq.URL.Host) {
			return fmt.Errorf("header %q differs from the URL's host, and the URL's is the one sent: put the host in the URL", name)
		}
	case "Content-Length":
		if v != strconv.FormatInt(httpReq.ContentLength, 10) {
			return fmt.Errorf("header %q doesn't match the body's length, %d bytes, which is the one sent: leave it out", name, httpReq.ContentLength)
		}
	case "Transfer-Encoding":
		return fmt.Errorf("header %q can't be set: the body is sent with a Content-Length; leave it out", name)
	default: // any other header is sent as given
	}
	return nil
}

// fillHeader is the value to send for header name with value v: every secret name in v replaced by
// the secret. For Authorization (in any letter case) there are two conveniences:
//
//   - A value that is only a secret name is sent as "Bearer <secret>".
//   - "Basic user:NAME", with the credentials not yet base64-encoded, is sent as
//     "Basic base64(user:<secret>)".
func fillHeader(env settings.Env, name, v string) (string, error) {
	if http.CanonicalHeaderKey(name) == "Authorization" {
		if isSecretName(v) {
			secret, err := secretEnv(env, v)
			if err != nil {
				return "", err
			}
			return "Bearer " + secret, nil
		}
		if credentials, ok := basicCredentials(v); ok {
			plain, err := fillSecrets(env, credentials)
			if err != nil {
				return "", err
			}
			return "Basic " + base64.StdEncoding.EncodeToString([]byte(plain)), nil
		}
	}
	return fillSecrets(env, v)
}

// isSecretName reports whether v is a secret variable's name and nothing else.
func isSecretName(v string) bool {
	loc := secretName.FindStringIndex(v)
	return loc != nil && loc[0] == 0 && loc[1] == len(v)
}

// basicCredentials is the credentials of an Authorization value v in the plain basic form, "Basic
// user:NAME" or "Basic NAME:": the scheme Basic (any letter case) followed by credentials that name
// a secret and hold a colon, which the Outbound Connector fills in and encodes. Base64 never holds a
// colon, so "Basic NAME", without one, is not this form: the secret holds credentials already
// encoded, and is put in place as it is.
func basicCredentials(v string) (string, bool) {
	scheme, credentials, ok := strings.Cut(v, " ")
	if !ok || !strings.EqualFold(scheme, "Basic") || !secretName.MatchString(credentials) || !strings.Contains(credentials, ":") {
		return "", false
	}
	return credentials, true
}

// fillSecrets replaces every secret name in v (see secretName) with that variable's value from env,
// after CheckSecretNames. The error names the first variable that can't be read, never a value.
func fillSecrets(env settings.Env, v string) (string, error) {
	if err := CheckSecretNames(v); err != nil {
		return "", err
	}
	var err error
	filled := secretName.ReplaceAllStringFunc(v, func(name string) string {
		secret, e := secretEnv(env, name)
		if e != nil {
			if err == nil {
				err = e
			}
			return name
		}
		return secret
	})
	return filled, err
}

// checkDuplicateHeaders refuses names in headers that differ only in case: they are one header,
// and only one value could be sent.
func checkDuplicateHeaders(headers map[string]string) error {
	seen := make(map[string]string, len(headers))
	for _, k := range slices.Sorted(maps.Keys(headers)) {
		canonical := http.CanonicalHeaderKey(k)
		if other, ok := seen[canonical]; ok {
			return fmt.Errorf("headers %q and %q are the same header; send it once", other, k)
		}
		seen[canonical] = k
	}
	return nil
}

// checkHeaderSyntax refuses an invalid header name or value. The transport would reject these
// too, but only when sending, as a retryable error. The error names the header, never its value,
// which can be a secret.
func checkHeaderSyntax(h http.Header) error {
	for k, vs := range h {
		if !httpguts.ValidHeaderFieldName(k) {
			return fmt.Errorf("invalid header name %q", k)
		}
		for _, v := range vs {
			if !httpguts.ValidHeaderFieldValue(v) {
				return fmt.Errorf("header %q has an invalid value", k)
			}
		}
	}
	return nil
}

// secretEnv reads the secret variable envVar from env, through lookupSecret, which reads only
// variables starting with SecretEnvPrefix. The error names the variable, never its value.
func secretEnv(env settings.Env, envVar string) (string, error) {
	if strings.HasSuffix(envVar, SecretDomainsSuffix) {
		return "", fmt.Errorf("%q lists the domains a secret may be sent to; it isn't a secret", envVar)
	}
	secret := lookupSecret(env, envVar)
	if secret == "" {
		return "", fmt.Errorf("environment variable %q is unset or empty on the Outbound Connector", envVar)
	}
	return secret, nil
}

// lookupSecret is the variable name's value in env if name starts with SecretEnvPrefix, else "":
// a request can name only the Outbound Connector's secret variables, never another.
func lookupSecret(env settings.Env, name string) string {
	if !strings.HasPrefix(name, SecretEnvPrefix) {
		return ""
	}
	return settings.Get(env, name)
}

// secretNames are the secret variables named in v, in order, with repeats.
func secretNames(v string) []string {
	return secretName.FindAllString(v, -1)
}

// secretHeaders maps the canonical name of each of req's headers whose value names a secret
// variable to the variables it names. The Outbound Connector fills the secrets in, so they stay out
// of the request and its history, and on a redirect drops each header that leaves the original
// site or goes to a host one of its secrets' _DOMAINS lists doesn't allow (see checkRedirect).
func secretHeaders(req httpapi.RequestInput) map[string][]string {
	if req.Headers == nil {
		return nil
	}
	headers := map[string][]string{}
	for k, v := range req.Headers.AdditionalProperties {
		if names := secretNames(v); len(names) > 0 {
			headers[http.CanonicalHeaderKey(k)] = names
		}
	}
	return headers
}

// secrets are the values of the secret variables req names that are set in env, for redact: each
// variable's value and, for a plain basic Authorization header, the base64 credentials it is sent
// as.
func secrets(env settings.Env, req httpapi.RequestInput) []string {
	var values []string
	for _, name := range requestSecretVars(req) {
		if v := lookupSecret(env, name); v != "" {
			values = append(values, v)
		}
	}
	if req.Headers != nil {
		for k, v := range req.Headers.AdditionalProperties {
			if http.CanonicalHeaderKey(k) != "Authorization" {
				continue
			}
			if credentials, ok := basicCredentials(v); ok {
				if plain, err := fillSecrets(env, credentials); err == nil {
					values = append(values, base64.StdEncoding.EncodeToString([]byte(plain)))
				}
			}
		}
	}
	return values
}

// value is *p, or "" if p is nil.
func value(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// RateLimitKey identifies a rate-limit bucket: the method and URL plus who is calling. The method
// is in it because APIs often limit writes apart from reads on the same URL, so a 429 for a POST
// doesn't hold back the GETs. The caller is the secret variables the request names, by name (never
// value), else "anon"; for the plain basic form, "Basic user:NAME", the user comes first, so users
// who share a secret are rate limited apart.
func RateLimitKey(req httpapi.RequestInput) string {
	identity := strings.Join(requestSecretVars(req), ",")
	if identity == "" {
		identity = "anon"
	}
	if user := basicUser(req); user != "" {
		identity = user + "@" + identity
	}
	return string(req.MethodOrDefault()) + " " + req.URL + "|" + identity
}

// basicUser is the user in req's Authorization header if it has the plain basic form (see
// basicCredentials) and the user isn't the secret, else "".
func basicUser(req httpapi.RequestInput) string {
	if req.Headers == nil {
		return ""
	}
	for k, v := range req.Headers.AdditionalProperties {
		if http.CanonicalHeaderKey(k) != "Authorization" {
			continue
		}
		if credentials, ok := basicCredentials(v); ok {
			if user, _, _ := strings.Cut(credentials, ":"); !secretName.MatchString(user) {
				return user
			}
		}
	}
	return ""
}
