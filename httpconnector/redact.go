package httpconnector

import (
	"cmp"
	"encoding/json"
	"html"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
)

// redact replaces every secret in s with [REDACTED], in each form it can take in a response or an
// error message (see redactForms). It is best-effort: an endpoint can echo a secret in a form not
// listed, such as base64 or a hash.
//
// The forms of every secret are replaced longest first. Otherwise a secret that is part of a longer
// one ("abc" in "abcdef123") would be replaced first, leaving the rest of the longer one in plain
// sight ("[REDACTED]def123").
func redact(s string, secrets []string) string {
	var forms []string
	for _, secret := range secrets {
		if secret != "" {
			forms = append(forms, redactForms(secret)...)
		}
	}
	slices.SortFunc(forms, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	for _, form := range slices.Compact(forms) {
		s = strings.ReplaceAll(s, form, "[REDACTED]")
	}
	return s
}

// redactForms is secret as it can appear in a response or an error message: as is, escaped in a
// query or path (with upper- or lower-case hex), quoted by Go, escaped in a JSON string (by Go, and
// with "/" as "\/", as PHP and JavaScript libraries write it), and escaped in HTML (by Go's html
// package and by html/template, which writes "+" as "&#43;").
func redactForms(secret string) []string {
	quoted := strconv.Quote(secret)
	inJSON, _ := json.Marshal(secret) // a string always marshals
	jsonForm := string(inJSON[1 : len(inJSON)-1])
	forms := []string{
		secret,
		quoted[1 : len(quoted)-1],
		jsonForm,
		strings.ReplaceAll(jsonForm, "/", `\/`),
		html.EscapeString(secret),
		htmlTemplateEscaper.Replace(secret),
	}
	for _, escaped := range []string{url.QueryEscape(secret), url.PathEscape(secret)} {
		forms = append(forms, escaped, percentHex.ReplaceAllStringFunc(escaped, strings.ToLower))
	}
	return forms
}

// percentHex matches a percent-encoded byte, such as "%2F".
var percentHex = regexp.MustCompile(`%[0-9A-F]{2}`)

// htmlTemplateEscaper escapes text as html/template does in an HTML text node.
var htmlTemplateEscaper = strings.NewReplacer(
	"&", "&amp;", "'", "&#39;", `"`, "&#34;", "<", "&lt;", ">", "&gt;", "+", "&#43;", "\x00", "\uFFFD",
)

// redactResponse redacts secrets from everything in out that came from the endpoint, which can
// echo what it was sent.
func redactResponse(out *httpapi.RequestOutput, secrets []string) {
	if len(secrets) == 0 {
		return
	}
	out.Status = redact(out.Status, secrets)
	out.Body = redact(out.Body, secrets)
	for _, vs := range out.Headers.AdditionalProperties {
		for i, v := range vs {
			vs[i] = redact(v, secrets)
		}
	}
}
