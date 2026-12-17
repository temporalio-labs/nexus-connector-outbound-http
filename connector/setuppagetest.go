package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
	"go.temporal.io/sdk/temporal"
)

// RunSetupPageTest is the setup page's Test of the configured connector: what it allows, any
// secret domain the allowlist doesn't allow, and, if fields has a url, the result of one GET sent
// through the Outbound Connector's own request code, with the secret fields["secret"] names, if
// any. The request goes out for real.
func (o *Outbound) RunSetupPageTest(ctx context.Context, fields map[string]string) runner.SetupPageTestResult {
	var r runner.SetupPageTestResult
	r.Passed = append(o.a.Describe(), httpconnector.ActivityLine)
	if err := o.a.CheckSecretsAllowed(); err != nil {
		r.Problems = strings.Split(err.Error(), "\n")
	}
	url := strings.TrimSpace(fields["url"])
	if url == "" {
		return r
	}
	req := httpapi.RequestInput{URL: url}
	label := "GET " + url
	if name := fields["secret"]; name != "" {
		envVar := httpconnector.SecretEnvPrefix + name
		req.Headers = &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"Authorization": envVar}}
		label += " with " + envVar
	}
	// Send is one attempt of the Request activity, without the heartbeats only an activity needs.
	out, err := o.a.Send(ctx, req)
	if err != nil {
		r.Problems = append(r.Problems, label+": "+describeError(err))
		return r
	}
	r.Passed = append(r.Passed, fmt.Sprintf("%s: %s in %d ms; %s", label, out.Status, out.DurationMillis, summary(out)))
	return r
}

// describeError is the Outbound Connector's error message, with the response's status if it has
// one.
func describeError(err error) string {
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) {
		return err.Error()
	}
	msg := ae.Message()
	var out httpapi.RequestOutput
	if ae.HasDetails() && ae.Details(&out) == nil && out.Status != "" {
		msg += " (" + out.Status + "; " + summary(out) + ")"
	}
	return msg
}

// summary is a response's headers in brief: its Content-Type, how many headers, and the body's
// size. The body and other header values aren't shown.
func summary(out httpapi.RequestOutput) string {
	h := http.Header(out.Headers.AdditionalProperties)
	parts := []string{fmt.Sprintf("%d headers", len(h))}
	if ct := h.Get("Content-Type"); ct != "" {
		parts = append(parts, "Content-Type "+ct)
	}
	return strings.Join(append(parts, fmt.Sprintf("%d-byte body", len(out.Body))), ", ")
}
