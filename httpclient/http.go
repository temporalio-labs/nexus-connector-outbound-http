// Package httpclient is the HTTP connector's request code: Send makes one HTTP request, with the
// allowlist, secrets, redaction, redirects, TLS setups and the rate limit, and returns its result or
// an ApplicationError saying how to retry. It needs no Temporal context, so the Outbound
// Connector's activity (package outbound), a typed connector or a test can run it.
package httpclient

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/config"
	"github.com/temporalio/nexus-connector-outbound-http/httpclient/outbound/httpcaller"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporalnexus"
)

// Client is the HTTP connector's calls, Send and the checks before it, plus the rate-limit cache
// they share. outbound.Activities wraps one per worker, so every call on that worker shares the
// cache.
type Client struct {
	lim            *limiter
	domains        []string      // allowed domains; nil allows any host (DisableAllowlist)
	allowRedirects bool          // whether redirects are followed
	allowHTTP      bool          // whether requests may use http, not only https
	maxTotal       time.Duration // the longest a call may take in all
	attemptTimeout time.Duration // the longest one attempt may take; each request gets requestMargin less
	// secretDomains maps each secret variable to the domains it may be sent to (SecretDomainsSuffix);
	// a nil list allows any allowed host. A variable not in it isn't sent anywhere.
	secretDomains map[string][]string
	// env is where secrets are read from when a request names one.
	env settings.Env
	// transport sends requests: Go's default, or a tlsRouter when there are TLS setups.
	transport http.RoundTripper
}

// New returns Client with cfg and an empty rate-limit cache. Requests' secrets are read
// from env when a request names one.
func New(cfg config.Config, env settings.Env) *Client {
	return &Client{
		lim:            newLimiter(cfg.RateLimitWindow),
		domains:        cfg.AllowedDomains,
		allowRedirects: cfg.AllowRedirects,
		allowHTTP:      cfg.AllowHTTP,
		maxTotal:       cfg.MaxDuration,
		attemptTimeout: cfg.AttemptTimeout,
		secretDomains:  cfg.SecretDomains,
		env:            env,
		transport:      newTransport(http.DefaultTransport, cfg.TLS),
	}
}

// CheckStart is what the request operation checks before it starts the activity: that req can be
// made, its host is allowed, the secrets it names may go there, and the caller's Nexus operation,
// with operationTimeout left (the operation-timeout header), has time for an attempt. It returns
// how long the call may take, or a BadRequest handler error saying why not, which it also logs.
//
// The reason is the handler error's Message: it is what the caller sees, as "handler error
// (BAD_REQUEST): <reason>". Its Cause, the same reason as a non-retryable ApplicationError, is
// neither sent to the caller nor logged by the SDK. The reasons name variables, hosts and the
// caller's own URL, never a secret's value; it is redacted anyway, as every other error text the
// caller gets is, in case a reason ever quotes the request as built, with its secrets filled in.
func (a *Client) CheckStart(ctx context.Context, req httpapi.RequestInput, operationTimeout string) (time.Duration, error) {
	_, err := build(ctx, a.env, req)
	if err == nil {
		err = a.CheckDomain(req.URL)
	}
	if err == nil {
		err = a.CheckTLS(req.URL)
	}
	if err == nil {
		err = a.CheckSecretDomains(req)
	}
	var total time.Duration
	if err == nil {
		total, err = a.ScheduleToClose(operationTimeout)
	}
	if err != nil {
		msg := redact(err.Error(), secrets(a.env, req))
		loggerFor(ctx).Warn("Request rejected before starting it", "error", msg)
		return 0, &nexus.HandlerError{
			Type:    nexus.HandlerErrorTypeBadRequest,
			Message: msg,
			Cause:   InvalidRequestError(errors.New(msg)),
		}
	}
	return total, nil
}

// maxResponseBytes is the largest response body Request reads. A larger one couldn't be
// returned within Temporal's payload size limit (2 MB by default) anyway.
const maxResponseBytes = 2 << 20

// maxResultBytes is the most a response may take once encoded as JSON, the form Temporal stores it
// in as the activity's result or an error's detail. Temporal refuses a payload over its size limit
// (2 MiB by default), and the SDK reports that as a retryable error, so the request would be sent
// again and again. The margin leaves room for the payload's metadata and a codec's overhead.
const maxResultBytes = maxResponseBytes - 64<<10

// logBodyBytes is how much of a response body that can't be returned is logged: the first bytes of
// it quoted, with secrets redacted.
const logBodyBytes = 256

// maxRedirects is how many redirects a request follows, as http.Client does by default.
const maxRedirects = 10

// categorizeError maps a non-2xx status code to how it is retried: kindRateLimited for 429,
// kindRetry if sending the same request again could get a different answer, kindFinal if it can't.
func categorizeError(status int) failureKind {
	switch status {
	case http.StatusTooManyRequests:
		return kindRateLimited
	case http.StatusRequestTimeout, http.StatusConflict,
		420, // Enhance Your Calm: a rate limit some servers send instead of 429
		http.StatusMisdirectedRequest, http.StatusLocked, http.StatusFailedDependency, http.StatusTooEarly:
		return kindRetry
	case http.StatusNotImplemented, http.StatusHTTPVersionNotSupported, http.StatusNetworkAuthenticationRequired:
		return kindFinal
	}
	if status >= 500 && status < 600 {
		return kindRetry
	}
	// Every other 4xx, a 3xx the client didn't follow, and any other status.
	return kindFinal
}

// Send makes one HTTP attempt. It needs no Temporal context: an activity (Request) or a library
// caller can run it. Its errors are ApplicationErrors with httpcaller's types, whose NonRetryable and
// NextRetryDelay say how to retry, and whose one detail is a RequestOutput (see errors.go); an
// activity returns them as they are.
//
//   - A request that can't be made, whose host isn't an allowed domain, or that names a secret
//     its host may not be sent, fails non-retryably (InvalidRequestError), without being sent.
//   - If another call for the same rate-limit key got a 429 within the last window, it fails
//     without being sent, and the next attempt waits for the rest of the window (NextRetryDelay).
//   - Otherwise it is sent, and the response's status decides the result (see ApplyStatus). 2xx
//     returns the response and clears the key. 429 marks the key and fails with NextRetryDelay.
//     Other statuses fail retryably or not (see categorizeError), with the response as the
//     error's detail.
func (a *Client) Send(ctx context.Context, req httpapi.RequestInput) (httpapi.RequestOutput, error) {
	logger := loggerFor(ctx)

	httpReq, err := build(ctx, a.env, req)
	if err == nil {
		err = a.CheckDomain(req.URL)
	}
	if err == nil {
		err = a.CheckTLS(req.URL)
	}
	if err == nil {
		err = a.CheckSecretDomains(req)
	}
	if err != nil {
		return httpapi.RequestOutput{}, InvalidRequestError(err)
	}

	key := RateLimitKey(req)
	if wait := a.lim.remaining(key, time.Now()); wait > 0 {
		logger.Warn("Rate limited by an earlier 429, not sending", "key", key, "retryIn", wait.String())
		return httpapi.RequestOutput{}, rateLimitedError(fmt.Sprintf("rate limited (cached) for %s", key), wait, httpapi.RequestOutput{})
	}

	secrets := secrets(a.env, req)
	start := time.Now()
	guard := &locationGuard{base: a.transport}
	resp, err := (&http.Client{Timeout: a.requestTimeout(), CheckRedirect: a.checkRedirect(secretHeaders(req)), Transport: guard}).Do(httpReq)
	guard.restore(resp)
	if err != nil {
		// A *url.Error repeats the URL sent, which can have the API key in its query; req.URL can't.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		// What is known without a usable response: how long it took and, when the client stopped at
		// a redirect (which it returns with its body closed), the redirect's status and headers, so
		// the caller can see the Location it pointed to.
		out := httpapi.RequestOutput{DurationMillis: time.Since(start).Milliseconds()}
		if resp != nil {
			out.StatusCode = int64(resp.StatusCode)
			out.Status = resp.Status
			out.Headers = httpapi.RequestOutputHeaders{AdditionalProperties: resp.Header}
			redactResponse(&out, secrets)
		}
		logger.Warn("HTTP request failed", requestLogFields(httpReq, out, "error", redact(err.Error(), secrets))...)
		// A redirect away from the allowed domains, or one refused, won't be followed on the next
		// attempt either.
		var notAllowed *redirectNotAllowedError
		var refused *redirectRefusedError
		if errors.As(err, &notAllowed) || errors.As(err, &refused) {
			return httpapi.RequestOutput{}, finalError(httpcaller.ErrorTypeRedirectRefused, redact(fmt.Sprintf("%s %v", req.URL, err), secrets), out)
		}
		if timedOut(err, start, a.requestTimeout()) {
			msg := fmt.Sprintf("calling %s: no response within %s", req.URL, a.requestTimeout())
			return httpapi.RequestOutput{}, retryableError(httpcaller.ErrorTypeRequestFailed, msg, out)
		}
		// The rest can still hold a secret the server echoed, such as in a redirect's Location.
		msg := redact(fmt.Sprintf("calling %s: %v", req.URL, err), secrets)
		// A certificate that doesn't verify won't on the next attempt either.
		var certErr *tls.CertificateVerificationError
		if errors.As(err, &certErr) {
			return httpapi.RequestOutput{}, finalError(httpcaller.ErrorTypeRequestFailed, msg, out)
		}
		return httpapi.RequestOutput{}, retryableError(httpcaller.ErrorTypeRequestFailed, msg, out)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	// The response without its body, for an error that can't return the body.
	out := httpapi.RequestOutput{
		StatusCode:     int64(resp.StatusCode),
		Status:         resp.Status,
		Headers:        httpapi.RequestOutputHeaders{AdditionalProperties: resp.Header},
		DurationMillis: time.Since(start).Milliseconds(),
	}
	redactResponse(&out, secrets)
	logger.Info("HTTP request", requestLogFields(httpReq, out)...)

	usable, err := checkBody(logger, req.URL, resp, body, err, start, a.requestTimeout(), secrets, out)
	if err != nil {
		return httpapi.RequestOutput{}, err
	}
	if usable {
		out.Body = redact(string(body), secrets)
	}
	if err := a.checkResultSize(logger, req, resp.StatusCode, &out); err != nil {
		return httpapi.RequestOutput{}, err
	}
	if err := a.ApplyStatus(ctx, req, resp.StatusCode, out); err != nil {
		return httpapi.RequestOutput{}, err
	}
	return out, nil
}

// checkResultSize makes sure out, the response to req with status, fits in a result once encoded.
// The body is measured as encoded, not as read: JSON writes each <, > and & as a six-byte escape, so
// an HTML page of 1 MB can take 6 MB. Headers count too. A response too large loses its body, and
// its headers if it is still too large. A 2xx then fails, not retried, saying the request was
// received, since sending it again would repeat whatever it did; another status keeps its own
// result, without what was dropped.
func (a *Client) checkResultSize(logger log.Logger, req httpapi.RequestInput, status int, out *httpapi.RequestOutput) error {
	size := encodedSize(*out)
	if size <= maxResultBytes {
		return nil
	}
	out.Body = ""
	if encodedSize(*out) > maxResultBytes {
		out.Headers = httpapi.RequestOutputHeaders{}
	}
	if status >= 200 && status < 300 {
		a.lim.clear(RateLimitKey(req)) // the endpoint answered, so it isn't rate limiting
		return finalError(httpcaller.ErrorTypeResponseUnusable, fmt.Sprintf("%s received the request and answered with status %d, but the response is %d bytes once encoded, "+
			"more than the %d a result can hold within Temporal's payload size limit, so it can't be returned",
			req.URL, status, size, maxResultBytes), *out)
	}
	logger.Warn("Response is too large to return once encoded, so its body isn't returned", "target", req.URL,
		"status", status, "encodedBytes", size, "limitBytes", maxResultBytes)
	return nil
}

// encodedSize is how many bytes out takes encoded as JSON, as Temporal's default data converter
// encodes it.
func encodedSize(out httpapi.RequestOutput) int {
	b, err := json.Marshal(out)
	if err != nil {
		// The generated MarshalJSON validates out, so it can fail. A result that can't be measured
		// counts as too large, never as fitting.
		return math.MaxInt
	}
	return len(b)
}

// ApplyStatus makes out, a response Send returned for req, count as if the endpoint had
// answered with status. It is what Send itself does with every response, exported for code that
// calls Send (or Request) and finds the real answer in the body, such as a 200 whose body
// says the caller is rate limited:
//
//	resp, err := a.Send(ctx, req)
//	if err == nil && bodySaysRateLimited(resp) {
//		return nil, a.ApplyStatus(ctx, req, http.StatusTooManyRequests, resp)
//	}
//
// For a 2xx it clears req's rate-limit key and returns nil. Otherwise it returns the error the
// activity must return, of type HTTPError (RateLimited for a 429) with out as its one detail, by how the status is retried
// (see categorizeError):
//
//   - 429: marks req's rate-limit key, so every call on this worker with the same key waits out
//     the window without being sent, and the next attempt waits the window too (NextRetryDelay). A
//     Retry-After header in out shorter than the window is the wait instead (see retryAfter).
//   - Retryable: the next attempt waits the retry policy's backoff.
//   - Final: NonRetryable, not retried.
//
// ctx is the caller's context: an activity's, a Nexus handler's, or any other. out should be Send's
// response, which is already redacted; ApplyStatus doesn't redact it again.
func (a *Client) ApplyStatus(ctx context.Context, req httpapi.RequestInput, status int, out httpapi.RequestOutput) error {
	key := RateLimitKey(req)
	if status >= 200 && status < 300 {
		a.lim.clear(key)
		return nil
	}

	msg := fmt.Sprintf("%s returned status %d", req.URL, status)
	if int64(status) != out.StatusCode {
		msg = fmt.Sprintf("%s returned status %d, treated as %d", req.URL, out.StatusCode, status)
	}
	switch categorizeError(status) {
	case kindRateLimited:
		// Every call on this worker with the same key now waits as long as this one.
		now := time.Now()
		wait := retryAfter(out, now, a.lim.ttl)
		a.lim.mark(key, now, wait)
		loggerFor(ctx).Warn("Rate limited", "status", status, "key", key, "retryIn", wait.String())
		return rateLimitedError(msg, wait, out)
	case kindRetry:
		return retryableError(httpcaller.ErrorTypeHTTPError, msg, out)
	default:
		return finalError(httpcaller.ErrorTypeHTTPError, msg, out)
	}
}

// timedOut reports whether err is the request, started at start, running out its timeout. Other
// timeouts, such as the transport's 30-second dial timeout, keep Go's own message.
func timedOut(err error, start time.Time, timeout time.Duration) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout() && time.Since(start) >= timeout
}

// requestLogFields are the fields of the line logged for each HTTP request sent: its method and
// host, and its status (0 without a response) and duration, then extra. Never its headers, query
// or body, which can hold secrets or personal data.
func requestLogFields(req *http.Request, out httpapi.RequestOutput, extra ...any) []any {
	return append([]any{"method", req.Method, "host", req.URL.Host, "status", out.StatusCode,
		"durationMillis", out.DurationMillis}, extra...)
}

// loggerFor is the logger for a call running with ctx: the activity's or the Nexus operation's,
// with their tags, or else slog's default.
func loggerFor(ctx context.Context) log.Logger {
	switch {
	case activity.IsActivity(ctx):
		return activity.GetLogger(ctx)
	case temporalnexus.IsNexusOperation(ctx):
		return temporalnexus.GetLogger(ctx)
	}
	return log.NewStructuredLogger(slog.Default())
}

// checkBody reports whether resp's body, read as body with readErr, can be returned. A body that
// can't (unreadable, over the limit, or not text) fails a 2xx with an error, using out, the
// response without its body. Any other status keeps its own result (see ApplyStatus), with the
// response but not its body, so a 429 is still rate limited, with its Retry-After, and a 503
// retried: checkBody then returns false and no error.
func checkBody(logger log.Logger, target string, resp *http.Response, body []byte, readErr error, start time.Time, timeout time.Duration,
	secrets []string, out httpapi.RequestOutput) (bool, error) {
	success := resp.StatusCode >= 200 && resp.StatusCode < 300
	if readErr != nil {
		if success {
			if timedOut(readErr, start, timeout) {
				msg := fmt.Sprintf("reading the response from %s: not finished within %s", target, timeout)
				return false, retryableError(httpcaller.ErrorTypeRequestFailed, msg, out)
			}
			msg := redact(fmt.Sprintf("reading the response from %s: %v", target, readErr), secrets)
			return false, retryableError(httpcaller.ErrorTypeRequestFailed, msg, out)
		}
		logger.Warn("Couldn't read the response body, so it isn't returned", "target", redact(target, secrets),
			"status", resp.StatusCode, "error", redact(readErr.Error(), secrets))
		return false, nil
	}
	if len(body) > maxResponseBytes {
		if success {
			msg := fmt.Sprintf("%s returned status %d, but its body is over the Outbound Connector's %d MiB limit, so the response isn't returned",
				target, resp.StatusCode, maxResponseBytes>>20)
			return false, finalError(httpcaller.ErrorTypeResponseUnusable, msg, out)
		}
		logger.Warn("Response body is over the size limit, so it isn't returned", "target", redact(target, secrets),
			"status", resp.StatusCode, "limitMiB", maxResponseBytes>>20)
		return false, nil
	}

	// The contract's body is a string, so it must be text: JSON would silently replace invalid bytes
	// with U+FFFD. A 2xx with such a body fails, not retried, saying the request was received:
	// sending it again would repeat whatever it did.
	if !utf8.Valid(body) {
		// Redact before cutting: a secret that crosses the cut would no longer match.
		bodyStart := redact(strconv.Quote(string(body)), secrets)
		bodyStart = bodyStart[:min(len(bodyStart), logBodyBytes)]
		logger.Warn("Response body isn't text (UTF-8), so it isn't returned", "target", redact(target, secrets),
			"status", resp.StatusCode, "contentType", resp.Header.Get("Content-Type"), "bodyBytes", len(body),
			"bodyStart", bodyStart)
		if success {
			msg := fmt.Sprintf("%s received the request and answered with status %d, but the response body isn't text (UTF-8), so it can't be returned",
				target, resp.StatusCode)
			return false, finalError(httpcaller.ErrorTypeResponseUnusable, msg, out)
		}
		return false, nil
	}
	return true, nil
}
