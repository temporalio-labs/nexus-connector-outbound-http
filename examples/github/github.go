package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/connector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
)

// apiURL is GitHub's REST API. GET /repos/{owner}/{repo}/releases/latest answers 200 with the
// release, or 404. It needs no token for a public repository, but without one GitHub allows 60
// requests an hour.
const apiURL = "https://api.github.com"

// tokenVar names the secret variable that holds an optional GitHub token. The worker's
// environment sets it, with HTTP_CONNECTOR_SECRET_GITHUB_DOMAINS=api.github.com.
const tokenVar = httpconnector.SecretEnvPrefix + "GITHUB"

// Connector is the typed connector, for nexushost to run. It has the HTTP connector's settings (allowed
// domains, secrets, timeouts, rate limit window) and serves GitHubService in place of HTTPService.
type Connector struct{ httpconnector.Connector }

// Command is how to run the typed connector's worker.
func (Connector) Command() string { return "go run ./examples/github/worker" }

// New is the typed connector, configured as the HTTP connector is. A request naming an unset
// secret fails, so the token is named only if it is set.
func (Connector) New(vals *settings.Values, env settings.Env) (connector.Instance, error) {
	return &Activities{
		HTTPActivities: httpconnector.New(httpconnector.ConfigFrom(vals), env),
		baseURL:        apiURL,
		useToken:       settings.Get(env, tokenVar) != "",
	}, nil
}

// Activities is the typed connector: the HTTP connector's calls and rate-limit cache, used in-process, plus
// the GetLatestRelease activity.
type Activities struct {
	*httpconnector.HTTPActivities
	baseURL  string
	useToken bool
}

// Register registers GitHubService, whose operation starts GetLatestRelease as a standalone
// activity, as the HTTP connector's own operation starts Request.
func (a *Activities) Register(r worker.Registry) {
	svc := nexus.NewService(ServiceName)
	svc.MustRegister(temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[ReleaseInput, Release]{
		Name: GetLatestRelease.Name(),
		Start: func(
			ctx context.Context, nc temporalnexus.NexusClient, in ReleaseInput, opts temporalnexus.StartTemporalOperationOptions,
		) (temporalnexus.TemporalOperationResult[Release], error) {
			// Retry until shortly before the caller's timeout, with the connector's retry policy.
			total, err := a.ScheduleToClose(opts.Header.Get(nexus.HeaderOperationTimeout))
			if err != nil {
				return temporalnexus.TemporalOperationResult[Release]{}, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "%v", err)
			}
			return temporalnexus.StartActivity(ctx, nc, a.ActivityOptions("github-"+opts.RequestID, total), a.GetLatestRelease, in)
		},
	}))
	r.RegisterNexusService(svc)
	r.RegisterActivity(a.GetLatestRelease)
}

// Report is the HTTP connector's startup report, naming the service this worker serves.
func (a *Activities) Report(env settings.Env) ([]report.Section, []string) {
	sections, behavior := a.HTTPActivities.Report(env)
	behavior[0] = "Serve the " + ServiceName + " Nexus service, with the operation " + GetLatestRelease.Name() + "."
	return sections, behavior
}

// request is the HTTP request for in's latest release.
func (a *Activities) request(in ReleaseInput) httpapi.RequestInput {
	headers := map[string]string{"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
	if a.useToken {
		headers["Authorization"] = tokenVar // sent as Bearer <token>
	}
	return httpapi.RequestInput{
		URL:     fmt.Sprintf("%s/repos/%s/%s/releases/latest", a.baseURL, url.PathEscape(in.Owner), url.PathEscape(in.Repo)),
		Headers: &httpapi.RequestInputHeaders{AdditionalProperties: headers},
	}
}

// GetLatestRelease is one attempt at getting in's latest release. The connector's errors are
// returned unchanged, except a 404 and GitHub's rate limit: they say whether and when to retry.
func (a *Activities) GetLatestRelease(ctx context.Context, in ReleaseInput) (Release, error) {
	req := a.request(in)
	resp, err := a.Request(ctx, req)
	var appErr *temporal.ApplicationError
	var out httpapi.RequestOutput
	if errors.As(err, &appErr) && appErr.Details(&out) == nil {
		switch {
		case out.StatusCode == http.StatusNotFound:
			return Release{}, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("no release found for %s/%s", in.Owner, in.Repo), ReleaseNotFound, nil)
		case rateLimited(out):
			// GitHub answers its rate limit with a 403 the connector would never retry: treat it as
			// the 429 it is, retried once the limit resets.
			return Release{}, a.ApplyStatus(ctx, req, http.StatusTooManyRequests, untilReset(out))
		}
	}
	if err != nil {
		return Release{}, err
	}

	var body struct {
		TagName     string    `json:"tag_name"`
		Name        string    `json:"name"`
		PublishedAt time.Time `json:"published_at"`
		HTMLURL     string    `json:"html_url"`
	}
	if err := json.Unmarshal([]byte(resp.Body), &body); err != nil {
		return Release{}, temporal.NewNonRetryableApplicationError("GitHub sent a body that isn't a release", "", err)
	}
	return Release{Tag: body.TagName, Name: body.Name, PublishedAt: body.PublishedAt, URL: body.HTMLURL}, nil
}

// rateLimited reports whether out is GitHub's primary rate limit: a 403 or 429 with no requests
// remaining.
func rateLimited(out httpapi.RequestOutput) bool {
	return (out.StatusCode == http.StatusForbidden || out.StatusCode == http.StatusTooManyRequests) &&
		http.Header(out.Headers.AdditionalProperties).Get("X-Ratelimit-Remaining") == "0"
}

// untilReset gives out a Retry-After header for the seconds until GitHub's x-ratelimit-reset (a
// Unix time), which ApplyStatus waits instead of the rate-limit window when that is shorter.
func untilReset(out httpapi.RequestOutput) httpapi.RequestOutput {
	h := http.Header(out.Headers.AdditionalProperties).Clone()
	reset, err := strconv.ParseInt(h.Get("X-Ratelimit-Reset"), 10, 64)
	if wait := time.Until(time.Unix(reset, 0)); err == nil && wait > 0 {
		h.Set("Retry-After", strconv.FormatInt(int64(wait/time.Second)+1, 10))
		out.Headers.AdditionalProperties = h
	}
	return out
}
