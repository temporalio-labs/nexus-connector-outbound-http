package weather

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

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

// apiURL is the made-up weather API. It answers GET /v1/current?zip=<zip>, with the key in an
// X-Api-Key header, always with a 200: {"tempF": 61.5, "conditions": "Fog"}, or
// {"error": "rate_limited"} or {"error": "not_found"}.
const apiURL = "https://weather.example.com"

// apiKey names the secret variable that holds the API key. The worker's environment sets it, with
// HTTP_CONNECTOR_SECRET_WEATHER_DOMAINS=weather.example.com.
const apiKey = httpconnector.SecretEnvPrefix + "WEATHER"

// Connector is the wrapper, for nexushost to run. It has the HTTP connector's settings (allowed
// domains, secrets, timeouts, rate limit window) and serves WeatherService in place of HTTPService.
type Connector struct{ httpconnector.Connector }

// Command is how to run the wrapper's worker.
func (Connector) Command() string { return "go run ./examples/weather/worker" }

// New is the wrapper, configured as the HTTP connector is.
func (Connector) New(vals *settings.Values, env settings.Env) (connector.Instance, error) {
	return &Activities{HTTPActivities: httpconnector.New(httpconnector.ConfigFrom(vals), env), baseURL: apiURL}, nil
}

// Activities is the wrapper: the HTTP connector's calls and rate-limit cache, used in-process, plus
// the GetWeather activity.
type Activities struct {
	*httpconnector.HTTPActivities
	baseURL string
}

// Register registers WeatherService, whose operation starts GetWeather as a standalone activity,
// as the HTTP connector's own operation starts Request.
func (a *Activities) Register(r worker.Registry) {
	svc := nexus.NewService(ServiceName)
	svc.MustRegister(temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[WeatherInput, Weather]{
		Name: GetWeatherByZip.Name(),
		Start: func(
			ctx context.Context, nc temporalnexus.NexusClient, in WeatherInput, opts temporalnexus.StartTemporalOperationOptions,
		) (temporalnexus.TemporalOperationResult[Weather], error) {
			// Retry until shortly before the caller's timeout, with the connector's retry policy.
			total, err := a.ScheduleToClose(opts.Header.Get(nexus.HeaderOperationTimeout))
			if err != nil {
				return temporalnexus.TemporalOperationResult[Weather]{}, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "%v", err)
			}
			return temporalnexus.StartActivity(ctx, nc, a.ActivityOptions("weather-"+opts.RequestID, total), a.GetWeather, in)
		},
	}))
	r.RegisterNexusService(svc)
	r.RegisterActivity(a.GetWeather)
}

// Report is the HTTP connector's startup report, naming the service this worker serves.
func (a *Activities) Report(env settings.Env) ([]report.Section, []string) {
	sections, behavior := a.HTTPActivities.Report(env)
	behavior[0] = "Serve the " + ServiceName + " Nexus service, with the operation " + GetWeatherByZip.Name() + "."
	return sections, behavior
}

// GetWeather is one attempt at getting the weather for in.Zip. The connector's errors are returned
// unchanged: they say whether and when to retry.
func (a *Activities) GetWeather(ctx context.Context, in WeatherInput) (Weather, error) {
	req := httpapi.RequestInput{
		URL:         a.baseURL + "/v1/current",
		Headers:     &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"X-Api-Key": apiKey}},
		QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"zip": in.Zip}},
	}
	resp, err := a.Request(ctx, req)
	if err != nil {
		return Weather{}, err
	}

	var body struct {
		Weather
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(resp.Body), &body); err != nil {
		return Weather{}, temporal.NewNonRetryableApplicationError("weather API sent a body that isn't JSON", "", err)
	}
	switch body.Error {
	case "":
		return body.Weather, nil
	case "rate_limited":
		// The API's 200 says what a 429 would: hold back every call with this key, then retry.
		return Weather{}, a.ApplyStatus(ctx, req, http.StatusTooManyRequests, resp)
	case "not_found":
		return Weather{}, temporal.NewNonRetryableApplicationError(fmt.Sprintf("no weather for zip %q", in.Zip), ZipNotFound, nil)
	default:
		// Anything else counts as a 502: retried with backoff.
		return Weather{}, a.ApplyStatus(ctx, req, http.StatusBadGateway, resp)
	}
}
