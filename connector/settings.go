package connector

import (
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
)

// The HTTP connector's variables are declared in httpconnector (settings.go), which library callers
// such as examples/github use too; httpconnector.Sections lists them. The runner adds its own
// (TEMPORAL_*, LOG_LEVEL, LOG_FORMAT and NEXUS_TASK_QUEUE).

// OutboundProgram is the Outbound Connector, as cmd/outbound runs it. The HTTP connector has no
// Inbound Connector.
var OutboundProgram = runner.OutboundProgram{
	Program: runner.Program{
		Settings:                  httpconnector.Sections,
		VerifyConfigurationValues: VerifyConfigurationValues,
		SetupPageTestFields: []runner.SetupPageTestField{
			{
				ID: "url", Kind: "text", Label: "Test request URL", Placeholder: "https://api.github.com/repos/temporalio/temporal/releases/latest",
				Help: "Optional. The Test sends one GET to this URL through the Outbound Connector's own request code, with the " +
					"settings above, and shows the status or the error. The host must be allowed.",
			},
			{
				ID: "secret", Kind: "instance", Family: httpconnector.SecretEnvPrefix, Label: "Send a secret",
				Help: "Optional. Send this secret with the test request as a Bearer token, as a request whose " +
					"`Authorization` header is the secret's name would. The URL's host must be in its allowed domains.",
			},
		},
	},
	NewConnector: func() runner.OutboundConnector { return &Outbound{} },
	EndpointName: "http-endpoint",
}

// SetupPageTitle is the setup page's title.
const SetupPageTitle = "HTTP connector setup"

// VerifyConfigurationValues returns the settings that are allowed but probably mistakes: a
// HTTP_CONNECTOR_MAX_DURATION_MINUTES shorter than one attempt, and a secret too short to redact
// safely. The startup log and the setup page show them. Every check that stops the program is a
// variable's own.
func VerifyConfigurationValues(values *settings.Values, env settings.Env) (warnings []string, problems error) {
	return httpconnector.New(httpconnector.ConfigFrom(values), env).Warnings(env), nil
}
