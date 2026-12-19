package outbound

import (
	"context"

	"github.com/temporalio/nexus-connector-outbound-http/config"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/worker"
)

// This file is the steps the runner (nexus-connector-shared/runner) takes to run the Outbound
// Connector, in the order it takes them: configure, wait for the system (nothing to wait for),
// register the Nexus service, release resources. The runner does the rest: it reads and checks
// the variables (config.Sections), writes the startup log, connects to Temporal and runs the
// worker. Nothing here creates a Temporal client or worker, reads the process's environment, or
// mentions payload encryption.

// Connector is the Outbound Connector, as cmd/outbound runs it. The HTTP connector has no Inbound
// Connector.
var Connector = runner.OutboundProgram{
	Program: runner.Program{
		Settings:                  config.Sections,
		VerifyConfigurationValues: VerifyConfigurationValues,
		SetupPageTestFields: []runner.SetupPageTestField{
			{
				ID: "url", Kind: "text", Label: "Test request URL", Placeholder: "https://api.github.com/repos/temporalio/temporal/releases/latest",
				Help: "Optional. The Test sends one GET to this URL through the Outbound Connector's own request code, with the " +
					"settings above, and shows the status or the error. The host must be allowed.",
			},
			{
				ID: "secret", Kind: "instance", Family: config.SecretEnvPrefix, Label: "Send a secret",
				Help: "Optional. Send this secret with the test request as a Bearer token, as a request whose " +
					"`Authorization` header is the secret's name would. The URL's host must be in its allowed domains.",
			},
		},
	},
	NewConnector: func() runner.OutboundConnector { return &connector{} },
	EndpointName: "http-endpoint",
}

// VerifyConfigurationValues returns a secret too short to redact safely as a problem, which stops
// the program, and a HTTP_CONNECTOR_MAX_DURATION_MINUTES shorter than one attempt as a warning. The
// startup log and the setup page show both.
func VerifyConfigurationValues(values *settings.Values, env settings.Env) (warnings []string, problems error) {
	a := New(config.ConfigFrom(values), env)
	return a.Warnings(env), a.Problems(env)
}

// connector is the Outbound Connector as the runner calls it: the HTTPService Nexus service and the
// Request activity its operation starts.
type connector struct {
	a *Activities
}

// ConfigureConnector builds the HTTP connector from its settings, with an empty rate-limit cache,
// reading secrets from env when a request names one. It opens no connection.
func (c *connector) ConfigureConnector(values *settings.Values, env settings.Env) error {
	c.a = New(config.ConfigFrom(values), env)
	return nil
}

// WaitUntilExternalSystemIsReachable returns nil at once: there is no one system to wait for, only
// the hosts each request names.
func (c *connector) WaitUntilExternalSystemIsReachable(context.Context) error { return nil }

// RegisterNexusOperationHandlers registers the HTTPService Nexus service and the Request activity
// (see Activities.Register): every call on the worker shares one rate-limit cache.
func (c *connector) RegisterNexusOperationHandlers(registry worker.Registry) { c.a.Register(registry) }

// ReleaseResources does nothing: the HTTP connector holds nothing open between requests.
func (c *connector) ReleaseResources() error { return nil }
