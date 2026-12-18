// Package connector is the HTTP connector as the runner (nexus-connector-shared/runner) runs it: its
// program and the Outbound Connector's methods. The requests themselves are package httpconnector.
// This package never creates a Temporal client or worker, reads the process's environment, or
// mentions payload encryption.
package connector

import (
	"context"

	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/worker"
)

// Outbound is the Outbound Connector: the HTTPService Nexus service and the Request activity its
// operation starts.
type Outbound struct {
	a *httpconnector.HTTPActivities
}

// ConfigureConnector builds the HTTP connector from its settings, with an empty rate-limit cache,
// reading secrets from env when a request names one. It opens no connection.
func (o *Outbound) ConfigureConnector(values *settings.Values, env settings.Env) error {
	o.a = httpconnector.New(httpconnector.ConfigFrom(values), env)
	return nil
}

// WaitUntilExternalSystemIsReachable returns nil at once: there is no one system to wait for, only
// the hosts each request names.
func (o *Outbound) WaitUntilExternalSystemIsReachable(context.Context) error { return nil }

// RegisterNexusOperationHandlers registers the HTTPService Nexus service and the Request activity
// (see httpconnector.HTTPActivities.Register): every call on the worker shares one rate-limit cache.
func (o *Outbound) RegisterNexusOperationHandlers(registry worker.Registry) { o.a.Register(registry) }

// ReleaseResources does nothing: the HTTP connector holds nothing open between requests.
func (o *Outbound) ReleaseResources() error { return nil }
