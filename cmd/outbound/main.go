// Command outbound is the Outbound Connector, the HTTP connector's one program: a Temporal worker
// that serves the HTTPService Nexus service and the Request activity its operation starts. The
// runner does everything about running it; the connector package is the HTTP connector's code. Its
// settings are environment variables: see docs/setup.md. This file never changes.
package main

import (
	"fmt"
	"os"

	"github.com/temporalio/nexus-connector-outbound-http/connector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
)

func main() {
	if err := runner.RunOutboundConnector(connector.OutboundProgram); err != nil {
		// For people, like the startup log: every problem that kept it from starting, one per line.
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
