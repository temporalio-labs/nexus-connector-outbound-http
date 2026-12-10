// Command outbound runs the Outbound Connector, the HTTP connector's one program: the HTTPService Nexus
// service and the Request activity its operation starts.
//
// nexushost runs it: it connects with the standard Temporal client configuration (the TEMPORAL_*
// environment variables and the profile file the temporal CLI uses) and polls NEXUS_TASK_QUEUE. The
// namespace and the task queue have no default: it won't start without them. Every variable it
// reads is in nexushost.Program(httpconnector.Connector{}).
package main

import (
	"fmt"
	"os"

	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/nexushost"
)

func main() {
	if err := nexushost.Main(httpconnector.Connector{}); err != nil {
		// For people, like the startup report: every problem that kept it from starting, one per line.
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
