// Command worker runs the GitHub example's typed connector: the GitHubService Nexus service, on
// NEXUS_TASK_QUEUE, with the HTTP connector's settings (see docs/typed-connector.md).
package main

import (
	"fmt"
	"os"

	"github.com/temporalio/nexus-connector-outbound-http/examples/github"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
)

func main() {
	if err := runner.RunOutboundConnector(github.OutboundProgram); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
