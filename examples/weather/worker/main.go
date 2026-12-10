// Command worker runs the weather example's wrapper: the WeatherService Nexus service, on
// NEXUS_TASK_QUEUE, with the HTTP connector's settings (see docs/wrapping.md).
package main

import (
	"fmt"
	"os"

	"github.com/temporalio/nexus-connector-outbound-http/examples/weather"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/nexushost"
)

func main() {
	if err := nexushost.Main(weather.Connector{}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
