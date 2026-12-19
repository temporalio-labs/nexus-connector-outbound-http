// Command configui serves the setup page, for working out and testing the connector's settings
// before running it: go run ./cmd/configui, then open http://localhost:8090. It shows and tests the
// Outbound Connector through the same connector methods it runs; the HTTP connector has no Inbound
// Connector.
//
//	go run ./cmd/configui                          # then open http://localhost:8090
//	go run ./cmd/configui --addr localhost:9000
package main

import (
	"log"
	"os"

	"github.com/temporalio/nexus-connector-outbound-http/config"
	"github.com/temporalio/nexus-connector-outbound-http/httpclient/outbound"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/configui"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner/setuppage"
)

// programs are the setup page's programs: the Outbound Connector only.
var programs = setuppage.Programs(&outbound.Connector, nil, "./endpoint-description.md")

func main() {
	if err := configui.Run(config.SetupPageTitle, os.Args[1:], programs); err != nil {
		log.Fatal(err)
	}
}
