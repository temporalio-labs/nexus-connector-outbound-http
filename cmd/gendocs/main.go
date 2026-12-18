// Command gendocs writes the tables of environment variables in docs/setup.md, between the
// settings.StartMarker and settings.EndMarker lines, from the program's settings. Run it from the
// repository root, through `make docs`, after changing a variable; a test fails while
// docs/setup.md is out of date.
package main

import (
	"flag"
	"log"
	"os"

	"github.com/temporalio/nexus-connector-outbound-http/connector"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
)

func main() {
	path := flag.String("file", "docs/setup.md", "the Markdown file to update")
	flag.Parse()
	doc, err := os.ReadFile(*path)
	if err != nil {
		log.Fatal(err)
	}
	updated, err := settings.ReplaceGenerated(string(doc), generated())
	if err != nil {
		log.Fatalf("%s: %v", *path, err)
	}
	if err := os.WriteFile(*path, []byte(updated), 0o644); err != nil {
		log.Fatal(err)
	}
}

// generated is the tables: the Outbound Connector's variables, with TEMPORAL_ADDRESS linking to
// the section on connecting to Temporal Cloud.
func generated() string {
	p := runner.OutboundSettings(connector.OutboundProgram)
	for _, s := range p.Sections {
		for _, v := range s.Variables {
			if v.Name == "TEMPORAL_ADDRESS" {
				v.Docs = httpconnector.TemporalDocs
			}
		}
	}
	return settings.Markdown(p)
}
