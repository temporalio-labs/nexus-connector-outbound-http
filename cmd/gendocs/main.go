// Command gendocs updates the settings reference in docs/setup.md: a table of every environment
// variable the Outbound Connector reads, with its default and help, built from the same
// declarations the program uses. Run `make docs` after adding or changing a variable; a test fails
// while the docs are out of date.
//
// It replaces only the text between the settings markers in docs/setup.md.
package main

import (
	"flag"
	"log"
	"os"

	"github.com/temporalio/nexus-connector-outbound-http/config"
	"github.com/temporalio/nexus-connector-outbound-http/httpclient/outbound"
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
	p := runner.OutboundSettings(outbound.Connector)
	for _, s := range p.Sections {
		for _, v := range s.Variables {
			if v.Name == "TEMPORAL_ADDRESS" {
				v.Docs = config.TemporalDocs
			}
		}
	}
	return settings.Markdown(p)
}
