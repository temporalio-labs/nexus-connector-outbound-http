// Package github is an example typed connector, built on the HTTP connector for one API: a
// GitHubService Nexus service whose getLatestRelease operation calls GitHub's REST API through
// httpclient/outbound. Its callers send a repository and get its latest release; they never see a URL
// or a token.
//
// This file is what callers use. A real typed connector would generate it from a contract, as
// clients/go/httpapi is generated from clients/http.nexusrpc.yaml.
package github

import (
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
)

// ServiceName is the Nexus service's name.
const ServiceName = "GitHubService"

// GetLatestRelease is the service's one operation.
var GetLatestRelease = nexus.NewOperationReference[ReleaseInput, Release]("getLatestRelease")

// ReleaseInput is getLatestRelease's input: a repository, such as temporalio/temporal.
type ReleaseInput struct {
	Owner string `json:"owner"`
	Repo  string `json:"repo"`
}

// Release is getLatestRelease's result: the repository's latest published release that isn't a
// prerelease.
type Release struct {
	Tag         string    `json:"tag"`
	Name        string    `json:"name"`
	PublishedAt time.Time `json:"publishedAt"`
	URL         string    `json:"url"`
}

// ReleaseNotFound is the Type of the non-retryable ApplicationError getLatestRelease fails with
// when GitHub answers 404: no such repository (or one the token can't see), or no release.
const ReleaseNotFound = "ReleaseNotFound"
