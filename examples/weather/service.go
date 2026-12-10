// Package weather is an example of wrapping the HTTP connector for one API: a WeatherService Nexus
// service whose getWeatherByZip operation calls a made-up weather API through httpconnector. Its
// callers send a zip code and get the weather; they never see a URL or an API key.
//
// This file is what callers use. A real wrapper would generate it from a contract, as
// clients/go/httpapi is generated from clients/http.nexusrpc.yaml.
package weather

import "github.com/nexus-rpc/sdk-go/nexus"

// ServiceName is the Nexus service's name.
const ServiceName = "WeatherService"

// GetWeatherByZip is the service's one operation.
var GetWeatherByZip = nexus.NewOperationReference[WeatherInput, Weather]("getWeatherByZip")

// WeatherInput is getWeatherByZip's input.
type WeatherInput struct {
	Zip string `json:"zip"`
}

// Weather is getWeatherByZip's result.
type Weather struct {
	TempF      float64 `json:"tempF"`
	Conditions string  `json:"conditions"`
}

// ZipNotFound is the Type of the non-retryable ApplicationError getWeatherByZip fails with when the
// API knows no such zip code.
const ZipNotFound = "ZipNotFound"
