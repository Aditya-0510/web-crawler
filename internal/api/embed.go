// Package api serves the REST API. The OpenAPI document is embedded so the
// binary can publish its own contract at /openapi.yaml.
package api

import "embed"

//go:embed assets/openapi.yaml
var specFS embed.FS
