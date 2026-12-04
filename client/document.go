package ingestionclient

import _ "embed"

// OpenAPIDocument is ingestion's openapi.json, which this module's types, client and server
// interface are generated from. ingestionfake checks each request body against it.
//
//go:embed openapi.json
var OpenAPIDocument []byte
