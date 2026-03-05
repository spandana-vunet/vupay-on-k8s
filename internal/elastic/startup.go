package elastic

import (
	"context"
	"fmt"
	"net/http"

	"github.com/elastic/go-elasticsearch/v8"
)

// RequiredAliases lists the ES aliases the service depends on.
var RequiredAliases = []string{
	"vunet-rum-trace",
	"vunet-rum-logs",
	"vunet-rum-session",
}

// ValidateAliases checks that all required aliases exist in Elasticsearch.
// Returns an error (with missing alias names) if any are absent.
func ValidateAliases(ctx context.Context, client *elasticsearch.Client) error {
	for _, alias := range RequiredAliases {
		res, err := client.Indices.ExistsAlias([]string{alias},
			client.Indices.ExistsAlias.WithContext(ctx),
		)
		if err != nil {
			return fmt.Errorf("alias check failed for %q: %w", alias, err)
		}
		defer res.Body.Close()

		if res.StatusCode == http.StatusNotFound {
			return fmt.Errorf("required Elasticsearch alias %q does not exist — create it before starting the service", alias)
		}
		if res.IsError() {
			return fmt.Errorf("alias check error for %q: %s", alias, res.String())
		}
	}
	return nil
}
