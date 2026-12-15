package worker

import (
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/config"
)

// routeKey supports the legacy synchronous resolver path. Async dispatch uses
// the original model ID directly and rejects non-empty route key settings.
func routeKey(method config.RouteKeyMethod, tenantID, modelID string) string {
	if method == config.RouteKeyMethodTenant && tenantID != "" {
		return tenantID + "/" + modelID
	}
	return modelID
}
