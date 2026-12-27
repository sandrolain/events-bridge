package telemetry

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// The dashboard reads these names from the metrics API.
func TestBrokerQueueStatsJSONNames(t *testing.T) {
	encoded, err := json.Marshal(BrokerQueueStats{Pending: 1, Delayed: 2, Dead: 3})
	require.NoError(t, err)
	require.JSONEq(t, `{"pending":1,"delayed":2,"dead":3}`, string(encoded))
}
