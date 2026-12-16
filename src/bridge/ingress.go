package bridge

import (
	"fmt"

	"github.com/sandrolain/events-bridge/src/common/limits"
	"github.com/sandrolain/events-bridge/src/message"
)

// validateIngress rejects a source message whose metadata or payload exceeds the limits. Every source
// passes through here, so the limits do not depend on each connector. A read error is not a rejection:
// the pipeline already reports read failures and settles them as before.
func validateIngress(msg *message.RunnerMessage) error {
	if meta, err := msg.GetSourceMetadata(); err == nil {
		if err := limits.ValidateMetadata(meta); err != nil {
			return fmt.Errorf("source metadata rejected: %w", err)
		}
	}
	if data, err := msg.GetSourceData(); err == nil {
		if err := limits.ValidateDataSize(len(data)); err != nil {
			return fmt.Errorf("source data rejected: %w", err)
		}
	}
	return nil
}
