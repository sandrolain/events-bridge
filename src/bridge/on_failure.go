package bridge

// initializeOnFailure constructs the onFailure destination runners. Their pipeline
// indexes follow the main and afterReply runners, so service grant errors and logs
// name a unique runner index.
func (b *EventsBridge) initializeOnFailure() error {
	if b.cfg.OnFailure == nil {
		return nil
	}
	if err := b.cfg.OnFailure.Validate(); err != nil {
		return err
	}
	base := len(b.runners) + len(b.afterReplyRunners)
	for i, cfg := range b.cfg.OnFailure.Runners {
		runner, err := b.loadRunner(base+i, cfg, "onFailure", i)
		if err != nil {
			return err
		}
		b.onFailureRunners = append(b.onFailureRunners, RunnerItem{Config: cfg, Runner: runner})
	}
	return nil
}
