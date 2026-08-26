package metrics

// Close stops background rollup and flushes ring segments.
func (c *Collector) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.engine.StopBackgroundRollup()
	return nil
}
