package metrics

// Close stops background rollup and flushes ring segments.
func (c *Collector) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	// Halt the background rollup first so its periodic tick cannot race the
	// final drain: StopBackgroundRollup cancels the goroutine and blocks
	// until any in-flight sync finishes, leaving e.mu free for the drain.
	c.engine.StopBackgroundRollup()
	// Drain whatever is still buffered in the ring head on shutdown:
	// FlushMarked+Commit push the last batch into the ring and RunRollup
	// folds it through the pipeline to completion. Without this, samples
	// still in head.buffer are lost, RingCount stays 0, and the final
	// export snapshot misses the last batch.
	return c.engine.RunRollup()
}
