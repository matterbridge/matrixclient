package matrixclient

import (
	"context"
	"errors"
	"time"
)

const (
	suspendWatchdogInterval = 30 * time.Second
	suspendWatchdogDrift    = 15 * time.Second
)

var errSuspendResume = errors.New("system suspend/resume")

func (c *Client) beginSyncAttempt() (context.Context, context.CancelFunc) {
	syncCtx, cancel := context.WithCancel(c.ctx)

	c.syncCancelMu.Lock()
	c.syncCancel = cancel
	c.syncRestarted = false
	c.syncCancelMu.Unlock()

	return syncCtx, cancel
}

func (c *Client) endSyncAttempt(cancel context.CancelFunc) bool {
	c.syncCancelMu.Lock()
	restarted := c.syncRestarted
	c.syncCancel = nil
	c.syncRestarted = false
	c.syncCancelMu.Unlock()

	cancel()

	return restarted
}

func (c *Client) cancelActiveSync() bool {
	c.syncCancelMu.Lock()
	cancel := c.syncCancel

	if cancel == nil || c.syncRestarted {
		c.syncCancelMu.Unlock()

		return false
	}

	c.syncRestarted = true
	c.syncCancelMu.Unlock()

	cancel()

	return true
}

func (c *Client) handleSuspendRestart(restarted bool, err error) bool {
	if !restarted || (err != nil && !errors.Is(err, context.Canceled)) {
		return false
	}

	if c.connected.Swap(false) {
		c.notifyDisconnect(errSuspendResume)
	}

	return true
}

func (c *Client) closeIdleConnections() {
	if c.mc != nil && c.mc.Client != nil {
		c.mc.Client.CloseIdleConnections()
	}
}

func (c *Client) runSuspendWatchdog() {
	ticker := time.NewTicker(suspendWatchdogInterval)
	defer ticker.Stop()

	c.runSuspendWatchdogLoop(c.ctx, ticker.C, time.Now, suspendWatchdogInterval+suspendWatchdogDrift)
}

func (c *Client) runSuspendWatchdogLoop(ctx context.Context, tickCh <-chan time.Time, nowFn func() time.Time, threshold time.Duration) {
	// Strip monotonic reading via .Round(0) so wall-clock jumps across laptop
	// suspend/resume are detected immediately on the first tick after wake.
	prevWall := nowFn().Round(0)

	for {
		select {
		case <-ctx.Done():
			return
		case <-tickCh:
			nowWall := nowFn().Round(0)
			wallDelta := nowWall.Sub(prevWall)
			prevWall = nowWall

			if wallDelta <= threshold {
				continue
			}

			c.handleSuspendResume(ctx, wallDelta)
		}
	}
}

func (c *Client) handleSuspendResume(ctx context.Context, wallDelta time.Duration) {
	if ctx.Err() != nil || c.sessionExpired.Load() || !c.synced.Load() {
		return
	}

	if !c.cancelActiveSync() {
		return
	}

	if c.logger != nil {
		c.logger.Warnf("Matrix wall-clock jump detected (%s, system suspend/resume); restarting sync", wallDelta.Round(time.Second))
	}

	c.closeIdleConnections()
}
