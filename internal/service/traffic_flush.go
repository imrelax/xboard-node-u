package service

import (
	"context"
	"errors"
	"os"
	"time"
)

type trafficFlush struct {
	deadline time.Time
	reply    func(string)
}

// RequestTrafficFlush never blocks the shared WS reader. A fresh request
// cannot reuse the result of a different administrator's earlier snapshot.
func (s *Service) RequestTrafficFlush(reply func(string)) {
	select {
	case s.flushRequests <- trafficFlush{time.Now().Add(3 * time.Second), reply}:
	default:
		reply("failed")
	}
}

// The service loop alone reads kernel counters and owns batchDone. Chain the
// flush behind any existing sender, including a legacy report that may restore
// unacknowledged traffic, without blocking configuration or shutdown events.
func (s *Service) startTrafficFlush(ctx context.Context, req trafficFlush) {
	client, spool, freeze := s.trafficReporter()
	if client == nil || !freeze || ctx.Err() != nil || time.Now().After(req.deadline) || s.flushBusy.Load() {
		req.reply("failed")
		return
	}
	if enabled, _ := client.TrafficBatchCapability(); !enabled {
		req.reply("failed")
		return
	}
	// A stopped, explicitly empty roster has no live counters. A failed
	// sample must never be reported as zero traffic.
	idle := !s.kernel.IsRunning() && s.rosterKnown && len(s.lastUsers) == 0 &&
		!s.configPending && s.lastConfig != nil
	if !idle && !s.trackAndEnforce(ctx) {
		req.reply("failed")
		return
	}

	previous := s.batchDone
	var legacy <-chan struct{}
	if s.reportHasTraffic {
		legacy = s.reportDone
	}
	done := make(chan struct{})
	s.batchDone = done
	s.flushBusy.Store(true)
	go func() {
		defer close(done)
		defer s.flushBusy.Store(false)
		// Do not release the sender slot on timeout until its predecessor
		// stops writing. The panel owns the short, independent UI deadline.
		if previous != nil {
			<-previous
		}
		limited, cancel := context.WithDeadline(ctx, req.deadline)
		defer cancel()
		if legacy != nil {
			select {
			case <-legacy:
			case <-limited.Done():
				req.reply("failed")
				return
			}
		}
		if limited.Err() != nil {
			req.reply("failed")
			return
		}
		if !s.tracker.HasTraffic() {
			if names, _, err := spool.list(); errors.Is(err, os.ErrNotExist) || (err == nil && len(names) == 0) {
				req.reply("empty")
				return
			}
		}
		err := spool.report(limited, client, s.tracker, true)
		if stats, statErr := spool.status(); statErr == nil {
			s.batchStats.Store(stats)
		}
		if err != nil || limited.Err() != nil {
			req.reply("failed")
			return
		}
		req.reply("received")
	}()
}
