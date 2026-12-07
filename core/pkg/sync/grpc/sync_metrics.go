package grpc

import (
	"context"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	syncDisconnectedSeconds = "feature_flag.flagd.sync.client.disconnected_seconds"
	// syncPayloadAgeSeconds is the time since the latest payload arrived on any stream (since the sync started, before
	// the first one). Unlike syncDisconnectedSeconds it keeps growing on a stream that is open but silent (ENG-19646):
	// the server resends the document as a keepalive, so on a healthy stream it never exceeds that interval.
	syncPayloadAgeSeconds = "feature_flag.flagd.sync.client.payload_age_seconds"
	// syncWatchdogReconnects counts streams the watchdog cancelled, by reason.
	syncWatchdogReconnects = "feature_flag.flagd.sync.client.watchdog_reconnects"

	reconnectReasonFirstPayload = "first_payload"
	reconnectReasonIdle         = "idle"
)

// A timestamp is retained across failed reconnect attempts and cleared only
// after a new flag payload is handed to the runtime. A connected, idle stream
// therefore reports zero regardless of how long ago the flags last changed.
func (g *Sync) markDisconnected() {
	now := time.Now()
	g.disconnectedSince.CompareAndSwap(nil, &now)
}

func (g *Sync) disconnectedSeconds(now time.Time) float64 {
	if since := g.disconnectedSince.Load(); since != nil {
		return now.Sub(*since).Seconds()
	}
	return 0
}

// payloadAgeSeconds measures on the monotonic clock: now must carry a monotonic reading (time.Now does).
func (g *Sync) payloadAgeSeconds(now time.Time) float64 {
	since := g.syncStarted.Load()
	if g.payloads.Load() > 0 {
		since = g.lastPayload.Load()
	}
	return (now.Sub(monoEpoch) - time.Duration(since)).Seconds()
}

// countWatchdogReconnect records a stream the watchdog cancelled; a no-op until the sync state is registered.
func (g *Sync) countWatchdogReconnect(reason string) {
	if count := g.watchdogReconnects.Load(); count != nil {
		(*count)(reason)
	}
}

func (g *Sync) observeSyncState() func() {
	return g.registerSyncState(otel.Meter("github.com/open-feature/flagd/core/pkg/sync/grpc"), time.Now)
}

func (g *Sync) registerSyncState(meter metric.Meter, now func() time.Time) func() {
	replica, _ := os.Hostname()
	attrs := metric.WithAttributes(
		attribute.String("replica", replica),
		attribute.String("sync_source", g.URI),
	)
	g.syncStarted.CompareAndSwap(0, int64(now().Sub(monoEpoch)))
	gauge, err := meter.Float64ObservableGauge(syncDisconnectedSeconds,
		metric.WithUnit("s"),
		metric.WithDescription("Continuous time without an up-to-date upstream sync stream; zero while connected."))
	if err != nil {
		otel.Handle(err)
		return func() {}
	}
	// The payload-age gauge and the reconnect counter are additions: if either fails to register, report it and keep
	// the disconnection gauge rather than dropping every sync metric.
	instruments := []metric.Observable{gauge}
	age, err := meter.Float64ObservableGauge(syncPayloadAgeSeconds,
		metric.WithUnit("s"),
		metric.WithDescription("Time since the latest payload from the upstream sync source, connected or not."))
	if err != nil {
		otel.Handle(err)
		age = nil
	} else {
		instruments = append(instruments, age)
	}
	if reconnects, err := meter.Int64Counter(syncWatchdogReconnects,
		metric.WithDescription("Sync streams the watchdog cancelled because no payload arrived in time.")); err != nil {
		otel.Handle(err)
	} else {
		count := func(reason string) {
			reconnects.Add(context.Background(), 1, metric.WithAttributes(
				attribute.String("replica", replica),
				attribute.String("sync_source", g.URI),
				attribute.String("reason", reason),
			))
		}
		g.watchdogReconnects.Store(&count)
	}
	registration, err := meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		at := now()
		observer.ObserveFloat64(gauge, g.disconnectedSeconds(at), attrs)
		if age != nil {
			observer.ObserveFloat64(age, g.payloadAgeSeconds(at), attrs)
		}
		return nil
	}, instruments...)
	if err != nil {
		otel.Handle(err)
		return func() {}
	}
	return func() {
		g.watchdogReconnects.Store(nil)
		if err := registration.Unregister(); err != nil {
			otel.Handle(err)
		}
	}
}
