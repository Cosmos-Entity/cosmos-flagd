package grpc

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"buf.build/gen/go/open-feature/flagd/grpc/go/flagd/sync/v1/syncv1grpc"
	v1 "buf.build/gen/go/open-feature/flagd/protocolbuffers/go/flagd/sync/v1"
	"github.com/open-feature/flagd/core/pkg/logger"
	"github.com/open-feature/flagd/core/pkg/sync"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	msdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type metricTestStream struct {
	syncv1grpc.FlagSyncService_SyncFlagsClient
	receive func() (*v1.SyncFlagsResponse, error)
}

func (s metricTestStream) Recv() (*v1.SyncFlagsResponse, error) { return s.receive() }

func collectSyncGauges(t *testing.T, reader *msdk.ManualReader) []metricdata.DataPoint[float64] {
	t.Helper()
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	var points []metricdata.DataPoint[float64]
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name == syncDisconnectedSeconds {
				points = append(points, instrument.Data.(metricdata.Gauge[float64]).DataPoints...)
			}
		}
	}
	return points
}

func TestSyncDisconnectionGaugeTracksRecoveryAndSubsequentLoss(t *testing.T) {
	reader := msdk.NewManualReader()
	provider := msdk.NewMeterProvider(msdk.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	g := &Sync{URI: "sync.example:8015", Logger: logger.NewLogger(nil, false)}
	start := time.Now()
	g.disconnectedSince.Store(&start)
	now := start.Add(10 * time.Minute)
	unregister := g.registerSyncState(provider.Meter("test"), func() time.Time { return now })
	t.Cleanup(unregister)
	read := func() float64 {
		points := collectSyncGauges(t, reader)
		require.Len(t, points, 1)
		return points[0].Value
	}
	require.Equal(t, 600.0, read())

	// Failed handshakes/retries must not reset the continuous-disconnection clock.
	g.markDisconnected()
	require.Error(t, g.handleFlagSync(eofFlagSyncClient{}, nil))
	require.Equal(t, 600.0, read())

	// Opening a stream does not clear it. Receiving and handing off flags does.
	calls := 0
	stream := metricTestStream{receive: func() (*v1.SyncFlagsResponse, error) {
		calls++
		if calls == 1 {
			require.Equal(t, 600.0, read())
			return &v1.SyncFlagsResponse{FlagConfiguration: "{}"}, nil
		}
		require.Zero(t, read())
		now = now.Add(time.Hour)
		require.Zero(t, read(), "an idle connected stream is not stale")
		return nil, io.EOF
	}}
	updates := make(chan sync.DataSync, 1)
	require.Error(t, g.handleFlagSync(stream, updates))
	require.Equal(t, "{}", (<-updates).FlagData)
	newLoss := g.disconnectedSince.Load()
	require.NotNil(t, newLoss)
	now = newLoss.Add(4 * time.Second)
	require.Equal(t, 4.0, read())
	g.markDisconnected()
	now = newLoss.Add(11 * time.Minute)
	require.Equal(t, 660.0, read(), "retry attempts must not erase a prolonged outage")
}

func TestSyncStateMetricsKeepSourcesSeparateAndUnregister(t *testing.T) {
	reader := msdk.NewManualReader()
	provider := msdk.NewMeterProvider(msdk.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	first := &Sync{URI: "first.example:8015"}
	second := &Sync{URI: "second.example:8015"}
	start := time.Now()
	first.disconnectedSince.Store(&start)
	now := func() time.Time { return start.Add(time.Minute) }
	stopFirst := first.registerSyncState(provider.Meter("test"), now)
	stopSecond := second.registerSyncState(provider.Meter("test"), now)
	points := collectSyncGauges(t, reader)
	require.Len(t, points, 2)
	for _, point := range points {
		replica, ok := point.Attributes.Value(attribute.Key("replica"))
		require.True(t, ok)
		require.NotEmpty(t, replica.AsString())
		source, ok := point.Attributes.Value(attribute.Key("sync_source"))
		require.True(t, ok)
		if source.AsString() == first.URI {
			require.Equal(t, 60.0, point.Value)
		} else {
			require.Equal(t, second.URI, source.AsString())
			require.Zero(t, point.Value)
		}
	}
	stopFirst()
	require.Len(t, collectSyncGauges(t, reader), 1)
	stopSecond()
	require.Empty(t, collectSyncGauges(t, reader))
}

func collectFloatGauge(t *testing.T, reader *msdk.ManualReader, name string) []metricdata.DataPoint[float64] {
	t.Helper()
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	var points []metricdata.DataPoint[float64]
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name == name {
				points = append(points, instrument.Data.(metricdata.Gauge[float64]).DataPoints...)
			}
		}
	}
	return points
}

// TestSyncPayloadAgeGrowsOnASilentConnectedStream pins ENG-19648: the disconnection gauge reads zero on an open stream,
// so a stream that stops delivering payloads (ENG-19646) is visible only through payload age.
func TestSyncPayloadAgeGrowsOnASilentConnectedStream(t *testing.T) {
	reader := msdk.NewManualReader()
	provider := msdk.NewMeterProvider(msdk.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	g := &Sync{URI: "sync.example:8015", Logger: logger.NewLogger(nil, false)}
	start := time.Now()
	now := start
	unregister := g.registerSyncState(provider.Meter("test"), func() time.Time { return now })
	t.Cleanup(unregister)
	age := func() float64 {
		points := collectFloatGauge(t, reader, syncPayloadAgeSeconds)
		require.Len(t, points, 1)
		replica, ok := points[0].Attributes.Value(attribute.Key("replica"))
		require.True(t, ok)
		require.NotEmpty(t, replica.AsString())
		return points[0].Value
	}

	now = start.Add(90 * time.Second)
	require.InDelta(t, 90, age(), 0.001, "before the first payload, age counts from the start of the sync")

	calls := 0
	stream := metricTestStream{receive: func() (*v1.SyncFlagsResponse, error) {
		calls++
		if calls == 1 {
			return &v1.SyncFlagsResponse{FlagConfiguration: "{}"}, nil
		}
		// The payload arrived on the real clock just now; the fake clock still reads about start.
		now = time.Now()
		require.InDelta(t, 0, age(), 1, "a payload resets the age")
		now = now.Add(2 * time.Hour)
		require.InDelta(t, 7200, age(), 1, "an open stream that stays silent ages")
		require.Zero(t, collectSyncGauges(t, reader)[0].Value, "while the disconnection gauge stays at zero")
		return nil, io.EOF
	}}
	updates := make(chan sync.DataSync, 1)
	require.Error(t, g.handleFlagSync(stream, updates))
	require.Equal(t, 2, calls)
}

// TestSyncWatchdogReconnectIsCounted checks the idle watchdog counts each stream it cancels, with its reason.
func TestSyncWatchdogReconnectIsCounted(t *testing.T) {
	bufListener := bufconn.Listen(1)
	server := grpc.NewServer()
	syncv1grpc.RegisterFlagSyncServiceServer(server, &goesSilentServer{})
	go func() { _ = server.Serve(bufListener) }()
	t.Cleanup(server.Stop)
	clientConn, err := grpc.NewClient("passthrough:///local",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return bufListener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	reader := msdk.NewManualReader()
	provider := msdk.NewMeterProvider(msdk.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	g := &Sync{
		URI:                 "sync.example:8015",
		Logger:              logger.NewLogger(nil, false),
		client:              syncv1grpc.NewFlagSyncServiceClient(clientConn),
		FirstPayloadTimeout: 100 * time.Millisecond,
		IdleTimeout:         200 * time.Millisecond,
	}
	t.Cleanup(g.registerSyncState(provider.Meter("test"), time.Now))

	stream, stop, err := g.openStream(context.Background())
	require.NoError(t, err)
	t.Cleanup(stop)
	updates := make(chan sync.DataSync, 1)
	require.Error(t, g.handleFlagSync(stream, updates), "the watchdog must end the silent stream")

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	counts := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != syncWatchdogReconnects {
				continue
			}
			for _, point := range instrument.Data.(metricdata.Sum[int64]).DataPoints {
				reason, _ := point.Attributes.Value(attribute.Key("reason"))
				counts[reason.AsString()] += point.Value
			}
		}
	}
	require.Equal(t, map[string]int64{reconnectReasonIdle: 1}, counts)
}

// refusingMeter fails to create the instruments added for ENG-19648.
type refusingMeter struct{ metric.Meter }

func (m refusingMeter) Float64ObservableGauge(name string, options ...metric.Float64ObservableGaugeOption) (metric.Float64ObservableGauge, error) {
	if name == syncPayloadAgeSeconds {
		return nil, errors.New("refused")
	}
	return m.Meter.Float64ObservableGauge(name, options...)
}

func (m refusingMeter) Int64Counter(name string, options ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if name == syncWatchdogReconnects {
		return nil, errors.New("refused")
	}
	return m.Meter.Int64Counter(name, options...)
}

// TestSyncDisconnectionGaugeSurvivesNewInstrumentFailures keeps the existing gauge when the added ones cannot register.
func TestSyncDisconnectionGaugeSurvivesNewInstrumentFailures(t *testing.T) {
	reader := msdk.NewManualReader()
	provider := msdk.NewMeterProvider(msdk.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	g := &Sync{URI: "sync.example:8015", Logger: logger.NewLogger(nil, false)}
	start := time.Now()
	g.disconnectedSince.Store(&start)
	unregister := g.registerSyncState(refusingMeter{provider.Meter("test")}, func() time.Time { return start.Add(time.Minute) })
	t.Cleanup(unregister)

	points := collectSyncGauges(t, reader)
	require.Len(t, points, 1)
	require.Equal(t, 60.0, points[0].Value)
	require.Empty(t, collectFloatGauge(t, reader, syncPayloadAgeSeconds))
	g.countWatchdogReconnect(reconnectReasonIdle) // no counter registered: must not panic
}
