package grpc

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"buf.build/gen/go/open-feature/flagd/grpc/go/flagd/sync/v1/syncv1grpc"
	v1 "buf.build/gen/go/open-feature/flagd/protocolbuffers/go/flagd/sync/v1"
	"github.com/open-feature/flagd/core/pkg/logger"
	"github.com/open-feature/flagd/core/pkg/sync"
	grpccredential "github.com/open-feature/flagd/core/pkg/sync/grpc/credentials"
	_ "github.com/open-feature/flagd/core/pkg/sync/grpc/nameresolvers" // initialize custom resolvers e.g. envoy.Init()
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

const (
	// Prefix for GRPC URL inputs. GRPC does not define a standard prefix. This prefix helps to differentiate remote
	// URLs for REST APIs (i.e - HTTP) from GRPC endpoints.
	Prefix          = "grpc://"
	PrefixSecure    = "grpcs://"
	SupportedScheme = "(envoy|dns|uds|xds)"

	// Connection retry constants
	// Back off period is calculated with backOffBase ^ #retry-iteration. However, when #retry-iteration count reach
	// backOffLimit, retry delay fallback to constantBackOffDelay
	backOffLimit         = 3
	backOffBase          = 4
	constantBackOffDelay = 60

	// defaultFirstPayloadTimeout bounds how long an opened stream may stay silent before its first payload. A stream
	// can open without error and then never deliver anything (a wedged connection through the mesh or load balancer);
	// without this bound stream.Recv() blocks forever and the retry loop never runs.
	defaultFirstPayloadTimeout = 10 * time.Second

	// defaultIdleTimeout bounds how long an established stream may stay silent between payloads. The Cosmos sync
	// source resends the unchanged document as a keepalive at least every 240s, and its relay redials a silent upstream
	// after 280s, so a stream silent for longer has lost its upstream without being closed (a half-dead connection
	// through the mesh or load balancer, ENG-19646). Without this bound stream.Recv() blocks forever and the pod
	// serves the last document it got while reporting itself connected.
	defaultIdleTimeout = 330 * time.Second

	// defaultKeepaliveTime and defaultKeepaliveTimeout set the HTTP/2 pings the client sends on its connection: one
	// after defaultKeepaliveTime without frames, and the connection is closed when no ack arrives within
	// defaultKeepaliveTimeout. A blackholed path (ENG-19646: a connection cut upstream but never closed toward the
	// pod) then fails in about 80s instead of waiting for the idle watchdog or the kernel's 2h TCP keepalive. Pings
	// prove only that the first HTTP/2 hop (the mgmt gateway's Envoy) answers, not that the source still sends
	// documents, so the idle watchdog stays. A gRPC-Go server as the first hop would need its keepalive
	// EnforcementPolicy.MinTime at or below defaultKeepaliveTime, or it answers with GOAWAY too_many_pings.
	defaultKeepaliveTime    = 60 * time.Second
	defaultKeepaliveTimeout = 20 * time.Second
)

// monoEpoch anchors monotonic payload timestamps: time.Since on it never moves with the wall clock.
var monoEpoch = time.Now()

// type aliases for interfaces required by this component - needed for mock generation with gomock

type FlagSyncServiceClient interface {
	syncv1grpc.FlagSyncServiceClient
}
type FlagSyncServiceClientResponse interface {
	syncv1grpc.FlagSyncService_SyncFlagsClient
}

type Sync struct {
	GrpcDialOptionsOverride []grpc.DialOption
	CertPath                string
	CredentialBuilder       grpccredential.Builder
	Logger                  *logger.Logger
	ProviderID              string
	Secure                  bool
	Selector                string
	URI                     string
	MaxMsgSize              int
	IncrementalUpdates      bool
	Headers                 map[string]string
	// FirstPayloadTimeout overrides defaultFirstPayloadTimeout when positive.
	FirstPayloadTimeout time.Duration
	// IdleTimeout overrides defaultIdleTimeout when positive.
	IdleTimeout time.Duration
	// KeepaliveTime overrides defaultKeepaliveTime when positive. gRPC raises anything under 10s to 10s.
	KeepaliveTime time.Duration
	// KeepaliveTimeout overrides defaultKeepaliveTimeout when positive.
	KeepaliveTimeout time.Duration

	client            FlagSyncServiceClient
	ready             atomic.Bool
	disconnectedSince atomic.Pointer[time.Time]
	// payloads counts payloads received from any stream; the first-payload watchdog compares against it.
	payloads atomic.Uint64
	// lastPayload is when the latest payload arrived, as a monotonic offset from monoEpoch; the idle watchdog
	// measures from it, so a wall-clock step cannot hide or fake a silent stream.
	lastPayload atomic.Int64
}

func (g *Sync) Init(_ context.Context) error {
	var rpcCon *grpc.ClientConn // Reusable client connection
	var err error

	// Keepalive comes first so that an override supplying its own keepalive parameters wins.
	dialOptions := []grpc.DialOption{grpc.WithKeepaliveParams(g.keepaliveParams())}
	if len(g.GrpcDialOptionsOverride) > 0 {
		g.Logger.Debug("GRPC DialOptions override provided")
		dialOptions = append(dialOptions, g.GrpcDialOptionsOverride...)
	} else {
		var tCredentials credentials.TransportCredentials
		tCredentials, err = g.CredentialBuilder.Build(g.Secure, g.CertPath)
		if err != nil {
			err = fmt.Errorf("error building transport credentials: %w", err)
			g.Logger.Error(err.Error())
			return err
		}
		dialOptions = append(dialOptions, grpc.WithTransportCredentials(tCredentials))

		// Set MaxMsgSize if passed
		if g.MaxMsgSize > 0 {
			g.Logger.Info(fmt.Sprintf("setting max receive message size %d bytes default 4MB", g.MaxMsgSize))
			dialOptions = append(dialOptions, grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(g.MaxMsgSize)))
		}
	}
	rpcCon, err = grpc.NewClient(g.URI, dialOptions...)

	if err != nil {
		err := fmt.Errorf("error initiating grpc client connection: %w", err)
		g.Logger.Error(err.Error())
		return err
	}

	// Setup service client
	g.client = syncv1grpc.NewFlagSyncServiceClient(rpcCon)

	return nil
}

func (g *Sync) contextWithHeaders(ctx context.Context) context.Context {
	if len(g.Headers) == 0 {
		return ctx
	}
	pairs := make([]string, 0, len(g.Headers)*2)
	for k, v := range g.Headers {
		pairs = append(pairs, k, v)
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...)
}

func (g *Sync) ReSync(ctx context.Context, dataSync chan<- sync.DataSync) error {
	res, err := g.client.FetchAllFlags(g.contextWithHeaders(ctx), &v1.FetchAllFlagsRequest{ProviderId: g.ProviderID, Selector: g.Selector})
	if err != nil {
		err = fmt.Errorf("error fetching all flags: %w", err)
		g.Logger.Error(err.Error())
		return err
	}
	dataSync <- sync.DataSync{
		FlagData:           res.GetFlagConfiguration(),
		Source:             g.URI,
		IncrementalUpdates: g.IncrementalUpdates,
	}
	return nil
}

func (g *Sync) IsReady() bool {
	return g.ready.Load()
}

func (g *Sync) Sync(ctx context.Context, dataSync chan<- sync.DataSync) error {
	g.markDisconnected()
	unregister := g.observeSyncState()
	defer unregister()
	g.Logger.Info(fmt.Sprintf("starting sync from %s", g.URI))

	// Initialize SyncFlags client. This fails if server connection establishment fails (ex:- grpc server offline,
	// or a mesh that is not ready yet on a freshly started node). A failed first attempt is retried with the same
	// back off as a dropped stream instead of ending the process: exiting only restarts the container into the
	// same condition.
	g.Logger.Debug(fmt.Sprintf("initial stream connection to %s", g.URI))
	syncClient, stop, err := g.openStream(ctx)
	if err != nil {
		g.Logger.Warn(fmt.Sprintf("unable to sync flags from %s, retrying: %s", g.URI, err.Error()))
		var ok bool
		syncClient, stop, ok = g.connectWithRetry(ctx)
		if !ok {
			return nil
		}
	}

	for {
		g.Logger.Debug(fmt.Sprintf("watching %s for changes", g.URI))
		err = g.handleFlagSync(syncClient, dataSync)
		stop()
		if err == nil {
			// This should not happen as handleFlagSync expects to return with an error
			return nil
		}
		g.Logger.Warn(fmt.Sprintf("error with stream listener: %s", err.Error()))
		g.notifyStale(ctx, dataSync)

		var ok bool
		syncClient, stop, ok = g.connectWithRetry(ctx)
		if !ok {
			// We shall exit
			return nil
		}
	}
}

// keepaliveParams pings the connection while it is idle, with or without an open stream, so a blackholed path is
// closed within about KeepaliveTime+KeepaliveTimeout and the retry loop redials.
func (g *Sync) keepaliveParams() keepalive.ClientParameters {
	params := keepalive.ClientParameters{
		Time:                defaultKeepaliveTime,
		Timeout:             defaultKeepaliveTimeout,
		PermitWithoutStream: true,
	}
	if g.KeepaliveTime > 0 {
		params.Time = g.KeepaliveTime
	}
	if g.KeepaliveTimeout > 0 {
		params.Timeout = g.KeepaliveTimeout
	}
	return params
}

func (g *Sync) firstPayloadTimeout() time.Duration {
	if g.FirstPayloadTimeout > 0 {
		return g.FirstPayloadTimeout
	}
	return defaultFirstPayloadTimeout
}

func (g *Sync) idleTimeout() time.Duration {
	if g.IdleTimeout > 0 {
		return g.IdleTimeout
	}
	return defaultIdleTimeout
}

// openStream opens a SyncFlags stream under its own context and arms a watchdog that cancels the stream when it goes
// silent: no first payload within firstPayloadTimeout, then no further payload within idleTimeout of the previous one.
// Cancelling makes the blocked Recv return an error, so the caller falls through to connectWithRetry. The returned
// stop func releases the stream and must be called once it ends.
func (g *Sync) openStream(ctx context.Context) (syncv1grpc.FlagSyncService_SyncFlagsClient, func(), error) {
	streamCtx, cancel := context.WithCancel(g.contextWithHeaders(ctx))
	syncClient, err := g.client.SyncFlags(streamCtx, &v1.SyncFlagsRequest{ProviderId: g.ProviderID, Selector: g.Selector})
	if err != nil {
		cancel()
		return nil, nil, err
	}

	before := g.payloads.Load()
	first := g.firstPayloadTimeout()
	idle := g.idleTimeout()
	var stopped atomic.Bool
	var watchdog *time.Timer
	watchdog = time.AfterFunc(math.MaxInt64, func() {
		if stopped.Load() {
			return
		}
		if g.payloads.Load() == before {
			g.Logger.Warn(fmt.Sprintf("no payload from %s within %s of opening the stream, reconnecting", g.URI, first))
			cancel()
			return
		}
		silent := time.Since(monoEpoch) - time.Duration(g.lastPayload.Load())
		if silent >= idle {
			g.Logger.Warn(fmt.Sprintf("no payload from %s for %s on an open stream, reconnecting", g.URI, silent.Round(time.Second)))
			cancel()
			return
		}
		watchdog.Reset(idle - silent)
	})
	watchdog.Reset(first)
	return syncClient, func() {
		stopped.Store(true)
		watchdog.Stop()
		cancel()
	}, nil
}

// notifyStale tells the runtime that this source is disconnected, so evaluations
// served from its flags can be reported as stale. Flags stay in the store; only
// the reported reason changes. The send is best-effort: a blocked or cancelled
// runtime must never stall the reconnection loop.
func (g *Sync) notifyStale(ctx context.Context, dataSync chan<- sync.DataSync) {
	select {
	case dataSync <- sync.DataSync{Source: g.URI, Stale: true}:
	case <-ctx.Done():
	}
}

// connectWithRetry is a helper that performs exponential back off after retrying connection attempts periodically until
// a successful connection is established. Caller must not expect an error. Hence, errors are handled, logged
// internally. However, if the provided context is done, method exit with a non-ok state which must be verified by the
// caller
func (g *Sync) connectWithRetry(
	ctx context.Context,
) (syncv1grpc.FlagSyncService_SyncFlagsClient, func(), bool) {
	var iteration int

	for {
		var sleep time.Duration
		if iteration >= backOffLimit {
			sleep = constantBackOffDelay * time.Second
		} else {
			iteration++
			sleep = time.Duration(math.Pow(backOffBase, float64(iteration))) * time.Second
		}

		// Block the next connection attempt and check the context
		select {
		case <-time.After(sleep):
			break
		case <-ctx.Done():
			// context done means we shall exit
			return nil, nil, false
		}

		g.Logger.Warn(fmt.Sprintf("connection re-establishment attempt in-progress for grpc target: %s", g.URI))

		syncClient, stop, err := g.openStream(ctx)
		if err != nil {
			g.Logger.Debug(fmt.Sprintf("error opening service client: %s", err.Error()))
			continue
		}

		g.Logger.Info(fmt.Sprintf("connection re-established with grpc target: %s", g.URI))
		return syncClient, stop, true
	}
}

// handleFlagSync wraps the stream listening and push updates through dataSync channel
// Readiness latches on the first payload, not on the stream opening: an opened stream that never delivers flags must
// not make the pod Ready. Once set it stays set, so a pod that loses its upstream keeps serving its cached flags.
func (g *Sync) handleFlagSync(stream syncv1grpc.FlagSyncService_SyncFlagsClient, dataSync chan<- sync.DataSync) error {
	defer g.markDisconnected()

	for {
		data, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("error receiving payload from stream: %w", err)
		}
		g.lastPayload.Store(int64(time.Since(monoEpoch)))
		g.payloads.Add(1)
		g.ready.Store(true)

		dataSync <- sync.DataSync{
			FlagData:           data.FlagConfiguration,
			SyncContext:        data.SyncContext,
			Source:             g.URI,
			Selector:           g.Selector,
			IncrementalUpdates: g.IncrementalUpdates,
		}
		// Opening a stream alone does not prove that the source has caught up.
		// Clear the disconnection only after a payload reaches the runtime.
		g.disconnectedSince.Store(nil)

		g.Logger.Debug("received full configuration payload")
	}
}
