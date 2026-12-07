//nolint:wrapcheck
package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	stdsync "sync"
	"sync/atomic"
	"testing"
	"time"

	"buf.build/gen/go/open-feature/flagd/grpc/go/flagd/sync/v1/syncv1grpc"
	v1 "buf.build/gen/go/open-feature/flagd/protocolbuffers/go/flagd/sync/v1"
	"github.com/open-feature/flagd/core/pkg/logger"
	"github.com/open-feature/flagd/core/pkg/sync"
	credendialsmock "github.com/open-feature/flagd/core/pkg/sync/grpc/credentials/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

type eofFlagSyncClient struct {
	syncv1grpc.FlagSyncService_SyncFlagsClient
}

func (eofFlagSyncClient) Recv() (*v1.SyncFlagsResponse, error) {
	return nil, io.EOF
}

func Test_InitWithMockCredentialBuilder(t *testing.T) {
	tests := []struct {
		name                       string
		mockCredentials            credentials.TransportCredentials
		mockCredentialBuilderError error
		shouldError                bool
	}{
		{
			name:                       "Initializer - happy path",
			mockCredentialBuilderError: nil,
			mockCredentials:            insecure.NewCredentials(),
			shouldError:                false,
		},
		{
			name:                       "Initializer fails on nil credentials",
			mockCredentialBuilderError: nil,
			mockCredentials:            nil,
			shouldError:                true,
		},
		{
			name:                       "Initializer handles credential builder error",
			mockCredentialBuilderError: errors.New("could not create transport credentials"),
			mockCredentials:            nil,
			shouldError:                true,
		},
	}

	for _, test := range tests {
		mockCtrl := gomock.NewController(t)
		mockCredentialBulder := credendialsmock.NewMockBuilder(mockCtrl)

		mockCredentialBulder.EXPECT().
			Build(gomock.Any(), gomock.Any()).
			Return(test.mockCredentials, test.mockCredentialBuilderError)

		grpcSync := Sync{
			URI:               "grpc-target",
			Logger:            logger.NewLogger(nil, false),
			CredentialBuilder: mockCredentialBulder,
		}

		err := grpcSync.Init(context.Background())

		if test.shouldError {
			require.NotNilf(t, err, "%s: expected an error", test.name)
		} else {
			require.Nilf(t, err, "%s: expected no error, but got non nil error", test.name)
			require.NotNilf(t, grpcSync.client, "%s: expected client to be initialized", test.name)
		}
	}
}

func Test_InitWithSizeOverride(t *testing.T) {
	observedZapCore, observedLogs := observer.New(zap.InfoLevel)
	observedLogger := zap.New(observedZapCore)

	mockCtrl := gomock.NewController(t)
	mockCredentialBulder := credendialsmock.NewMockBuilder(mockCtrl)

	mockCredentialBulder.EXPECT().
		Build(gomock.Any(), gomock.Any()).
		Return(insecure.NewCredentials(), nil)

	grpcSync := Sync{
		URI:               "grpc-target",
		Logger:            logger.NewLogger(observedLogger, false),
		CredentialBuilder: mockCredentialBulder,
		MaxMsgSize:        10,
	}

	err := grpcSync.Init(context.Background())

	require.Nilf(t, err, "%s: expected no error, but got non nil error", t.Name())
	require.Equal(t, "setting max receive message size 10 bytes default 4MB", observedLogs.All()[0].Message)
}

// Test_InitMaxMsgSizeAffectsClient verifies MaxMsgSize is wired into the client
// (not just logged): an oversized response is rejected with ResourceExhausted, but
// accepted when unset. Uses the non-override Init path so the option is the only variable.
func Test_InitMaxMsgSizeAffectsClient(t *testing.T) {
	// larger than the small limit, well under the 4MB default
	largePayload := strings.Repeat("a", 1024)

	tests := []struct {
		name       string
		maxMsgSize int
		wantErr    bool
	}{
		{
			name:       "small MaxMsgSize rejects oversized response",
			maxMsgSize: 100,
			wantErr:    true,
		},
		{
			name:       "unset MaxMsgSize accepts the same response",
			maxMsgSize: 0,
			wantErr:    false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)

			server := grpc.NewServer()
			syncv1grpc.RegisterFlagSyncServiceServer(server, &bufferedServer{
				fetchAllFlagsResponse: &v1.FetchAllFlagsResponse{FlagConfiguration: largePayload},
			})
			go func() {
				_ = server.Serve(lis)
			}()
			t.Cleanup(server.Stop)

			mockCtrl := gomock.NewController(t)
			mockCredentialBuilder := credendialsmock.NewMockBuilder(mockCtrl)
			mockCredentialBuilder.EXPECT().
				Build(gomock.Any(), gomock.Any()).
				Return(insecure.NewCredentials(), nil)

			grpcSync := Sync{
				URI:               lis.Addr().String(),
				Logger:            logger.NewLogger(nil, false),
				CredentialBuilder: mockCredentialBuilder,
				MaxMsgSize:        test.maxMsgSize,
			}

			err = grpcSync.Init(context.Background())
			require.NoError(t, err)

			syncChan := make(chan sync.DataSync, 1)
			err = grpcSync.ReSync(context.Background(), syncChan)

			if test.wantErr {
				require.Error(t, err)
				require.Equal(t, codes.ResourceExhausted, status.Code(err),
					"oversized response should be rejected because MaxMsgSize was applied to the client")
				return
			}

			require.NoError(t, err)
			out := <-syncChan
			require.Equal(t, largePayload, out.FlagData)
		})
	}
}

// Test_InitDialOptionsOverrideBypassesCredentialBuilder verifies GrpcDialOptionsOverride
// takes the override branch and never calls CredentialBuilder (mock has no expected calls),
// and that the resulting client works end to end.
func Test_InitDialOptionsOverrideBypassesCredentialBuilder(t *testing.T) {
	// passthrough scheme hands the target verbatim to the dialer; no DNS resolution
	const target = "passthrough:///localBufCon"

	bufCon := bufconn.Listen(5)
	bufServer := bufferedServer{
		listener:              bufCon,
		fetchAllFlagsResponse: &v1.FetchAllFlagsResponse{FlagConfiguration: "override-path"},
	}
	go serve(&bufServer)

	mockCtrl := gomock.NewController(t)
	// No EXPECT(): the override path must not call Build at all.
	mockCredentialBuilder := credendialsmock.NewMockBuilder(mockCtrl)

	grpcSync := Sync{
		URI:               target,
		Logger:            logger.NewLogger(nil, false),
		CredentialBuilder: mockCredentialBuilder,
		GrpcDialOptionsOverride: []grpc.DialOption{
			grpc.WithContextDialer(func(_ context.Context, _ string) (net.Conn, error) {
				return bufCon.Dial()
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}

	err := grpcSync.Init(context.Background())
	require.NoError(t, err)
	require.NotNil(t, grpcSync.client, "expected client to be initialized via override dial options")

	syncChan := make(chan sync.DataSync, 1)
	err = grpcSync.ReSync(context.Background(), syncChan)
	require.NoError(t, err)
	out := <-syncChan
	require.Equal(t, "override-path", out.FlagData)
}

// Test_ReSyncSendsConfiguredProviderIDAndSelector verifies ProviderID and Selector
// are propagated into the outgoing FetchAllFlagsRequest, captured server-side.
func Test_ReSyncSendsConfiguredProviderIDAndSelector(t *testing.T) {
	const target = "localBufCon"

	bufCon := bufconn.Listen(5)
	receivedRequest := make(chan *v1.FetchAllFlagsRequest, 1)

	server := grpc.NewServer()
	syncv1grpc.RegisterFlagSyncServiceServer(server, &requestCapturingServer{
		receivedFetchAll: receivedRequest,
		response:         &v1.FetchAllFlagsResponse{FlagConfiguration: "{}"},
	})
	go func() {
		if err := server.Serve(bufCon); err != nil {
			log.Fatalf("Server exited with error: %v", err)
		}
	}()
	t.Cleanup(server.Stop)

	dial, err := grpc.Dial(target,
		grpc.WithContextDialer(func(_ context.Context, _ string) (net.Conn, error) {
			return bufCon.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	grpcSync := Sync{
		URI:        target,
		ProviderID: "flagd-weatherapp-sidecar",
		Selector:   "source=database,app=weatherapp",
		Logger:     logger.NewLogger(nil, false),
		client:     syncv1grpc.NewFlagSyncServiceClient(dial),
	}

	syncChan := make(chan sync.DataSync, 1)
	err = grpcSync.ReSync(context.Background(), syncChan)
	require.NoError(t, err)

	select {
	case req := <-receivedRequest:
		require.Equal(t, "flagd-weatherapp-sidecar", req.GetProviderId())
		require.Equal(t, "source=database,app=weatherapp", req.GetSelector())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for request")
	}
}

func Test_ReSyncTests(t *testing.T) {
	const target = "localBufCon"

	tests := []struct {
		name          string
		res           *v1.FetchAllFlagsResponse
		err           error
		shouldError   bool
		notifications []sync.DataSync
	}{
		{
			name: "happy-path",
			res: &v1.FetchAllFlagsResponse{
				FlagConfiguration: "success",
			},
			notifications: []sync.DataSync{
				{
					FlagData: "success",
				},
			},
			shouldError: false,
		},
		{
			name:          "happy-path",
			res:           &v1.FetchAllFlagsResponse{},
			err:           errors.New("internal disaster"),
			notifications: []sync.DataSync{},
			shouldError:   true,
		},
	}

	for _, test := range tests {
		bufCon := bufconn.Listen(5)

		bufServer := bufferedServer{
			listener:              bufCon,
			fetchAllFlagsResponse: test.res,
			fetchAllFlagsError:    test.err,
		}

		// start server
		go serve(&bufServer)

		// initialize client
		dial, err := grpc.Dial(target,
			grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
				return bufCon.Dial()
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Errorf("Error setting up client connection: %s", err.Error())
		}

		c := syncv1grpc.NewFlagSyncServiceClient(dial)

		grpcSync := Sync{
			URI:        target,
			ProviderID: "",
			Logger:     logger.NewLogger(nil, false),
			client:     c,
		}

		syncChan := make(chan sync.DataSync, 1)

		err = grpcSync.ReSync(context.Background(), syncChan)
		if test.shouldError && err == nil {
			t.Errorf("test %s should have returned error but did not", test.name)
		}
		if !test.shouldError && err != nil {
			t.Errorf("test %s should not have returned error, but did: %s", test.name, err.Error())
		}

		for _, expected := range test.notifications {
			out := <-syncChan

			if expected.FlagData != out.FlagData {
				t.Errorf("Returned sync data = %v, wanted %v", out.FlagData, expected.FlagData)
			}
		}

		// No further flag payloads may arrive. A stream ending also emits a stale
		// notification, which carries no flag data and is expected here.
		for len(syncChan) > 0 {
			leftover := <-syncChan
			if !leftover.Stale {
				t.Errorf("Data sync channel must hold no flag payloads after all test syncs, but received: %q",
					leftover.FlagData)
			}
		}
	}
}

func Test_IncrementalUpdatesPropagatesToDataSync(t *testing.T) {
	const target = "localBufCon"

	bufCon := bufconn.Listen(5)
	bufServer := bufferedServer{
		listener:              bufCon,
		fetchAllFlagsResponse: &v1.FetchAllFlagsResponse{FlagConfiguration: "flags"},
	}
	go serve(&bufServer)

	dial, err := grpc.Dial(target,
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return bufCon.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	grpcSync := Sync{
		URI:                target,
		Logger:             logger.NewLogger(nil, false),
		IncrementalUpdates: true,
		client:             syncv1grpc.NewFlagSyncServiceClient(dial),
	}

	syncChan := make(chan sync.DataSync, 1)
	err = grpcSync.ReSync(context.Background(), syncChan)
	require.NoError(t, err)

	out := <-syncChan
	require.True(t, out.IncrementalUpdates, "IncrementalUpdates should be propagated from Sync to DataSync via ReSync")
}

func Test_StreamListener(t *testing.T) {
	const target = "localBufCon"

	metadata, err := structpb.NewStruct(map[string]any{"sources": "A,B,C"})
	if err != nil {
		t.Fatalf("Failed to create sync context: %v", err)
	}

	tests := []struct {
		name   string
		input  []serverPayload
		output []sync.DataSync
	}{
		{
			name: "Single send",
			input: []serverPayload{
				{
					flags: "{\"flags\": {}}",
				},
			},
			output: []sync.DataSync{
				{
					FlagData:    "{\"flags\": {}}",
					SyncContext: metadata,
				},
			},
		},
		{
			name: "Multiple send",
			input: []serverPayload{
				{
					flags: "{}",
				},
				{
					flags: "{\"flags\": {}}",
				},
			},
			output: []sync.DataSync{
				{
					FlagData:    "{}",
					SyncContext: metadata,
				},
				{
					FlagData:    "{\"flags\": {}}",
					SyncContext: metadata,
				},
			},
		},
	}

	for _, test := range tests {
		bufCon := bufconn.Listen(5)

		bufServer := bufferedServer{
			listener:      bufCon,
			mockResponses: test.input,
		}

		// start server
		go serve(&bufServer)

		// initialize client
		dial, err := grpc.Dial(target,
			grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
				return bufCon.Dial()
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Errorf("Error setting up client connection: %s", err.Error())
		}

		serviceClient := syncv1grpc.NewFlagSyncServiceClient(dial)

		grpcSync := Sync{
			URI:        target,
			ProviderID: "",
			Logger:     logger.NewLogger(nil, false),

			client: serviceClient,
		}

		syncChan := make(chan sync.DataSync, 1)

		// listen to stream
		go func() {
			err := grpcSync.Sync(context.TODO(), syncChan)
			if err != nil {
				// must ignore EOF as this is returned for stream end
				if err != io.EOF {
					t.Errorf("Error from stream listener:  %s", err.Error())
				}
			}
		}()

		for _, expected := range test.output {
			out := <-syncChan

			if expected.FlagData != out.FlagData {
				t.Errorf("Returned sync data = %v, wanted %v", out.FlagData, expected.FlagData)
			}

			if !proto.Equal(expected.SyncContext, out.SyncContext) {
				t.Errorf("Returned sync context = %v, wanted = %v", out.SyncContext, expected.SyncContext)
			}
		}

		// No further flag payloads may arrive. A stream ending also emits a stale
		// notification, which carries no flag data and is expected here.
		for len(syncChan) > 0 {
			leftover := <-syncChan
			if !leftover.Stale {
				t.Errorf("Data sync channel must hold no flag payloads after all test syncs, but received: %q",
					leftover.FlagData)
			}
		}
	}
}

// Test_MultipleSyncsBecomeReady ensures readiness is tracked per Sync instance.
// flagd builds a distinct *grpc.Sync per configured grpc source, and the runtime
// only reports ready once every Sync.IsReady() is true. A shared, package-level
// guard around g.ready would let only the first instance report ready, leaving any
// flagd with 2+ grpc sources permanently NotReady. Both instances must become ready.
func Test_MultipleSyncsBecomeReady(t *testing.T) {
	const target = "localBufCon"

	newReadySync := func() *Sync {
		bufCon := bufconn.Listen(5)
		bufServer := bufferedServer{
			listener:      bufCon,
			mockResponses: []serverPayload{{flags: "{\"flags\": {}}"}},
		}
		go serve(&bufServer)

		dial, err := grpc.Dial(target,
			grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
				return bufCon.Dial()
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)

		return &Sync{
			URI:    target,
			Logger: logger.NewLogger(nil, false),
			client: syncv1grpc.NewFlagSyncServiceClient(dial),
		}
	}

	syncs := []*Sync{newReadySync(), newReadySync()}

	for i, s := range syncs {
		require.Falsef(t, s.IsReady(), "sync %d should not be ready before sync starts", i)
	}

	for i, s := range syncs {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		syncChan := make(chan sync.DataSync, 1)
		go func() {
			if err := s.Sync(ctx, syncChan); err != nil && err != io.EOF {
				t.Errorf("sync %d returned error: %s", i, err.Error())
			}
		}()

		// Receiving a payload establishes that handleFlagSync ran (and set ready)
		// for this instance before we read IsReady, keeping the check race-free.
		select {
		case <-syncChan:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for sync %d to emit", i)
		}

		require.Truef(t, s.IsReady(), "sync %d should be ready after its stream connects", i)
	}
}

func TestIsReadyRaceFreeDuringGRPCStreamStart(t *testing.T) {
	const attempts = 1_000

	grpcSync := Sync{}
	start := make(chan struct{})
	var wg stdsync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < attempts; i++ {
			_ = grpcSync.handleFlagSync(eofFlagSyncClient{}, nil)
		}
	}()

	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < attempts; i++ {
			_ = grpcSync.IsReady()
		}
	}()

	close(start)
	wg.Wait()
}

// Test_ConnectWithRetry is an attempt to validate grpc.connectWithRetry behavior
func Test_ConnectWithRetry(t *testing.T) {
	target := "grpc://local"
	bufListener := bufconn.Listen(1)
	// buffer based server. response ignored purposefully
	bServer := bufferedServer{listener: bufListener}

	// generate a client connection backed with bufconn
	clientConn, err := grpc.Dial(target,
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return bufListener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Errorf("error initiating the connection: %s", err.Error())
	}

	// minimal sync provider
	grpcSync := Sync{
		Logger: logger.NewLogger(nil, false),
		client: syncv1grpc.NewFlagSyncServiceClient(clientConn),
	}

	// test must complete within an acceptable timeframe
	tCtx, cancelFunc := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelFunc()

	// channel for connection
	clientChan := make(chan syncv1grpc.FlagSyncService_SyncFlagsClient)

	// start connection retry attempts
	go func() {
		client, stop, ok := grpcSync.connectWithRetry(tCtx)
		if ok {
			t.Cleanup(stop)
		}
		if !ok {
			clientChan <- nil
		}

		clientChan <- client
	}()

	// Wait for retries in the background
	select {
	case <-time.After(2 * time.Second):
		break
	case <-tCtx.Done():
		// We should not reach this with correct test setup, but in case we do
		cancelFunc()
		t.Errorf("timeout occurred while waiting for conditions to fulfil")
	}

	// start the server - fulfill connection after the wait
	go serve(&bServer)

	// Wait for client connection
	var con syncv1grpc.FlagSyncService_SyncFlagsClient

	select {
	case con = <-clientChan:
		break
	case <-tCtx.Done():
		cancelFunc()
		t.Errorf("timeout occurred while waiting for conditions to fulfil")
	}

	if con == nil {
		t.Errorf("received a nil value when expecting a non-nil return")
	}
}

// Test_SyncRetry validates sync and retry attempts
func Test_SyncRetry(t *testing.T) {
	// Setup
	target := "grpc://local"
	bufListener := bufconn.Listen(1)
	emptyFlagData := "{}"

	// buffer based server. response ignored purposefully
	bServer := bufferedServer{listener: bufListener, mockResponses: []serverPayload{
		{
			flags: "{}",
		},
	}}

	// generate a client connection backed by bufListener
	clientConn, err := grpc.Dial(target,
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return bufListener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Errorf("error initiating the connection: %s", err.Error())
	}

	// minimal sync provider
	grpcSync := Sync{
		Logger: logger.NewLogger(nil, false),
		client: syncv1grpc.NewFlagSyncServiceClient(clientConn),
	}

	// channel for data sync
	syncChan := make(chan sync.DataSync, 1)

	// Testing

	// Initial mock server - start mock server backed by a error group. Allow connection and disconnect with a timeout
	tCtx, cancelFunc := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelFunc()

	group, _ := errgroup.WithContext(tCtx)
	group.Go(func() error {
		serve(&bServer)
		return nil
	})

	// Start Sync for grpc streaming
	go func() {
		err := grpcSync.Sync(context.Background(), syncChan)
		if err != nil {
			t.Errorf("sync start error: %s", err.Error())
		}
	}()

	// Check for timeout (not ideal) or data sync (ideal) and cancel the context
	select {
	case <-tCtx.Done():
		t.Errorf("timeout waiting for conditions to fulfil")
		break
	case data := <-syncChan:
		if data.FlagData != emptyFlagData {
			t.Errorf("expected flag data %q, but got %q", emptyFlagData, data.FlagData)
		}
	}

	// cancel make error group to complete, making background mock server to exit
	cancelFunc()

	// Follow up mock server start - start mock server after initial shutdown
	tCtx, cancelFunc = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelFunc()

	// Restart the server
	go serve(&bServer)

	// Validate connection re-establishment. Losing the stream now also emits a
	// stale notification (carrying no flag data) ahead of the re-delivered
	// payload, so drain messages until the payload arrives.
	sawStale := false
	for settled := false; !settled; {
		select {
		case <-tCtx.Done():
			cancelFunc()
			t.Error("timeout waiting for conditions to fulfil")
			settled = true
		case data := <-syncChan:
			if data.Stale {
				sawStale = true
				continue
			}
			if data.FlagData != emptyFlagData {
				t.Errorf("expected flag data %q, but got %q", emptyFlagData, data.FlagData)
			}
			settled = true
		}
	}

	if !sawStale {
		t.Error("expected a stale notification to be emitted when the sync stream dropped")
	}
}

// failFirstSyncFlagsClient fails its first SyncFlags call and delegates every later one.
type failFirstSyncFlagsClient struct {
	syncv1grpc.FlagSyncServiceClient
	calls atomic.Int32
}

func (c *failFirstSyncFlagsClient) SyncFlags(
	ctx context.Context, in *v1.SyncFlagsRequest, opts ...grpc.CallOption,
) (syncv1grpc.FlagSyncService_SyncFlagsClient, error) {
	if c.calls.Add(1) == 1 {
		return nil, errors.New("connection reset by peer")
	}
	return c.FlagSyncServiceClient.SyncFlags(ctx, in, opts...)
}

// Test_SyncRetriesFailedInitialConnection validates that a failed first SyncFlags call is retried
// rather than returned as an error, which would end flagd.
func Test_SyncRetriesFailedInitialConnection(t *testing.T) {
	bufListener := bufconn.Listen(1)
	bServer := bufferedServer{listener: bufListener, mockResponses: []serverPayload{{flags: "{}"}}}
	go serve(&bServer)

	clientConn, err := grpc.NewClient("passthrough:///local",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return bufListener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("error initiating the connection: %s", err.Error())
	}

	client := &failFirstSyncFlagsClient{FlagSyncServiceClient: syncv1grpc.NewFlagSyncServiceClient(clientConn)}
	grpcSync := Sync{Logger: logger.NewLogger(nil, false), client: client}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	syncChan := make(chan sync.DataSync, 1)
	errChan := make(chan error, 1)
	go func() { errChan <- grpcSync.Sync(ctx, syncChan) }()

	for {
		select {
		case err := <-errChan:
			t.Fatalf("sync returned before delivering flags: %v", err)
		case <-ctx.Done():
			t.Fatal("timeout waiting for flags after a failed initial connection")
		case data := <-syncChan:
			if data.Stale {
				continue
			}
			if data.FlagData != "{}" {
				t.Errorf("expected flag data %q, but got %q", "{}", data.FlagData)
			}
			if got := client.calls.Load(); got < 2 {
				t.Errorf("expected a retry after the failed first call, got %d call(s)", got)
			}
			return
		}
	}
}

// silentServer opens every SyncFlags stream and never sends on it, like a wedged upstream connection.
type silentServer struct {
	syncv1grpc.UnimplementedFlagSyncServiceServer
	calls atomic.Int32
}

func (s *silentServer) SyncFlags(_ *v1.SyncFlagsRequest, stream syncv1grpc.FlagSyncService_SyncFlagsServer) error {
	s.calls.Add(1)
	<-stream.Context().Done()
	return nil
}

// Test_SyncSilentStreamIsNotReadyAndReconnects reproduces ENG-19176: a stream that opens but never delivers a
// payload must not make the sync ready, and must be abandoned and reopened rather than waited on forever.
func Test_SyncSilentStreamIsNotReadyAndReconnects(t *testing.T) {
	bufListener := bufconn.Listen(1)
	srv := &silentServer{}
	server := grpc.NewServer()
	syncv1grpc.RegisterFlagSyncServiceServer(server, srv)
	go func() { _ = server.Serve(bufListener) }()
	t.Cleanup(server.Stop)

	clientConn, err := grpc.NewClient("passthrough:///local",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return bufListener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	grpcSync := Sync{
		Logger:              logger.NewLogger(nil, false),
		client:              syncv1grpc.NewFlagSyncServiceClient(clientConn),
		FirstPayloadTimeout: 100 * time.Millisecond,
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	syncChan := make(chan sync.DataSync, 16)
	go func() { _ = grpcSync.Sync(ctx, syncChan) }()

	// The first retry backs off backOffBase^1 seconds.
	require.Eventually(t, func() bool { return srv.calls.Load() >= 2 }, 10*time.Second, 50*time.Millisecond,
		"a silent stream must be cancelled and reopened")
	require.False(t, grpcSync.IsReady(), "a sync that never received a payload must not be ready")
}

// goesSilentServer sends one payload on every SyncFlags stream and then holds it open without sending again, like an
// upstream that was lost behind a connection nobody closed.
type goesSilentServer struct {
	syncv1grpc.UnimplementedFlagSyncServiceServer
	calls atomic.Int32
}

func (s *goesSilentServer) SyncFlags(_ *v1.SyncFlagsRequest, stream syncv1grpc.FlagSyncService_SyncFlagsServer) error {
	s.calls.Add(1)
	if err := stream.Send(&v1.SyncFlagsResponse{FlagConfiguration: "{}"}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// Test_SyncEstablishedStreamThatGoesSilentReconnects reproduces ENG-19646: a stream that delivered a payload and then
// fell silent must be abandoned and reopened after IdleTimeout, rather than waited on forever while the pod serves its
// last document, and the sync must stay ready meanwhile.
func Test_SyncEstablishedStreamThatGoesSilentReconnects(t *testing.T) {
	bufListener := bufconn.Listen(1)
	srv := &goesSilentServer{}
	server := grpc.NewServer()
	syncv1grpc.RegisterFlagSyncServiceServer(server, srv)
	go func() { _ = server.Serve(bufListener) }()
	t.Cleanup(server.Stop)

	clientConn, err := grpc.NewClient("passthrough:///local",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return bufListener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	grpcSync := Sync{
		Logger: logger.NewLogger(nil, false),
		client: syncv1grpc.NewFlagSyncServiceClient(clientConn),
		// Short, so the first check comes soon; it then measures idleness from the payload.
		FirstPayloadTimeout: 100 * time.Millisecond,
		IdleTimeout:         200 * time.Millisecond,
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	syncChan := make(chan sync.DataSync, 16)
	go func() { _ = grpcSync.Sync(ctx, syncChan) }()

	require.Eventually(t, grpcSync.IsReady, 5*time.Second, 10*time.Millisecond, "the first payload must make the sync ready")
	// The first retry backs off backOffBase^1 seconds.
	require.Eventually(t, func() bool { return srv.calls.Load() >= 2 }, 10*time.Second, 50*time.Millisecond,
		"an established stream that goes silent must be cancelled and reopened")
	require.True(t, grpcSync.IsReady(), "a sync must stay ready while it redials a silent stream")
}

// blackholeConn wraps a connection that can be cut without being closed, like a path through the mesh that drops
// every packet (ENG-19651): once blackholed, writes vanish and reads block until the client closes the connection.
type blackholeConn struct {
	net.Conn
	cut    chan struct{}
	closed chan struct{}
	once   stdsync.Once
	close  stdsync.Once
}

func newBlackholeConn(conn net.Conn) *blackholeConn {
	return &blackholeConn{Conn: conn, cut: make(chan struct{}), closed: make(chan struct{})}
}

func (c *blackholeConn) blackhole() { c.once.Do(func() { close(c.cut) }) }

func (c *blackholeConn) Read(p []byte) (int, error) {
	select {
	case <-c.cut:
		<-c.closed
		return 0, net.ErrClosed
	default:
	}
	// A read already in flight keeps waiting on the wrapped connection, which stays open, so it never returns.
	return c.Conn.Read(p)
}

func (c *blackholeConn) Write(p []byte) (int, error) {
	select {
	case <-c.cut:
		return len(p), nil
	default:
		return c.Conn.Write(p)
	}
}

func (c *blackholeConn) Close() error {
	c.close.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// keepaliveSync starts a server that sends one payload per stream and then waits, and a Sync dialled through Init with
// the given keepalive. It returns the server, the Sync and the first connection the client opened.
func keepaliveSync(t *testing.T, keepaliveTime time.Duration) (*goesSilentServer, *Sync, <-chan *blackholeConn) {
	t.Helper()
	bufListener := bufconn.Listen(1)
	srv := &goesSilentServer{}
	// The server must allow the client's ping rate, or it answers with GOAWAY too_many_pings.
	server := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime:             time.Second,
		PermitWithoutStream: true,
	}))
	syncv1grpc.RegisterFlagSyncServiceServer(server, srv)
	go func() { _ = server.Serve(bufListener) }()
	t.Cleanup(server.Stop)

	conns := make(chan *blackholeConn, 8)
	grpcSync := &Sync{
		URI:    "passthrough:///local",
		Logger: logger.NewLogger(nil, false),
		GrpcDialOptionsOverride: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				conn, err := bufListener.DialContext(ctx)
				if err != nil {
					return nil, err
				}
				wrapped := newBlackholeConn(conn)
				conns <- wrapped
				return wrapped, nil
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
		FirstPayloadTimeout: time.Second,
		// Far longer than the test, so only the keepalive can notice a dead path.
		IdleTimeout:      time.Hour,
		KeepaliveTime:    keepaliveTime,
		KeepaliveTimeout: time.Second,
	}
	require.NoError(t, grpcSync.Init(context.Background()))
	return srv, grpcSync, conns
}

// Test_SyncKeepaliveRedialsABlackholedConnection covers ENG-19652: a connection that stops carrying packets without
// being closed is detected by HTTP/2 keepalive pings and redialled, long before the idle watchdog would act. gRPC
// raises a keepalive time under 10s to 10s, so this test takes about 15s.
func Test_SyncKeepaliveRedialsABlackholedConnection(t *testing.T) {
	t.Parallel()
	srv, grpcSync, conns := keepaliveSync(t, 10*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	syncChan := make(chan sync.DataSync, 16)
	go func() { _ = grpcSync.Sync(ctx, syncChan) }()

	require.Eventually(t, grpcSync.IsReady, 5*time.Second, 10*time.Millisecond, "the first payload must make the sync ready")
	first := <-conns
	first.blackhole()

	// Keepalive time (10s) + timeout (1s) + the first retry's back off (backOffBase^1 seconds).
	require.Eventually(t, func() bool { return srv.calls.Load() >= 2 }, 30*time.Second, 100*time.Millisecond,
		"a blackholed connection must be closed by keepalive and the stream reopened")
	require.True(t, grpcSync.IsReady(), "a sync must stay ready while it redials")
}

// Test_SyncKeepaliveLeavesAHealthyIdleStreamAlone validates that pings answered by the server do not cut a stream that
// is idle between payloads.
func Test_SyncKeepaliveLeavesAHealthyIdleStreamAlone(t *testing.T) {
	t.Parallel()
	srv, grpcSync, _ := keepaliveSync(t, 10*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	syncChan := make(chan sync.DataSync, 16)
	go func() { _ = grpcSync.Sync(ctx, syncChan) }()

	require.Eventually(t, grpcSync.IsReady, 5*time.Second, 10*time.Millisecond, "the first payload must make the sync ready")
	// Past the first ping and its timeout.
	time.Sleep(13 * time.Second)
	require.Equal(t, int32(1), srv.calls.Load(), "an idle stream whose pings are answered must not be reopened")
}

// Test_SyncStreamDeliveringPayloadsIsNotCut validates that the idle watchdog leaves a stream alone while payloads keep
// arriving within IdleTimeout of each other.
func Test_SyncStreamDeliveringPayloadsIsNotCut(t *testing.T) {
	bufListener := bufconn.Listen(1)
	srv := &tickingServer{every: 50 * time.Millisecond}
	server := grpc.NewServer()
	syncv1grpc.RegisterFlagSyncServiceServer(server, srv)
	go func() { _ = server.Serve(bufListener) }()
	t.Cleanup(server.Stop)

	clientConn, err := grpc.NewClient("passthrough:///local",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return bufListener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	grpcSync := Sync{
		Logger:              logger.NewLogger(nil, false),
		client:              syncv1grpc.NewFlagSyncServiceClient(clientConn),
		FirstPayloadTimeout: 100 * time.Millisecond,
		IdleTimeout:         300 * time.Millisecond,
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	syncChan := make(chan sync.DataSync, 1024)
	go func() { _ = grpcSync.Sync(ctx, syncChan) }()

	// Several idle timeouts' worth of steady payloads.
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, int32(1), srv.calls.Load(), "a stream that keeps delivering payloads must not be reopened")
}

// tickingServer sends a payload on every SyncFlags stream at a fixed interval until the client goes away.
type tickingServer struct {
	syncv1grpc.UnimplementedFlagSyncServiceServer
	every time.Duration
	calls atomic.Int32
}

func (s *tickingServer) SyncFlags(_ *v1.SyncFlagsRequest, stream syncv1grpc.FlagSyncService_SyncFlagsServer) error {
	s.calls.Add(1)
	ticker := time.NewTicker(s.every)
	defer ticker.Stop()
	for {
		if err := stream.Send(&v1.SyncFlagsResponse{FlagConfiguration: "{}"}); err != nil {
			return err
		}
		select {
		case <-stream.Context().Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Test_SyncStaysReadyAfterStreamDrops validates that once a payload arrived, losing the stream keeps the sync ready,
// so a pod keeps serving its cached flags during an upstream outage.
func Test_SyncStaysReadyAfterStreamDrops(t *testing.T) {
	bufListener := bufconn.Listen(1)
	// bufferedServer sends its payloads and then ends the stream.
	bServer := bufferedServer{listener: bufListener, mockResponses: []serverPayload{{flags: "{}"}}}
	go serve(&bServer)

	clientConn, err := grpc.NewClient("passthrough:///local",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return bufListener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	grpcSync := Sync{Logger: logger.NewLogger(nil, false), client: syncv1grpc.NewFlagSyncServiceClient(clientConn)}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	syncChan := make(chan sync.DataSync, 16)
	go func() { _ = grpcSync.Sync(ctx, syncChan) }()

	sawPayload := false
	for {
		select {
		case data := <-syncChan:
			if !data.Stale {
				sawPayload = true
				continue
			}
			require.True(t, sawPayload, "stale notification before any payload")
			require.True(t, grpcSync.IsReady(), "a sync must stay ready after its established stream drops")
			return
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the stream to drop")
		}
	}
}

// Mock implementations

// serve serves a bufferedServer. This is a blocking call
func serve(bServer *bufferedServer) {
	server := grpc.NewServer()

	syncv1grpc.RegisterFlagSyncServiceServer(server, bServer)

	if err := server.Serve(bServer.listener); err != nil {
		log.Fatalf("Server exited with error: %v", err)
	}
}

type serverPayload struct {
	flags string
}

// bufferedServer - a mock grpc service backed by buffered connection
type bufferedServer struct {
	listener              *bufconn.Listener
	mockResponses         []serverPayload
	fetchAllFlagsResponse *v1.FetchAllFlagsResponse
	fetchAllFlagsError    error
}

func (b *bufferedServer) SyncFlags(_ *v1.SyncFlagsRequest, stream syncv1grpc.FlagSyncService_SyncFlagsServer) error {
	for _, response := range b.mockResponses {
		metadata, _ := structpb.NewStruct(map[string]any{"sources": "A,B,C"})
		err := stream.Send(&v1.SyncFlagsResponse{
			FlagConfiguration: response.flags,
			SyncContext:       metadata,
		})
		if err != nil {
			fmt.Printf("Error with stream: %s", err.Error())
			return err
		}
	}

	return nil
}

func (b *bufferedServer) FetchAllFlags(_ context.Context, _ *v1.FetchAllFlagsRequest) (*v1.FetchAllFlagsResponse, error) {
	return b.fetchAllFlagsResponse, b.fetchAllFlagsError
}

func (b *bufferedServer) GetMetadata(_ context.Context, _ *v1.GetMetadataRequest) (*v1.GetMetadataResponse, error) {
	return &v1.GetMetadataResponse{}, nil
}

func Test_contextWithHeaders(t *testing.T) {
	tests := []struct {
		name            string
		headers         map[string]string
		expectUnchanged bool
	}{
		{
			name:            "nil headers returns unchanged context",
			headers:         nil,
			expectUnchanged: true,
		},
		{
			name:            "empty headers returns unchanged context",
			headers:         map[string]string{},
			expectUnchanged: true,
		},
		{
			name: "headers are appended as metadata",
			headers: map[string]string{
				"X-Proxy-Gateway-Host": "myhost.service",
				"X-Tenant-ID":          "tenant1",
			},
			expectUnchanged: false,
		},
		{
			name: "single header",
			headers: map[string]string{
				"Authorization": "Bearer token123",
			},
			expectUnchanged: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			grpcSync := Sync{
				Logger:  logger.NewLogger(nil, false),
				Headers: tt.headers,
			}

			ctx := context.Background()
			result := grpcSync.contextWithHeaders(ctx)

			if tt.expectUnchanged {
				require.Equal(t, ctx, result)
				return
			}

			md, ok := metadata.FromOutgoingContext(result)
			require.True(t, ok, "expected outgoing metadata in context")

			for key, expectedVal := range tt.headers {
				vals := md.Get(key)
				require.Len(t, vals, 1, "expected exactly one value for key %s", key)
				require.Equal(t, expectedVal, vals[0])
			}
		})
	}
}

func Test_ReSyncWithHeaders(t *testing.T) {
	const target = "localBufCon"

	bufCon := bufconn.Listen(5)
	receivedHeaders := make(chan map[string]string, 1)

	server := grpc.NewServer()
	syncv1grpc.RegisterFlagSyncServiceServer(server, &headerCapturingServer{
		receivedHeaders: receivedHeaders,
		response: &v1.FetchAllFlagsResponse{
			FlagConfiguration: "{}",
		},
	})

	go func() {
		if err := server.Serve(bufCon); err != nil {
			log.Fatalf("Server exited with error: %v", err)
		}
	}()

	dial, err := grpc.Dial(target,
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return bufCon.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	grpcSync := Sync{
		URI:    target,
		Logger: logger.NewLogger(nil, false),
		Headers: map[string]string{
			"x-proxy-gateway-host": "myhost.service",
			"x-tenant-id":          "tenant1",
		},
		client: syncv1grpc.NewFlagSyncServiceClient(dial),
	}

	syncChan := make(chan sync.DataSync, 1)
	err = grpcSync.ReSync(context.Background(), syncChan)
	require.NoError(t, err)

	select {
	case headers := <-receivedHeaders:
		require.Equal(t, "myhost.service", headers["x-proxy-gateway-host"])
		require.Equal(t, "tenant1", headers["x-tenant-id"])
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for headers")
	}
}

// headerCapturingServer captures incoming gRPC metadata headers
type headerCapturingServer struct {
	syncv1grpc.UnimplementedFlagSyncServiceServer
	receivedHeaders chan map[string]string
	response        *v1.FetchAllFlagsResponse
}

func (s *headerCapturingServer) FetchAllFlags(ctx context.Context, _ *v1.FetchAllFlagsRequest) (*v1.FetchAllFlagsResponse, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	headers := make(map[string]string)
	if ok {
		for k, v := range md {
			if len(v) > 0 {
				headers[k] = v[0]
			}
		}
	}
	s.receivedHeaders <- headers
	return s.response, nil
}

func (s *headerCapturingServer) SyncFlags(_ *v1.SyncFlagsRequest, _ syncv1grpc.FlagSyncService_SyncFlagsServer) error {
	return nil
}

func (s *headerCapturingServer) GetMetadata(_ context.Context, _ *v1.GetMetadataRequest) (*v1.GetMetadataResponse, error) {
	return &v1.GetMetadataResponse{}, nil
}

// requestCapturingServer captures the incoming FetchAllFlagsRequest
type requestCapturingServer struct {
	syncv1grpc.UnimplementedFlagSyncServiceServer
	receivedFetchAll chan *v1.FetchAllFlagsRequest
	response         *v1.FetchAllFlagsResponse
}

func (s *requestCapturingServer) FetchAllFlags(_ context.Context, req *v1.FetchAllFlagsRequest) (*v1.FetchAllFlagsResponse, error) {
	s.receivedFetchAll <- req
	return s.response, nil
}

func (s *requestCapturingServer) SyncFlags(_ *v1.SyncFlagsRequest, _ syncv1grpc.FlagSyncService_SyncFlagsServer) error {
	return nil
}

func (s *requestCapturingServer) GetMetadata(_ context.Context, _ *v1.GetMetadataRequest) (*v1.GetMetadataResponse, error) {
	return &v1.GetMetadataResponse{}, nil
}
