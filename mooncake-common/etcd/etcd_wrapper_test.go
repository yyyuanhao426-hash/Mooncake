package main

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewMaintenanceSessionCancelsStartup(t *testing.T) {
	original := startMaintenanceSession
	defer func() { startMaintenanceSession = original }()

	started := make(chan struct{})
	startMaintenanceSession = func(ctx context.Context, _ *clientv3.Client,
		_ int) (*concurrency.Session, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}

	result := make(chan error, 1)
	go func() {
		_, err := newMaintenanceSession(nil, 30, 10*time.Millisecond)
		result <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("maintenance session startup was not attempted")
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("expected startup cancellation error")
		}
	case <-time.After(time.Second):
		t.Fatal("maintenance session startup did not cancel")
	}
}

func TestWaitForPrefixWatchStopped(t *testing.T) {
	done := make(chan struct{})
	if got := waitForPrefixWatchStopped(done, 1, nil); got != -1 {
		t.Fatalf("open watch did not time out: return code %d", got)
	}
	close(done)
	if got := waitForPrefixWatchStopped(done, 1, nil); got != 0 {
		t.Fatalf("completed watch did not stop: return code %d", got)
	}
	if got := waitForPrefixWatchStopped(done, 0, nil); got != 0 {
		t.Fatalf("completed watch with default timeout: return code %d", got)
	}
}

func TestPrefixWatchFailureMarksStateAndCancelsContext(t *testing.T) {
	const prefix = "test-prefix-watch-broken"
	callback := &watchCallback{}
	ctx, cancel := context.WithCancel(context.Background())
	storePrefixWatchMutex.Lock()
	storePrefixWatchCtx[prefix] = prefixWatchInfo{
		cancel: cancel, callback: callback, done: make(chan struct{}),
	}
	storePrefixWatchMutex.Unlock()
	t.Cleanup(func() {
		cancel()
		storePrefixWatchMutex.Lock()
		delete(storePrefixWatchCtx, prefix)
		storePrefixWatchMutex.Unlock()
	})

	notifyStorePrefixWatchBrokenOnce(prefix, callback, false)
	storePrefixWatchMutex.Lock()
	info := storePrefixWatchCtx[prefix]
	storePrefixWatchMutex.Unlock()
	if info.broken || info.brokenNotified {
		t.Fatalf("healthy watch was marked broken: %+v", info)
	}

	notifyStorePrefixWatchBrokenOnce(prefix, callback, true)
	notifyStorePrefixWatchBrokenOnce(prefix, callback, true)
	storePrefixWatchMutex.Lock()
	info = storePrefixWatchCtx[prefix]
	storePrefixWatchMutex.Unlock()
	if !info.broken || !info.brokenNotified {
		t.Fatalf("broken notification state was not recorded: %+v", info)
	}

	if got := cancelAndDeletePrefixWatch(prefix); got != 0 {
		t.Fatalf("cancelling registered watch returned %d", got)
	}
	select {
	case <-ctx.Done():
	default:
		t.Fatal("registered watch context was not cancelled")
	}
}

type healthTestEtcd struct {
	pb.UnimplementedKVServer
	pb.UnimplementedLeaseServer
	pb.UnimplementedMaintenanceServer

	dbSize int64
	alarms atomic.Int32
}

func (s *healthTestEtcd) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	if s.dbSize < 0 {
		return nil, status.Error(codes.FailedPrecondition, "backend unavailable")
	}
	return &pb.StatusResponse{DbSize: s.dbSize}, nil
}

func (s *healthTestEtcd) Alarm(context.Context, *pb.AlarmRequest) (*pb.AlarmResponse, error) {
	if s.alarms.Load() != 0 {
		return &pb.AlarmResponse{Alarms: []*pb.AlarmMember{
			{Alarm: pb.AlarmType_CORRUPT},
			{Alarm: pb.AlarmType_NOSPACE},
		}}, nil
	}
	return &pb.AlarmResponse{Alarms: []*pb.AlarmMember{{Alarm: pb.AlarmType_CORRUPT}}}, nil
}

func (*healthTestEtcd) Range(_ context.Context, request *pb.RangeRequest) (*pb.RangeResponse, error) {
	if len(request.Key) != 0 {
		return nil, status.Error(codes.InvalidArgument, "fixture only supports an empty lookup")
	}
	return &pb.RangeResponse{Header: &pb.ResponseHeader{Revision: 19}}, nil
}

func (*healthTestEtcd) LeaseKeepAlive(stream pb.Lease_LeaseKeepAliveServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	var ttl int64
	if request.ID == 7 {
		ttl = 5
	}
	return stream.Send(&pb.LeaseKeepAliveResponse{ID: request.ID, TTL: ttl})
}

func serveHealthTestEtcd(t *testing.T, service *healthTestEtcd) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterMaintenanceServer(server, service)
	pb.RegisterLeaseServer(server, service)
	pb.RegisterKVServer(server, service)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	return listener.Addr().String()
}

func TestStoreHealthAndLeaseWrappers(t *testing.T) {
	preserveStoreMessageConfig(t)
	for _, name := range []string{mooncakeEtcdCACertEnv, mooncakeEtcdClientCertEnv,
		mooncakeEtcdClientKeyEnv, mooncakeEtcdServerNameEnv} {
		t.Setenv(name, "")
	}
	if EtcdStoreProbeQuorumWrapper(nil, 0, 100) != -1 ||
		EtcdStoreNoSpaceAlarmWrapper(100) != -1 ||
		EtcdStoreMaxBackendBytesWrapper(100) != -1 ||
		EtcdStoreKeepAliveOnceWrapper(7, 100) != -1 {
		t.Fatal("an uninitialized client reported a healthy backend")
	}

	healthy := &healthTestEtcd{dbSize: 8192}
	endpoints := []string{
		serveHealthTestEtcd(t, healthy),
		serveHealthTestEtcd(t, &healthTestEtcd{dbSize: -1}),
	}
	config, err := newStoreClientConfig(endpoints)
	if err != nil {
		t.Fatal(err)
	}
	client, err := clientv3.New(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	storeClient = client

	if got := EtcdStoreProbeQuorumWrapper(nil, 0, 1000); got != 0 {
		t.Fatalf("quorum probe returned %d", got)
	}
	var modRevision, readRevision int64
	if got := EtcdStoreGetRevisionedWrapper(nil, 0, 1, nil, nil, &modRevision, &readRevision); got != -2 || readRevision != 19 {
		t.Fatalf("missing-key range returned code %d and read revision %d", got, readRevision)
	}
	if got := EtcdStoreNoSpaceAlarmWrapper(1000); got != 0 {
		t.Fatalf("CORRUPT is not a NOSPACE alarm: return code %d", got)
	}
	if got := EtcdStoreMaxBackendBytesWrapper(1000); got != 8192 {
		t.Fatalf("backend size with one unavailable endpoint: got %d", got)
	}
	if got := EtcdStoreKeepAliveOnceWrapper(7, 1000); got != 0 {
		t.Fatalf("live lease returned %d", got)
	}
	if got := EtcdStoreKeepAliveOnceWrapper(8, 1000); got != -1 {
		t.Fatalf("expired lease returned %d", got)
	}

	healthy.alarms.Store(1)
	client.SetEndpoints(endpoints[0])
	if got := EtcdStoreNoSpaceAlarmWrapper(1000); got != 1 {
		t.Fatalf("NOSPACE alarm returned %d", got)
	}
}
