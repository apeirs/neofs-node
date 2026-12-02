package object_test

import (
	"context"
	"math"
	"net"
	"testing"
	"time"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	objectsvc "github.com/nspcc-dev/neofs-node/pkg/services/object"
	putsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/put"
	objutil "github.com/nspcc-dev/neofs-node/pkg/services/object/util"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	containertest "github.com/nspcc-dev/neofs-sdk-go/container/test"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type mockedQuota struct{}

func (m mockedQuota) AvailableQuotasLeft(cID cid.ID, owner user.ID) (uint64, uint64, error) {
	return math.MaxUint64, math.MaxUint64, nil
}

type mockedNetworkState struct{}

func (m mockedNetworkState) CurrentEpoch() uint64 {
	return 12345
}

func (m mockedNetworkState) ChainMagicNumber() uint64 {
	panic("do not call me")
}

func (m mockedNetworkState) CurrentBlock() uint32 {
	panic("do not call me")
}

func (m mockedNetworkState) CurrentEpochDuration() uint64 {
	panic("do not call me")
}

func (m mockedNetworkState) Epoch() (uint64, error) {
	panic("do not call me")
}

func (m mockedNetworkState) NetMap() (*netmap.NetMap, error) {
	panic("do not call me")
}

func (m mockedNetworkState) GetEpochBlock(epoch uint64) (uint32, error) {
	panic("do not call me")
}

func (m mockedNetworkState) GetEpochBlockByTime(t uint32) (uint32, error) {
	panic("do not call me")
}

type mockedMaxObjectSize struct{}

func (m mockedMaxObjectSize) MaxObjectSize() uint64 {
	return math.MaxUint64
}

type mockedContainerNodes struct {
	unsortedNodes [][]netmap.NodeInfo
}

func (m mockedContainerNodes) Unsorted() [][]netmap.NodeInfo {
	return m.unsortedNodes
}

func (m mockedContainerNodes) SortForObject(id oid.ID) ([][]netmap.NodeInfo, error) {
	panic("do not call me")
}

func (m mockedContainerNodes) PrimaryCounts() []uint {
	return []uint{1}
}

func (m mockedContainerNodes) ECRules() []iec.Rule {
	return nil
}

type mockedNetwork struct {
	containerNodes mockedContainerNodes
}

func (m mockedNetwork) GetContainerNodes(id cid.ID) (putsvc.ContainerNodes, error) {
	return m.containerNodes, nil
}

func (m mockedNetwork) IsLocalNodePublicKey(bytes []byte) bool {
	return true
}

func (m mockedNetwork) GetEpochBlock(epoch uint64) (uint32, error) {
	panic("do not call me")
}

func (m mockedNetwork) GetEpochBlockByTime(t uint32) (uint32, error) {
	panic("do not call me")
}

type mockedContainerSource struct {
	cnr container.Container
}

func (m mockedContainerSource) Get(id cid.ID) (container.Container, error) {
	return m.cnr, nil
}

type mockedPayments struct{}

func (m mockedPayments) UnpaidSince(cID cid.ID) (unpaidFromEpoch int64, err error) {
	return -1, nil
}

type noopPutHandler struct {
	noCallObjectService
	putSvc *putsvc.Service
}

func (x noopPutHandler) Put(ctx context.Context) (*putsvc.Streamer, error) {
	return x.putSvc.Put(ctx)
}

func TestServer_Put(t *testing.T) {
	var (
		signer     = usertest.User()
		cID        = cidtest.ID()
		fsChain    nopFSChain
		mtrc       nopMetrics
		aclChecker nopACLChecker
		reqInfoExt nopReqInfoExtractor
	)

	const (
		payloadLen = 100 << 10
		streamID   = 1324
	)
	var obj object.Object
	obj.SetContainerID(cID)
	obj.SetPayloadSize(payloadLen)
	obj.SetVersion(new(version.Current()))
	obj.SetOwner(signer.UserID())
	require.NoError(t, obj.SetVerificationFields(signer))

	var network mockedNetwork
	network.containerNodes = mockedContainerNodes{
		unsortedNodes: [][]netmap.NodeInfo{
			{
				netmaptest.NodeInfo(),
			},
		},
	}

	putSvc := putsvc.NewService(network, nil,
		mockedQuota{},
		mockedPayments{},
		putsvc.WithKeyStorage(objutil.NewKeyStorage(&signer.ECDSAPrivateKey, nil, nil)),
		putsvc.WithContainerSource(mockedContainerSource{cnr: containertest.Container()}),
		putsvc.WithMaxSizeSource(mockedMaxObjectSize{}),
		putsvc.WithNetworkState(mockedNetworkState{}),
	)

	srv := objectsvc.New(noopPutHandler{putSvc: putSvc}, fsChain, nil, nil, signer.ECDSAPrivateKey, mtrc, aclChecker, reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())

	t.Run("no meta headers in 2.29+ stream", func(t *testing.T) {
		stream, err := callPut(t, srv)
		require.NoError(t, err)

		var req = &protoobject.PutRequest{
			Body: &protoobject.PutRequest_Body{
				ObjectPart: &protoobject.PutRequest_Body_Init_{
					Init: &protoobject.PutRequest_Body_Init{
						Header: &protoobject.Header{
							Version:     nil,
							ContainerId: cID.ProtoMessage(),
							OwnerId:     signer.UserID().ProtoMessage(),
						},
						StreamId: streamID,
					},
				},
			},
			MetaHeader: &protosession.RequestMetaHeader{
				Version:        version.Current().ProtoMessage(),
				ValidUntilTime: uint64(time.Now().Add(time.Hour).Unix()),
			},
		}
		req.VerifyHeader, err = neofscrypto.SignRequest(signer, req, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
		require.NoError(t, err)

		err = stream.Send(req)
		require.NoError(t, err)

		req.Body.ObjectPart = &protoobject.PutRequest_Body_PayloadChunk{
			PayloadChunk: &protoobject.PutRequest_Body_ChunkData{
				SequenceNumber: 0,
				StreamId:       streamID,
				Payload:        []byte{1, 2, 3},
			},
		}
		req.VerifyHeader, err = neofscrypto.SignRequest(signer, req, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
		require.NoError(t, err)

		err = stream.Send(req)
		require.NoError(t, err)

		resp, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.NotNil(t, resp.MetaHeader)
		require.EqualValues(t, resp.MetaHeader.Status.Code, protostatus.BadRequest)
		require.Contains(t, resp.MetaHeader.Status.Message, "meta header must be empty for chunk messages")
	})
}

func callPut(t *testing.T, srv *objectsvc.Server) (grpc.ClientStreamingClient[protoobject.PutRequest, protoobject.PutResponse], error) {
	// simulating a full gRPC request lifecycle starting from the client
	lis := bufconn.Listen(32 << 10)

	grpcSrv := grpc.NewServer(
		grpc.ForceServerCodecV2(iprotobuf.BufferedCodec{}),
	)
	t.Cleanup(grpcSrv.Stop)

	protoobject.RegisterObjectServiceServer(grpcSrv, srv)

	go func() { _ = grpcSrv.Serve(lis) }()

	c, err := grpc.NewClient("localhost:8080",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()), // error otherwise
	)
	require.NoError(t, err) // lib misuse, not a request error

	return protoobject.NewObjectServiceClient(c).Put(t.Context())
}
