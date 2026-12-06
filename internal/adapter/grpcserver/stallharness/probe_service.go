package stallharness

import (
	"context"
	"io"

	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"google.golang.org/grpc"
)

const (
	probeServiceName = "capmesh.stallharness.v1.ProbeService"
	probeEchoMethod  = "/" + probeServiceName + "/Echo"
	probeDataMethod  = "/" + probeServiceName + "/DataSink"
)

type probeServiceHandler interface {
	Echo(stream grpc.ServerStream) error
	DataSink(stream grpc.ServerStream) error
}

type probeServer struct {
	dataRecvGate *StallGate
	onDataFrame  func()
}

func (s *probeServer) Echo(stream grpc.ServerStream) error {
	for {
		var msg capmeshv1.Heartbeat
		if err := stream.RecvMsg(&msg); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if err := stream.SendMsg(&msg); err != nil {
			return err
		}
	}
}

func (s *probeServer) DataSink(stream grpc.ServerStream) error {
	for {
		if s.dataRecvGate != nil {
			if err := s.dataRecvGate.Wait(stream.Context()); err != nil {
				return err
			}
		}
		var msg capmeshv1.PackedPacketBatch
		if err := stream.RecvMsg(&msg); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if s.onDataFrame != nil {
			s.onDataFrame()
		}
	}
}

func probeEchoStreamHandler(srv any, stream grpc.ServerStream) error {
	return srv.(probeServiceHandler).Echo(stream)
}

func probeDataStreamHandler(srv any, stream grpc.ServerStream) error {
	return srv.(probeServiceHandler).DataSink(stream)
}

var probeServiceDesc = grpc.ServiceDesc{
	ServiceName: probeServiceName,
	HandlerType: (*probeServiceHandler)(nil),
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Echo",
			Handler:       probeEchoStreamHandler,
			ServerStreams: true,
			ClientStreams: true,
		},
		{
			StreamName:    "DataSink",
			Handler:       probeDataStreamHandler,
			ServerStreams: false,
			ClientStreams: true,
		},
	},
}

func registerProbeService(server *grpc.Server, handler *probeServer) {
	server.RegisterService(&probeServiceDesc, handler)
}

func openProbeEchoStream(ctx context.Context, conn *grpc.ClientConn) (grpc.ClientStream, error) {
	return conn.NewStream(ctx, &probeServiceDesc.Streams[0], probeEchoMethod)
}

func openProbeDataStream(ctx context.Context, conn *grpc.ClientConn) (grpc.ClientStream, error) {
	return conn.NewStream(ctx, &probeServiceDesc.Streams[1], probeDataMethod)
}
