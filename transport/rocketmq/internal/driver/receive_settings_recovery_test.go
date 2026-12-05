package golang

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/apache/rocketmq-clients/golang/v5/pkg/utils"
	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
	"github.com/golang/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const fixtureMissingSettings = `Cannot invoke "apache.rocketmq.v2.Settings.getClientType()" because "settings" is null. NullPointerException. org.apache.rocketmq.proxy.grpc.v2.consumer.ReceiveMessageActivity.receiveMessage(ReceiveMessageActivity.java:67)`

type fixtureReceiveStream struct {
	v2.MessagingService_ReceiveMessageClient
	responses []*v2.ReceiveMessageResponse
}

func (s *fixtureReceiveStream) Recv() (*v2.ReceiveMessageResponse, error) {
	if len(s.responses) == 0 {
		return nil, io.EOF
	}
	response := s.responses[0]
	s.responses = s.responses[1:]
	return response, nil
}

func fixtureStatus(code v2.Code, message string) *v2.ReceiveMessageResponse {
	return &v2.ReceiveMessageResponse{Content: &v2.ReceiveMessageResponse_Status{
		Status: &v2.Status{Code: code, Message: message},
	}}
}

type fixtureSettingsStream struct {
	v2.MessagingService_TelemetryClient
	sent      chan *v2.TelemetryCommand
	replies   chan *v2.TelemetryCommand
	closed    chan struct{}
	closeOnce sync.Once
}

func newFixtureSettingsStream() *fixtureSettingsStream {
	return &fixtureSettingsStream{
		sent:    make(chan *v2.TelemetryCommand, 1),
		replies: make(chan *v2.TelemetryCommand),
		closed:  make(chan struct{}),
	}
}

func (s *fixtureSettingsStream) Send(command *v2.TelemetryCommand) error {
	s.sent <- command
	return nil
}

func (s *fixtureSettingsStream) Recv() (*v2.TelemetryCommand, error) {
	select {
	case reply := <-s.replies:
		return reply, nil
	case <-s.closed:
		return nil, io.EOF
	}
}

func (s *fixtureSettingsStream) CloseSend() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return nil
}

func fixtureRecoveryConsumer(t *testing.T) (*defaultSimpleConsumer, *MockClientManager, *v2.MessageQueue) {
	t.Helper()
	consumer, err := NewSimpleConsumer(&Config{
		Endpoint:      "127.0.0.1:8081",
		ConsumerGroup: "fixture",
	}, WithSimpleSubscriptionExpressions(map[string]*FilterExpression{"fixture": SUB_ALL}))
	if err != nil {
		t.Fatal(err)
	}
	sc := consumer.(*defaultSimpleConsumer)
	manager := NewMockClientManager(gomock.NewController(t))
	sc.cli.clientManager = manager
	queue := &v2.MessageQueue{Broker: &v2.Broker{Endpoints: sc.cli.accessPoint}}
	return sc, manager, queue
}

func TestReceiveWaitsForRegisteredSettingsAfterMissingSettings(t *testing.T) {
	sc, manager, queue := fixtureRecoveryConsumer(t)
	endpoints := queue.GetBroker().GetEndpoints()
	original, replacement := newFixtureSettingsStream(), newFixtureSettingsStream()
	session, err := sc.cli.getDefaultClientSession(utils.EndpointsToString(endpoints))
	if err != nil {
		t.Fatal(err)
	}
	manager.EXPECT().Telemetry(gomock.Any(), session.endpoints, gomock.Any()).Return(original, nil)
	if err := session.publish(sc.cli.Sign(context.Background()), sc.cli.getSettingsCommand()); err != nil {
		t.Fatal(err)
	}
	if err := session.handleTelemetryCommand(original, &v2.TelemetryCommand{
		Status:  &v2.Status{Code: v2.Code_OK},
		Command: &v2.TelemetryCommand_Settings{Settings: sc.cli.getSettingsCommand().GetSettings()},
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		close(sc.cli.done)
		select {
		case <-replacement.closed:
		default:
			_ = replacement.CloseSend()
		}
		select {
		case <-original.closed:
		default:
			_ = original.CloseSend()
		}
		sc.cli.sessionWG.Wait()
	})

	request := &v2.ReceiveMessageRequest{}
	firstDeadline := make(chan time.Time, 1)
	retried := make(chan time.Time, 1)
	gomock.InOrder(
		manager.EXPECT().ReceiveMessage(gomock.Any(), endpoints, request).DoAndReturn(
			func(ctx context.Context, _ *v2.Endpoints, _ *v2.ReceiveMessageRequest) (v2.MessagingService_ReceiveMessageClient, error) {
				deadline, _ := ctx.Deadline()
				firstDeadline <- deadline
				return &fixtureReceiveStream{responses: []*v2.ReceiveMessageResponse{
					fixtureStatus(v2.Code_INTERNAL_SERVER_ERROR, fixtureMissingSettings),
					{Content: &v2.ReceiveMessageResponse_DeliveryTimestamp{DeliveryTimestamp: timestamppb.Now()}},
				}}, nil
			}),
		manager.EXPECT().Telemetry(gomock.Any(), session.endpoints, gomock.Any()).Return(replacement, nil),
		manager.EXPECT().ReceiveMessage(gomock.Any(), endpoints, request).DoAndReturn(
			func(ctx context.Context, _ *v2.Endpoints, _ *v2.ReceiveMessageRequest) (v2.MessagingService_ReceiveMessageClient, error) {
				deadline, _ := ctx.Deadline()
				retried <- deadline
				return &fixtureReceiveStream{responses: []*v2.ReceiveMessageResponse{fixtureStatus(v2.Code_OK, "")}}, nil
			}),
	)

	result := make(chan error, 1)
	go func() {
		_, err := sc.receiveMessage(context.Background(), request, queue, 4*time.Second)
		result <- err
	}()

	var sent *v2.TelemetryCommand
	select {
	case sent = <-replacement.sent:
	case err := <-result:
		t.Fatalf("receive returned before recovering Settings: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("replacement stream did not send Settings")
	}
	if sent.GetSettings().GetSubscription().GetGroup().GetName() != "fixture" {
		t.Fatalf("replacement stream did not use original subscriptions: %v", sent)
	}
	reply := &v2.TelemetryCommand{
		Status:  &v2.Status{Code: v2.Code_OK},
		Command: &v2.TelemetryCommand_Settings{Settings: sent.GetSettings()},
	}
	if err := session.handleTelemetryCommand(original, reply); err != nil {
		t.Fatal(err)
	}
	select {
	case <-retried:
		t.Fatal("receive retried without a confirmation from the replacement stream")
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case replacement.replies <- reply:
	case err := <-result:
		t.Fatalf("receive returned before Broker confirmation: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("client did not read the replacement stream")
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("receive did not finish after Broker confirmation")
	}
	if initial, retry := <-firstDeadline, <-retried; initial.IsZero() || !initial.Equal(retry) {
		t.Fatalf("receive retry changed its deadline: first=%s retry=%s", initial, retry)
	}
}

func TestReceiveDoesNotRetryAmbiguousFailure(t *testing.T) {
	for _, test := range []struct {
		name   string
		frames []*v2.ReceiveMessageResponse
	}{
		{"different internal error", []*v2.ReceiveMessageResponse{fixtureStatus(v2.Code_INTERNAL_SERVER_ERROR, "another error")}},
		{"message already delivered", []*v2.ReceiveMessageResponse{
			fixtureStatus(v2.Code_INTERNAL_SERVER_ERROR, fixtureMissingSettings),
			{Content: &v2.ReceiveMessageResponse_Message{Message: &v2.Message{}}},
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			sc, manager, queue := fixtureRecoveryConsumer(t)
			request := &v2.ReceiveMessageRequest{}
			manager.EXPECT().ReceiveMessage(gomock.Any(), queue.GetBroker().GetEndpoints(), request).Return(
				&fixtureReceiveStream{responses: test.frames}, nil)
			_, err := sc.receiveMessage(context.Background(), request, queue, time.Second)
			var rpcErr *ErrRpcStatus
			if !errors.As(err, &rpcErr) || rpcErr.Code != int32(v2.Code_INTERNAL_SERVER_ERROR) {
				t.Fatalf("unexpected receive result: %v", err)
			}
		})
	}
}

func TestReceiveTimeoutKeepsPendingTelemetry(t *testing.T) {
	session, manager := retiredTelemetrySession(t)
	replacement := &recordedTelemetry{}
	manager.EXPECT().Telemetry(gomock.Any(), session.endpoints, session.timeout).Return(replacement, nil)
	if err := session.reopenWithSettings(); err != nil {
		t.Fatal(err)
	}
	// Receive started while this stream had sent but not confirmed Settings.
	snapshot := session.confirmedRegistration.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if session.recoverReceiveSettings(ctx, snapshot) {
		t.Fatal("received confirmation before the Broker responded")
	}
	if replacement.closed || session.observer != replacement {
		t.Fatal("a Receive that overlapped Settings registration retired the pending stream")
	}
}

func TestReceiveReusesRegistrationConfirmedDuringItsFirstAttempt(t *testing.T) {
	session, manager := retiredTelemetrySession(t)
	replacement := &recordedTelemetry{}
	manager.EXPECT().Telemetry(gomock.Any(), session.endpoints, session.timeout).Return(replacement, nil)
	if err := session.reopenWithSettings(); err != nil {
		t.Fatal(err)
	}
	snapshot := session.confirmedRegistration.Load()
	reply := &v2.TelemetryCommand{
		Status:  &v2.Status{Code: v2.Code_OK},
		Command: &v2.TelemetryCommand_Settings{Settings: serverProducerSettings(2)},
	}
	if err := session.handleTelemetryCommand(replacement, reply); err != nil {
		t.Fatal(err)
	}
	// The legacy failure was sent before that confirmation and is delivered late.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if !session.recoverReceiveSettings(ctx, snapshot) || replacement.closed {
		t.Fatal("a late Receive failure discarded an already-confirmed replacement")
	}
}

func TestReceiveIsNotBlockedByTelemetrySend(t *testing.T) {
	sc, manager, queue := fixtureRecoveryConsumer(t)
	session := &defaultClientSession{cli: sc.cli, endpoints: sc.cli.accessPoint}
	sc.cli.endpointsTelemetryClientTable[utils.EndpointsToString(session.endpoints)] = session
	manager.EXPECT().ReceiveMessage(gomock.Any(), queue.GetBroker().GetEndpoints(), gomock.Any()).Return(
		&fixtureReceiveStream{responses: []*v2.ReceiveMessageResponse{fixtureStatus(v2.Code_OK, "")}}, nil)
	session.observerLock.Lock()
	result := make(chan error, 1)
	go func() {
		_, err := sc.receiveMessage(context.Background(), &v2.ReceiveMessageRequest{}, queue, time.Second)
		result <- err
	}()
	select {
	case err := <-result:
		session.observerLock.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(250 * time.Millisecond):
		session.observerLock.Unlock()
		<-result
		t.Fatal("healthy Receive waited for the telemetry writer")
	}
}

func TestReceiveRecoveryEndsWhileTelemetryWriterIsBusy(t *testing.T) {
	for _, scenario := range []struct {
		name string
		stop func(*defaultClientSession, context.CancelFunc)
	}{
		{"caller canceled", func(_ *defaultClientSession, cancel context.CancelFunc) { cancel() }},
		{"client stopped", func(session *defaultClientSession, _ context.CancelFunc) { close(session.cli.done) }},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			session, _ := retiredTelemetrySession(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			session.observerLock.Lock()
			result := make(chan bool, 1)
			go func() { result <- session.recoverReceiveSettings(ctx, nil) }()
			// Give the recovery call time to encounter the occupied writer lock.
			time.Sleep(30 * time.Millisecond)
			scenario.stop(session, cancel)
			select {
			case recovered := <-result:
				session.observerLock.Unlock()
				if recovered || session.registration != nil {
					t.Fatal("stopped Receive started or confirmed a replacement stream")
				}
			case <-time.After(250 * time.Millisecond):
				session.observerLock.Unlock()
				<-result
				t.Fatal("stopped Receive waited for the telemetry writer")
			}
		})
	}
}
