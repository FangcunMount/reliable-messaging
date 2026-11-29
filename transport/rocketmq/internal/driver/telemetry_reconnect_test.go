package golang

import (
	"context"
	"errors"
	"testing"

	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
	"github.com/golang/mock/gomock"
)

type recordedTelemetry struct {
	v2.MessagingService_TelemetryClient
	commands []*v2.TelemetryCommand
	sendErr  error
	closed   bool
}

func (s *recordedTelemetry) Send(command *v2.TelemetryCommand) error {
	s.commands = append(s.commands, command)
	return s.sendErr
}

func (s *recordedTelemetry) CloseSend() error {
	s.closed = true
	return nil
}

func retiredTelemetrySession(t *testing.T) (*defaultClientSession, *MockClientManager) {
	t.Helper()
	producer := settingsProducer(t)
	manager := NewMockClientManager(gomock.NewController(t))
	producer.cli.clientManager = manager
	old := &recordedTelemetry{}
	session := &defaultClientSession{cli: producer.cli, endpoints: producer.cli.accessPoint, observer: old}
	session.release(old)
	if !old.closed {
		t.Fatal("retired stream was not closed")
	}
	return session, manager
}

func TestTelemetryReplyCanWinReconnectWithoutSkippingSettings(t *testing.T) {
	session, manager := retiredTelemetrySession(t)
	stream := &recordedTelemetry{}
	manager.EXPECT().Telemetry(gomock.Any(), session.endpoints, session.timeout).Return(stream, nil)
	reply := &v2.TelemetryCommand{Command: &v2.TelemetryCommand_VerifyMessageResult{
		VerifyMessageResult: &v2.VerifyMessageResult{Nonce: "fixture"},
	}}
	if err := session.publish(session.cli.Sign(context.Background()), reply); err != nil {
		t.Fatal(err)
	}
	if len(stream.commands) != 2 || stream.commands[0].GetSettings().GetPublishing() == nil || stream.commands[1] != reply {
		t.Fatalf("reopened stream did not send Settings then the original reply: %v", stream.commands)
	}
}

func TestTelemetryReconnectRetriesARejectedFirstSend(t *testing.T) {
	session, manager := retiredTelemetrySession(t)
	sendFailure := errors.New("first Settings send failed")
	rejected := &recordedTelemetry{sendErr: sendFailure}
	replacement := &recordedTelemetry{}
	gomock.InOrder(
		manager.EXPECT().Telemetry(gomock.Any(), session.endpoints, session.timeout).Return(rejected, nil),
		manager.EXPECT().Telemetry(gomock.Any(), session.endpoints, session.timeout).Return(replacement, nil),
	)
	if err := session.reopenWithSettings(); !errors.Is(err, sendFailure) {
		t.Fatalf("unexpected first-send result: %v", err)
	}
	if !rejected.closed || session.observer != nil {
		t.Fatal("failed first send retained a broken stream")
	}
	if err := session.reopenWithSettings(); err != nil {
		t.Fatal(err)
	}
	if len(replacement.commands) != 1 || replacement.commands[0].GetSettings().GetPublishing() == nil {
		t.Fatalf("retry did not restore Settings: %v", replacement.commands)
	}
}

func TestTelemetryPeriodicSettingsCanWinReconnectWithoutDuplicate(t *testing.T) {
	session, manager := retiredTelemetrySession(t)
	stream := &recordedTelemetry{}
	manager.EXPECT().Telemetry(gomock.Any(), session.endpoints, session.timeout).Return(stream, nil)
	settings := session.cli.getSettingsCommand()
	if err := session.publish(session.cli.Sign(context.Background()), settings); err != nil {
		t.Fatal(err)
	}
	if err := session.reopenWithSettings(); err != nil {
		t.Fatal(err)
	}
	if len(stream.commands) != 1 || stream.commands[0] != settings {
		t.Fatalf("periodic Settings did not initialize the stream once: %v", stream.commands)
	}
}

func TestTelemetryRecoveryDoesNotOpenAfterDone(t *testing.T) {
	session, _ := retiredTelemetrySession(t)
	close(session.cli.done)
	if err := session.reopenWithSettings(); err != nil {
		t.Fatal(err)
	}
}
