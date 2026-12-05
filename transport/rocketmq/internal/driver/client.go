/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package golang

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	stdatomic "sync/atomic"
	"time"

	innerMD "github.com/apache/rocketmq-clients/golang/v5/metadata"
	"github.com/apache/rocketmq-clients/golang/v5/pkg/utils"
	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
	"github.com/google/uuid"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type Client interface {
	GetClientID() string
	Sign(ctx context.Context) context.Context
	GracefulStop() error
}

type isClient interface {
	isClient()
	SetRequestTimeout(timeout time.Duration)
	wrapHeartbeatRequest() *v2.HeartbeatRequest
	onRecoverOrphanedTransactionCommand(endpoints *v2.Endpoints, command *v2.RecoverOrphanedTransactionCommand) error
	onVerifyMessageCommand(endpoints *v2.Endpoints, command *v2.VerifyMessageCommand) error
	IsEndpointUpdated() bool
}
type telemetryRegistration struct {
	done chan struct{} // closed when confirmed or retired
}

type defaultClientSession struct {
	endpoints             *v2.Endpoints
	observer              v2.MessagingService_TelemetryClient
	observerLock          sync.RWMutex
	settingsPending       bool // guarded by observerLock
	registration          *telemetryRegistration
	confirmedRegistration stdatomic.Pointer[telemetryRegistration]
	cli                   *defaultClient
	timeout               time.Duration
	recoveryWaitTime      time.Duration `default:"5s"`
}

func NewDefaultClientSession(target string, cli *defaultClient) (*defaultClientSession, error) {
	endpoints, err := utils.ParseTarget(target)
	if err != nil {
		return nil, err
	}
	cs := &defaultClientSession{
		endpoints: endpoints,
		cli:       cli,
		timeout:   365 * 24 * time.Hour,
	}
	cs.startUp()
	return cs, nil
}

func (cs *defaultClientSession) _acquire_observer() (v2.MessagingService_TelemetryClient, bool) {
	cs.observerLock.RLock()
	observer := cs.observer
	cs.observerLock.RUnlock()

	if observer == nil {
		select {
		case <-cs.cli.done:
		case <-time.After(time.Second):
		}
		return nil, false
	} else {
		return observer, true
	}

}

func (cs *defaultClientSession) _execute_server_telemetry_command(observer v2.MessagingService_TelemetryClient, command *v2.TelemetryCommand) {
	err := cs.handleTelemetryCommand(observer, command)
	if err != nil {
		cs.cli.log.Errorf("telemetryCommand recv err=%w", err)
	} else {
		cs.cli.log.Info("Executed command successfully")
	}
}

func (cs *defaultClientSession) startUp() {
	cs.cli.log.Infof("defaultClientSession is startUp! endpoints=%v", cs.endpoints)
	cs.cli.sessionWG.Add(1)
	go func() {
		defer cs.cli.sessionWG.Done()
		var recoveringObserver v2.MessagingService_TelemetryClient
		for {
			select {
			case <-cs.cli.done:
				return
			default:
			}
			observer, acquired := cs._acquire_observer()
			if !acquired {
				if err := cs.reopenWithSettings(); err != nil {
					cs.cli.log.Infof("Telemetry settings recovery failed: %v", err)
				}
				continue
			}

			response, err := observer.Recv()
			if err != nil {
				// If the client has not yet initialized, propagate the error to startUp() so it can
				// return immediately instead of blocking forever waiting for settings.
				if !cs.cli.inited.Load() {
					startupErr := fmt.Errorf("failed to sync settings during startUp: %w", err)
					cs.cli.startUpErrorLock.Lock()
					cs.cli.startUpError = startupErr
					cs.cli.startUpErrorLock.Unlock()
					cs.cli.log.Error(startupErr)
					return
				}
				// we are recovering
				if recoveringObserver != observer {
					cs.cli.log.Infof("Encountered error while receiving TelemetryCommand, trying to recover, err=%v", err)
					// we wait five seconds to give time for the transmission error to be resolved externally before we attempt to read the message again.
					select {
					case <-cs.cli.done:
						return
					case <-time.After(cs.recoveryWaitTime):
					}
					recoveringObserver = observer
				} else {
					// we are recovering but we failed to read the message again, resetting observer
					cs.cli.log.Infof("Failed to recover, err=%v", err)
					cs.release(observer)
					recoveringObserver = nil
				}
				continue
			}
			// at this point we received the message and must confirm that the sender is healthy
			if recoveringObserver == observer {
				// we don't know which server sent the request so we must check that each of the servers is healthy.
				// we assume that the list of the servers hasn't changed, so the server that sent the message is still present.
				hearbeat_response, err := cs.cli.clientManager.HeartBeat(context.TODO(), cs.endpoints, &v2.HeartbeatRequest{}, 10*time.Second)
				if err == nil && hearbeat_response.GetStatus().GetCode() == v2.Code_OK {
					cs.cli.log.Info("Managed to recover")
				} else {
					cs.cli.log.Errorf("Failed to recover, Some of the servers are unhealthy, Heartbeat err=%w", err)
					cs.release(observer)
					recoveringObserver = nil
					continue
				}
				recoveringObserver = nil
			}
			cs._execute_server_telemetry_command(observer, response)
		}
	}()
}
func (cs *defaultClientSession) handleTelemetryCommand(observer v2.MessagingService_TelemetryClient, response *v2.TelemetryCommand) error {
	command := response.GetCommand()
	if command == nil {
		return fmt.Errorf("handleTelemetryCommand err = Command is nil")
	}
	switch c := command.(type) {
	case *v2.TelemetryCommand_Settings:
		cs.observerLock.Lock()
		defer cs.observerLock.Unlock()
		if cs.observer != observer {
			return nil
		}
		if err := cs.cli.onSettingsCommand(cs.endpoints, c.Settings); err != nil {
			return err
		}
		// RocketMQ registers the client before returning the successful Settings frame.
		if response.GetStatus() != nil && response.GetStatus().GetCode() == v2.Code_OK && cs.confirmedRegistration.Load() != cs.registration {
			cs.confirmedRegistration.Store(cs.registration)
			close(cs.registration.done)
		}
	case *v2.TelemetryCommand_RecoverOrphanedTransactionCommand:
		cs.cli.onRecoverOrphanedTransactionCommand(cs.endpoints, c.RecoverOrphanedTransactionCommand)
	case *v2.TelemetryCommand_VerifyMessageCommand:
		cs.cli.onVerifyMessageCommand(cs.endpoints, c.VerifyMessageCommand)
	case *v2.TelemetryCommand_PrintThreadStackTraceCommand:
		cs.cli.onPrintThreadStackTraceCommand(cs.endpoints, c.PrintThreadStackTraceCommand)
	case *v2.TelemetryCommand_ReconnectEndpointsCommand:
		cs.cli.onReconnectEndpointsCommand(cs.endpoints, c.ReconnectEndpointsCommand)
	case *v2.TelemetryCommand_NotifyUnsubscribeLiteCommand:
		cs.cli.onNotifyUnsubscribeLiteCommand(cs.endpoints, c.NotifyUnsubscribeLiteCommand)
	default:
		return fmt.Errorf("receive unrecognized command from remote, endpoints=%v, command=%v, clientId=%s", cs.endpoints, command, cs.cli.clientID)
	}
	return nil
}
func (cs *defaultClientSession) release(observer v2.MessagingService_TelemetryClient) {
	cs.observerLock.Lock()
	defer cs.observerLock.Unlock()
	if observer != nil && cs.observer == observer {
		cs.releaseLocked()
	}
}

func (cs *defaultClientSession) releaseLocked() {
	confirmed := cs.confirmedRegistration.Swap(nil)
	if err := cs.observer.CloseSend(); err != nil {
		cs.cli.log.Errorf("release defaultClientSession err=%v", err)
	}
	if cs.registration != nil && cs.registration != confirmed {
		close(cs.registration.done)
	}
	cs.observer = nil
	cs.registration = nil
	cs.settingsPending = true
}

func (cs *defaultClientSession) lockObserverForRecovery(ctx context.Context) bool {
	if !cs.observerLock.TryLock() {
		// A Telemetry Send can hold the writer lock while waiting for transport.
		// Only the pre-dequeue recovery path waits, bounded by the Receive deadline.
		retry := time.NewTicker(10 * time.Millisecond)
		defer retry.Stop()
		for {
			select {
			case <-ctx.Done():
				return false
			case <-cs.cli.done:
				return false
			case <-retry.C:
			}
			if cs.observerLock.TryLock() {
				break
			}
		}
	}
	select {
	case <-ctx.Done():
	case <-cs.cli.done:
	default:
		return true
	}
	cs.observerLock.Unlock()
	return false
}

func (cs *defaultClientSession) recoverReceiveSettings(ctx context.Context, previous *telemetryRegistration) bool {
	if !cs.lockObserverForRecovery(ctx) {
		return false
	}
	// Invalidate only a stream that was already confirmed when Receive began.
	// A Receive racing registration shares the result of the in-flight Settings.
	if previous != nil && cs.registration == previous {
		cs.releaseLocked()
	}
	if cs.registration == nil {
		cs.registration = &telemetryRegistration{done: make(chan struct{})}
		cs.settingsPending = true
	}
	registration := cs.registration
	cs.observerLock.Unlock()

	select {
	case <-ctx.Done():
		return false
	case <-cs.cli.done:
		return false
	case <-registration.done:
		select {
		case <-ctx.Done():
			return false
		case <-cs.cli.done:
			return false
		default:
			return cs.confirmedRegistration.Load() == registration
		}
	}
}

func (cs *defaultClientSession) publish(ctx context.Context, common *v2.TelemetryCommand) error {
	cs.observerLock.Lock()
	defer cs.observerLock.Unlock()
	if cs.observer != nil {
		return cs.observer.Send(common)
	}
	if cs.settingsPending && common.GetSettings() == nil {
		// A reply can open the next stream before the receive loop retries.
		if err := cs.openObserverLocked(ctx, cs.cli.getSettingsCommand()); err != nil {
			return err
		}
		return cs.observer.Send(common)
	}
	return cs.openObserverLocked(ctx, common)
}

func (cs *defaultClientSession) reopenWithSettings() error {
	cs.observerLock.Lock()
	defer cs.observerLock.Unlock()
	if cs.observer != nil || !cs.settingsPending {
		return nil
	}
	select {
	case <-cs.cli.done:
		return nil
	default:
	}
	ctx := cs.cli.Sign(context.Background())
	return cs.openObserverLocked(ctx, cs.cli.getSettingsCommand())
}

// openObserverLocked starts a telemetry exchange under the exclusive observer lock.
func (cs *defaultClientSession) openObserverLocked(ctx context.Context, command *v2.TelemetryCommand) error {
	observer, err := cs.cli.clientManager.Telemetry(ctx, cs.endpoints, cs.timeout)
	if err != nil {
		return err
	}
	if err = observer.Send(command); err != nil {
		_ = observer.CloseSend()
		return err
	}
	cs.observer = observer
	if cs.registration == nil {
		cs.registration = &telemetryRegistration{done: make(chan struct{})}
	}
	cs.settingsPending = false
	return nil
}

type NewClientFunc func(*Config, ...ClientOption) (Client, error)

var _ = Client(&defaultClient{})

type defaultClient struct {
	log                           *zap.SugaredLogger
	config                        *Config
	opts                          clientOptions
	initTopics                    []string
	settings                      ClientSettings
	accessPoint                   *v2.Endpoints
	router                        sync.Map
	clientID                      string
	clientManager                 ClientManager
	done                          chan struct{}
	clientMeterProvider           ClientMeterProvider
	messageInterceptors           []MessageInterceptor
	messageInterceptorsLock       sync.RWMutex
	endpointsTelemetryClientTable map[string]*defaultClientSession
	endpointsTelemetryClientsLock sync.RWMutex
	on                            atomic.Bool
	inited                        atomic.Bool
	startUpError                  error
	startUpErrorLock              sync.Mutex
	sessionWG                     sync.WaitGroup
	clientImpl                    isClient
	ReceiveReconnect              bool
	notifyUnsubscribeLiteFunc     func(*v2.NotifyUnsubscribeLiteCommand)
}

var NewClient = func(config *Config, opts ...ClientOption) (Client, error) {
	endpoints, err := utils.ParseTarget(config.Endpoint)
	if err != nil {
		return nil, err
	}
	cli := &defaultClient{
		config:                        config,
		opts:                          defaultNSOptions,
		clientID:                      utils.GenClientID(),
		accessPoint:                   endpoints,
		messageInterceptors:           make([]MessageInterceptor, 0),
		endpointsTelemetryClientTable: make(map[string]*defaultClientSession),
		on:                            *atomic.NewBool(true),
		inited:                        *atomic.NewBool(false),
	}
	cli.log = sugarBaseLogger.With("client_id", cli.clientID)
	for _, opt := range opts {
		opt.apply(&cli.opts)
	}
	cli.done = make(chan struct{}, 1)
	cli.clientMeterProvider = NewDefaultClientMeterProvider(cli)
	return cli, nil
}

var NewClientConcrete = func(config *Config, opts ...ClientOption) (*defaultClient, error) {
	endpoints, err := utils.ParseTarget(config.Endpoint)
	if err != nil {
		return nil, err
	}
	cli := &defaultClient{
		config:                        config,
		opts:                          defaultNSOptions,
		clientID:                      utils.GenClientID(),
		accessPoint:                   endpoints,
		messageInterceptors:           make([]MessageInterceptor, 0),
		endpointsTelemetryClientTable: make(map[string]*defaultClientSession),
		on:                            *atomic.NewBool(true),
		clientManager:                 &MockClientManager{},
	}
	cli.log = sugarBaseLogger.With("client_id", cli.clientID)
	for _, opt := range opts {
		opt.apply(&cli.opts)
	}
	cli.done = make(chan struct{}, 1)
	cli.clientMeterProvider = NewDefaultClientMeterProvider(cli)
	return cli, nil
}

func (cli *defaultClient) GetClientID() string {
	return cli.clientID
}

func (cli *defaultClient) findDefaultClientSession(target string) *defaultClientSession {
	cli.endpointsTelemetryClientsLock.RLock()
	defer cli.endpointsTelemetryClientsLock.RUnlock()
	return cli.endpointsTelemetryClientTable[target]
}

func (cli *defaultClient) getDefaultClientSession(target string) (*defaultClientSession, error) {
	if tc := cli.findDefaultClientSession(target); tc != nil {
		return tc, nil
	}
	cli.endpointsTelemetryClientsLock.Lock()
	defer cli.endpointsTelemetryClientsLock.Unlock()
	if tc, ok := cli.endpointsTelemetryClientTable[target]; ok {
		return tc, nil
	}
	tc, err := NewDefaultClientSession(target, cli)
	if err != nil {
		return nil, err
	}
	cli.endpointsTelemetryClientTable[target] = tc
	return tc, err
}

func (cli *defaultClient) registerMessageInterceptor(messageInterceptor MessageInterceptor) {
	cli.messageInterceptorsLock.Lock()
	defer cli.messageInterceptorsLock.Unlock()
	cli.messageInterceptors = append(cli.messageInterceptors, messageInterceptor)
}

func (cli *defaultClient) doBefore(hookPoint MessageHookPoints, messageCommons []*MessageCommon) error {
	cli.messageInterceptorsLock.RLocker().Lock()
	defer cli.messageInterceptorsLock.RLocker().Unlock()

	for _, interceptor := range cli.messageInterceptors {
		err := interceptor.doBefore(hookPoint, messageCommons)
		if err != nil {
			cli.log.Errorf("exception raised while intercepting message, hookPoint=%v, err=%v", hookPoint, err)
		}
	}
	return nil
}

func (cli *defaultClient) doAfter(hookPoint MessageHookPoints, messageCommons []*MessageCommon, duration time.Duration, status MessageHookPointsStatus) error {
	cli.messageInterceptorsLock.RLocker().Lock()
	defer cli.messageInterceptorsLock.RLocker().Unlock()

	for _, interceptor := range cli.messageInterceptors {
		err := interceptor.doAfter(hookPoint, messageCommons, duration, status)
		if err != nil {
			cli.log.Errorf("exception raised while intercepting message, hookPoint=%v, err=%v", hookPoint, err)
		}
	}
	return nil
}

func (cli *defaultClient) getMessageQueues(ctx context.Context, topic string) ([]*v2.MessageQueue, error) {
	item, ok := cli.router.Load(topic)
	if ok {
		if ret, ok := item.([]*v2.MessageQueue); ok {
			return ret, nil
		}
	}
	route, err := cli.queryRoute(ctx, topic, cli.opts.timeout)
	if err != nil {
		return nil, err
	}

	// telemeter to all messageQueues
	endpointsSet := make(map[string]bool)
	for _, messageQueue := range route {
		target := utils.EndpointsToString(messageQueue.GetBroker().GetEndpoints())
		if _, ok := endpointsSet[target]; ok {
			continue
		}
		endpointsSet[target] = true
		if err = cli.mustSyncSettingsToTargert(target); err != nil {
			return nil, err
		}
	}

	cli.router.Store(topic, route)
	return route, nil
}

func (cli *defaultClient) queryRoute(ctx context.Context, topic string, duration time.Duration) ([]*v2.MessageQueue, error) {
	ctx = cli.Sign(ctx)
	response, err := cli.clientManager.QueryRoute(ctx, cli.accessPoint, cli.getQueryRouteRequest(topic), duration)
	if err != nil {
		return nil, err
	}
	if response.GetStatus().GetCode() != v2.Code_OK {
		return nil, &ErrRpcStatus{
			Code:    int32(response.Status.GetCode()),
			Message: response.GetStatus().GetMessage(),
		}
	}

	if len(response.GetMessageQueues()) == 0 {
		cli.log.Errorf("queryRoute result has no messageQueue, requestId=%s", utils.GetRequestID(ctx))
		return nil, errors.New("rocketmq: no available brokers")
	}
	return response.GetMessageQueues(), nil
}

func (cli *defaultClient) getQueryRouteRequest(topic string) *v2.QueryRouteRequest {
	return &v2.QueryRouteRequest{
		Topic: &v2.Resource{
			Name:              topic,
			ResourceNamespace: cli.config.NameSpace,
		},
		Endpoints: cli.accessPoint,
	}
}

func (cli *defaultClient) getTotalTargets() []string {
	endpoints := make([]string, 0)
	endpointsSet := make(map[string]bool)

	cli.router.Range(func(_, v interface{}) bool {
		messageQueues := v.([]*v2.MessageQueue)
		for _, messageQueue := range messageQueues {
			target := utils.EndpointsToString(messageQueue.GetBroker().GetEndpoints())
			if _, ok := endpointsSet[target]; ok {
				continue
			}
			endpointsSet[target] = true
			endpoints = append(endpoints, target)
		}
		return true
	})
	return endpoints
}

func (cli *defaultClient) getSettingsCommand() *v2.TelemetryCommand {
	if cli.settings == nil {
		return nil
	}
	settings := cli.settings.toProtobuf()
	return &v2.TelemetryCommand{
		Command: &v2.TelemetryCommand_Settings{
			Settings: settings,
		},
	}
}

func (cli *defaultClient) queryAssignments(ctx context.Context, topic string, group string, duration time.Duration) (*[]*v2.Assignment, error) {
	ctx = cli.Sign(ctx)
	response, err := cli.clientManager.QueryAssignments(ctx, cli.accessPoint, cli.getQueryAssignmentRequest(topic, group), duration)
	if err != nil {
		return nil, err
	}
	if response.GetStatus().GetCode() != v2.Code_OK {
		return nil, &ErrRpcStatus{
			Code:    int32(response.Status.GetCode()),
			Message: response.GetStatus().GetMessage(),
		}
	}
	ret := response.GetAssignments()
	return &ret, nil
}

func (cli *defaultClient) getQueryAssignmentRequest(topic string, group string) *v2.QueryAssignmentRequest {
	return &v2.QueryAssignmentRequest{
		Topic: &v2.Resource{
			Name:              topic,
			ResourceNamespace: cli.config.NameSpace,
		},
		Group: &v2.Resource{
			Name:              group,
			ResourceNamespace: cli.config.NameSpace,
		},
		Endpoints: cli.accessPoint,
	}
}

func (cli *defaultClient) doHeartbeat(target string, request *v2.HeartbeatRequest) error {
	ctx := cli.Sign(context.Background())
	endpoints, err := utils.ParseTarget(target)
	if err != nil {
		return fmt.Errorf("failed to send heartbeat, err=%v", err)
	}
	resp, err := cli.clientManager.HeartBeat(ctx, endpoints, request, cli.settings.GetRequestTimeout())
	if err != nil {
		return fmt.Errorf("failed to send heartbeat, endpoints=%v, err=%v, requestId=%s", endpoints, err, utils.GetRequestID(ctx))
	}
	if resp.Status.GetCode() != v2.Code_OK {
		cli.log.Errorf("failed to send heartbeat, code=%v, status message=[%s], endpoints=%v, requestId=%s", resp.Status.GetCode(), resp.Status.GetMessage(), endpoints, utils.GetRequestID(ctx))
		return &ErrRpcStatus{
			Code:    int32(resp.Status.GetCode()),
			Message: resp.GetStatus().GetMessage(),
		}
	}
	cli.log.Debugf("send heartbeat successfully, endpoints=%v", endpoints)
	switch p := cli.clientImpl.(type) {
	case *defaultProducer:
		if _, ok := p.isolated.LoadAndDelete(target); ok {
			cli.log.Infof("rejoin endpoints which is isolated before, endpoints=%v", endpoints)
		}
	default:
		// ignore
		break
	}
	return nil
}

func (cli *defaultClient) Heartbeat() {
	targets := cli.getTotalTargets()
	request := cli.clientImpl.wrapHeartbeatRequest()
	for _, target := range targets {
		if err := cli.doHeartbeat(target, request); err != nil {
			cli.log.Error(err)
		}
	}
}

func (cli *defaultClient) trySyncSettings() {
	cli.log.Info("start trySyncSettings")
	command := cli.getSettingsCommand()
	targets := cli.getTotalTargets()
	for _, target := range targets {
		cli.telemeter(target, command)
	}
}

func (cli *defaultClient) mustSyncSettingsToTargert(target string) error {
	command := cli.getSettingsCommand()
	return cli.telemeter(target, command)
}

func (cli *defaultClient) telemeter(target string, command *v2.TelemetryCommand) error {
	cs, err := cli.getDefaultClientSession(target)
	if err != nil {
		cli.log.Errorf("getDefaultClientSession %s failed, err=%v", target, err)
		return err
	}
	ctx := cli.Sign(context.Background())
	err = cs.publish(ctx, command)
	if err != nil {
		cli.log.Errorf("telemeter to %s failed, err=%v", target, err)
		return err
	}
	cli.log.Infof("telemeter to %s success", target)
	return nil
}

func (cli *defaultClient) newClientManager() *defaultClientManager {
	rpcOptions := append([]RpcClientOption(nil), cli.opts.rpcClientOptions...)
	rpcOptions = append(rpcOptions, WithRpcClientConnOption(cli.opts.connOptions...), WithRpcClientClientConnFunc(cli.opts.clientConnFunc))
	return NewDefaultClientManager(rpcOptions...)
}

func (cli *defaultClient) startUp() error { return cli.startUpContext(context.Background()) }

func (cli *defaultClient) startUpContext(ctx context.Context) error {
	cli.log.Infof("begin to start the rocketmq client")
	cm := cli.newClientManager()
	cm.startUp()
	cm.RegisterClient(cli)
	cli.clientManager = cm

	for _, topic := range cli.initTopics {
		_, err := cli.getMessageQueues(ctx, topic)
		if err != nil {
			return fmt.Errorf("failed to get topic route data result from remote during client startup, clientId=%s, topics=%v, err=%w", cli.clientID, cli.initTopics, err)
		}
	}
	f := func() {
		cli.router.Range(func(k, v interface{}) bool {
			topic := k.(string)
			newRoute, err := cli.queryRoute(context.TODO(), topic, cli.opts.timeout)
			if err != nil {
				cli.log.Errorf("scheduled queryRoute err=%v", err)
			}
			if newRoute == nil && v != nil {
				cli.log.Info("newRoute is nil, but oldRoute is not. do not update")
				return true
			}
			var oldRoute []*v2.MessageQueue
			if v != nil {
				oldRoute = v.([]*v2.MessageQueue)
			}
			if !routeEqual(oldRoute, newRoute) {
				cli.router.Store(k, newRoute)
				switch impl := cli.clientImpl.(type) {
				case *defaultProducer:
					existing, ok := impl.publishingRouteDataResultCache.Load(topic)
					if !ok {
						plb, err := NewPublishingLoadBalancer(newRoute)
						if err == nil {
							impl.publishingRouteDataResultCache.Store(topic, plb)
						}
					} else {
						impl.publishingRouteDataResultCache.Store(topic, existing.(PublishingLoadBalancer).CopyAndUpdate(newRoute))
					}
				case *defaultSimpleConsumer:
					existing, ok := impl.subTopicRouteDataResultCache.Load(topic)
					if !ok {
						slb, err := NewSubscriptionLoadBalancer(newRoute)
						if err == nil {
							impl.subTopicRouteDataResultCache.Store(topic, slb)
						}
					} else {
						impl.subTopicRouteDataResultCache.Store(topic, existing.(SubscriptionLoadBalancer).CopyAndUpdate(newRoute))
					}
				}
			}
			return true
		})
	}
	cm.startLoop(time.Second*30, time.Second*30, f)

	// Initial settings must not outlive startup or its configured budget.
	initialDeadline := time.NewTimer(cli.opts.timeout)
	defer initialDeadline.Stop()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for !cli.inited.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-cli.done:
			return fmt.Errorf("client closed during startup")
		case <-initialDeadline.C:
			return fmt.Errorf("initial settings deadline exceeded")
		case <-poll.C:
		}
		cli.startUpErrorLock.Lock()
		startupErr := cli.startUpError
		cli.startUpErrorLock.Unlock()
		if startupErr != nil {
			return startupErr
		}
	}
	sugarBaseLogger.Infoln("sync settings finished")
	return nil
}

func routeEqual(old, new []*v2.MessageQueue) bool {
	if len(old) != len(new) {
		return false
	}
	for i := 0; i < len(old); i++ {
		if !proto.Equal(old[i], new[i]) {
			return false
		}
	}
	return true
}

func (cli *defaultClient) notifyClientTermination(ctx context.Context) {
	ctx = cli.Sign(ctx)
	request := &v2.NotifyClientTerminationRequest{
		Group: &v2.Resource{
			ResourceNamespace: cli.config.NameSpace,
			Name:              cli.config.ConsumerGroup,
		},
	}
	targets := cli.getTotalTargets()
	for _, target := range targets {
		endpoints, _ := utils.ParseTarget(target)
		if endpoints == nil {
			continue
		}
		cli.log.Infof("start notifyClientTermination, endpoints=%s", utils.EndpointsToString(endpoints))
		_, err := cli.clientManager.NotifyClientTermination(ctx, endpoints, request, cli.opts.timeout)
		if err != nil {
			cli.log.Errorf("failed to notify client termination, endpoints=%s, error=%v", utils.EndpointsToString(endpoints), err)
		}
	}
}

func (cli *defaultClient) GracefulStop() error { return cli.gracefulStopContext(context.Background()) }

func (cli *defaultClient) gracefulStopContext(ctx context.Context) error {
	if !cli.on.CAS(true, false) {
		return fmt.Errorf("client has been closed")
	}
	cli.notifyClientTermination(ctx)
	if cli.clientManager != nil {
		cli.clientManager.UnRegisterClient(cli)
	}
	close(cli.done)
	if manager, ok := cli.clientManager.(*defaultClientManager); ok {
		manager.shutdown()
	}
	cli.sessionWG.Wait()
	cli.clientMeterProvider.Reset(&v2.Metric{
		On: false,
	})
	return nil
}

func (cli *defaultClient) isRunning() bool {
	return cli.on.Load()
}

func (cli *defaultClient) Sign(ctx context.Context) context.Context {
	now := time.Now().Format("20060102T150405Z")
	if cli.config.Credentials == nil {
		// if no credentials, do not sign
		return metadata.AppendToOutgoingContext(ctx,
			innerMD.LanguageKey,
			innerMD.LanguageValue,
			innerMD.ProtocolKey,
			innerMD.ProtocolValue,
			innerMD.RequestID,
			uuid.New().String(),
			innerMD.VersionKey,
			innerMD.VersionValue,
			innerMD.ClintID,
			cli.clientID,
			innerMD.NameSpace,
			cli.config.NameSpace,
			innerMD.DateTime,
			now,
		)
	}
	return metadata.AppendToOutgoingContext(ctx,
		innerMD.LanguageKey,
		innerMD.LanguageValue,
		innerMD.ProtocolKey,
		innerMD.ProtocolValue,
		innerMD.RequestID,
		uuid.New().String(),
		innerMD.VersionKey,
		innerMD.VersionValue,
		innerMD.ClintID,
		cli.clientID,
		innerMD.NameSpace,
		cli.config.NameSpace,
		innerMD.DateTime,
		now,
		innerMD.Authorization,
		fmt.Sprintf("%s %s=%s/%s/%s, %s=%s, %s=%s",
			innerMD.EncryptHeader,
			innerMD.Credential,
			cli.config.Credentials.AccessKey,
			"",
			innerMD.Rocketmq,
			innerMD.SignedHeaders,
			innerMD.DateTime,
			innerMD.Signature,
			func() string {
				h := hmac.New(sha1.New, []byte(cli.config.Credentials.AccessSecret))
				h.Write([]byte(now))
				return hex.EncodeToString(h.Sum(nil))
			}(),
		),
	)
}

func (cli *defaultClient) onSettingsCommand(endpoints *v2.Endpoints, settings *v2.Settings) error {
	cli.log.Debugf("receive settings from remote, endpoints=%v", endpoints)
	metric := settings.GetMetric()
	if metric != nil {
		cli.clientMeterProvider.Reset(metric)
	}
	err := cli.settings.applySettingsCommand(settings)
	cli.inited.Store(true)
	return err
}

func (cli *defaultClient) onRecoverOrphanedTransactionCommand(endpoints *v2.Endpoints, command *v2.RecoverOrphanedTransactionCommand) {
	if p, ok := cli.clientImpl.(*defaultProducer); ok {
		if err := p.onRecoverOrphanedTransactionCommand(endpoints, command); err != nil {
			cli.log.Errorf("onRecoverOrphanedTransactionCommand err=%w", err)
		}
	} else {
		cli.log.Infof("ignore orphaned transaction recovery command from remote, which is not expected, command=%v", command)
	}
}

func (cli *defaultClient) onVerifyMessageCommand(endpoints *v2.Endpoints, command *v2.VerifyMessageCommand) {
	nonce := command.GetNonce()
	status := &v2.Status{
		Code: v2.Code_NOT_IMPLEMENTED,
	}
	verifyMessageResult := &v2.VerifyMessageResult{
		Nonce: nonce,
	}
	req := &v2.TelemetryCommand{
		Status: status,
		Command: &v2.TelemetryCommand_VerifyMessageResult{
			VerifyMessageResult: verifyMessageResult,
		},
	}
	for _, address := range endpoints.GetAddresses() {
		target := utils.ParseAddress(address)
		cli.telemeter(target, req)
	}
}

func (cli *defaultClient) onNotifyUnsubscribeLiteCommand(endpoints *v2.Endpoints, command *v2.NotifyUnsubscribeLiteCommand) {
	cli.notifyUnsubscribeLiteFunc(command)
}

func (cli *defaultClient) onPrintThreadStackTraceCommand(endpoints *v2.Endpoints, command *v2.PrintThreadStackTraceCommand) {
	nonce := command.GetNonce()
	go func(nonce string) {
		// TODO get stack
		stackTrace := utils.DumpStacks()
		status := &v2.Status{
			Code: v2.Code_OK,
		}
		threadStackTrace := &v2.ThreadStackTrace{
			Nonce:            nonce,
			ThreadStackTrace: &stackTrace,
		}
		req := &v2.TelemetryCommand{
			Status: status,
			Command: &v2.TelemetryCommand_ThreadStackTrace{
				ThreadStackTrace: threadStackTrace,
			},
		}
		for _, address := range endpoints.GetAddresses() {
			target := utils.ParseAddress(address)
			cli.telemeter(target, req)
		}
	}(nonce)
}
func (cli *defaultClient) onReconnectEndpointsCommand(endpoints *v2.Endpoints, command *v2.ReconnectEndpointsCommand) {
	cli.ReceiveReconnect = true
}
