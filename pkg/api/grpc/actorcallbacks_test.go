/*
Copyright 2026 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package grpc

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/dapr/dapr/pkg/actors"
	"github.com/dapr/dapr/pkg/actors/callbackstream"
	"github.com/dapr/dapr/pkg/actors/hostconfig"
	"github.com/dapr/dapr/pkg/api/universal"
	httpMiddlewareLoader "github.com/dapr/dapr/pkg/components/middleware/http"
	"github.com/dapr/dapr/pkg/config"
	protocolconfig "github.com/dapr/dapr/pkg/config/protocol"
	"github.com/dapr/dapr/pkg/modes"
	runtimev1pb "github.com/dapr/dapr/pkg/proto/runtime/v1"
	runtimechannels "github.com/dapr/dapr/pkg/runtime/channels"
	"github.com/dapr/dapr/pkg/runtime/compstore"
	"github.com/dapr/dapr/pkg/runtime/meta"
	"github.com/dapr/dapr/pkg/runtime/registry"
)

func TestApplicationConfigHasEntities(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		cfg  *config.ApplicationConfig
		want bool
	}{
		"empty config allows callback stream": {
			cfg:  &config.ApplicationConfig{},
			want: false,
		},
		"top level entities reject callback stream": {
			cfg:  &config.ApplicationConfig{Entities: []string{"OrderActor"}},
			want: true,
		},
		"entity config entities reject callback stream": {
			cfg: &config.ApplicationConfig{EntityConfigs: []config.EntityConfig{{
				Entities: []string{"OrderActor"},
			}}},
			want: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, applicationConfigHasEntities(tt.cfg))
		})
	}
}

// callbackLifecycleActors keeps the test focused on the stream lifecycle. The
// embedded interface supplies the unrelated actor APIs; these two methods are
// the lifecycle boundary owned by SubscribeActorEventsAlpha1.
type callbackLifecycleActors struct {
	actors.Interface
	registerCount   atomic.Int32
	unregisterCount atomic.Int32
}

func (a *callbackLifecycleActors) RegisterHosted(context.Context, hostconfig.Config) error {
	a.registerCount.Add(1)
	return nil
}

func (a *callbackLifecycleActors) UnRegisterHosted(context.Context, ...string) error {
	a.unregisterCount.Add(1)
	return nil
}

type callbackLifecycleStream struct {
	ctx   context.Context
	first *runtimev1pb.SubscribeActorEventsRequestAlpha1
	sent  chan *runtimev1pb.SubscribeActorEventsResponseAlpha1
}

func (s *callbackLifecycleStream) Send(msg *runtimev1pb.SubscribeActorEventsResponseAlpha1) error {
	s.sent <- msg
	return nil
}

func (s *callbackLifecycleStream) Recv() (*runtimev1pb.SubscribeActorEventsRequestAlpha1, error) {
	if s.first != nil {
		msg := s.first
		s.first = nil
		return msg, nil
	}
	<-s.ctx.Done()
	return nil, io.EOF
}

func (s *callbackLifecycleStream) SetHeader(metadata.MD) error  { return nil }
func (s *callbackLifecycleStream) SendHeader(metadata.MD) error { return nil }
func (s *callbackLifecycleStream) SetTrailer(metadata.MD)       {}
func (s *callbackLifecycleStream) Context() context.Context     { return s.ctx }
func (s *callbackLifecycleStream) SendMsg(any) error            { return nil }
func (s *callbackLifecycleStream) RecvMsg(any) error            { return io.EOF }

func newCallbackChannels(t *testing.T, mgr *callbackstream.Manager, appPort int, protocol protocolconfig.Protocol) *runtimechannels.Channels {
	t.Helper()
	reg := registry.New(registry.NewOptions().WithHTTPMiddlewares(httpMiddlewareLoader.NewRegistry()))
	ch := runtimechannels.New(runtimechannels.Options{
		Registry:       reg,
		ComponentStore: compstore.New(),
		Meta:           meta.New(meta.Options{Mode: modes.StandaloneMode}),
		GlobalConfig:   &config.Configuration{},
		AppMiddleware:  func(next http.Handler) http.Handler { return next },
		AppConnectionConfig: config.AppConnectionConfig{
			ChannelAddress: "127.0.0.1",
			Port:           appPort,
			Protocol:       protocol,
		},
		ActorCallbackStream: mgr,
	})
	if appPort > 0 {
		require.NoError(t, ch.Refresh())
	}
	return ch
}

func TestActorCallbackStream_HTTPConfigToRuntimeLifecycle(t *testing.T) {
	t.Parallel()

	for name, status := range map[string]int{
		"missing config permits stream": http.StatusNotFound,
		"server failure blocks stream":  http.StatusInternalServerError,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
			}))
			defer server.Close()

			mgr := callbackstream.NewManager()
			ch := newCallbackChannels(t, mgr, server.Listener.Addr().(*net.TCPAddr).Port, protocolconfig.HTTPProtocol)
			a := &api{
				Universal: universal.New(universal.Options{AppID: "app-1"}),
				channels:  ch,
			}
			got := a.actorCallbackStream(t.Context())
			if status == http.StatusNotFound {
				require.Same(t, mgr, got)
			} else {
				require.Nil(t, got)
			}
		})
	}
}

func TestSubscribeActorEventsLifecycleRegistersExactlyOnce(t *testing.T) {
	var configRequests atomic.Int32
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/dapr/config" {
			configRequests.Add(1)
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(app.Close)
	appPort := app.Listener.Addr().(*net.TCPAddr).Port

	mgr := callbackstream.NewManager()
	managerCtx, managerCancel := context.WithCancel(t.Context())
	managerDone := make(chan struct{})
	go func() {
		defer close(managerDone)
		_ = mgr.Run(managerCtx)
	}()
	t.Cleanup(func() {
		managerCancel()
		<-managerDone
	})

	actorsRuntime := &callbackLifecycleActors{}
	// Use a real HTTP app channel so SubscribeActorEventsAlpha1 exercises the
	// production actorCallbackStream -> GetAppConfig -> callback-manager path.
	ch := newCallbackChannels(t, mgr, appPort, protocolconfig.HTTPProtocol)
	a := NewAPI(APIOpts{
		Universal: universal.New(universal.Options{AppID: "app-1", Actors: actorsRuntime}),
		Channels:  ch,
	}).(*api)

	streamCtx, cancelStream := context.WithCancel(t.Context())
	stream := &callbackLifecycleStream{
		ctx: streamCtx,
		first: &runtimev1pb.SubscribeActorEventsRequestAlpha1{
			RequestType: &runtimev1pb.SubscribeActorEventsRequestAlpha1_InitialRequest{
				InitialRequest: &runtimev1pb.SubscribeActorEventsRequestInitialAlpha1{
					Entities: []string{"OrderActor"},
				},
			},
		},
		sent: make(chan *runtimev1pb.SubscribeActorEventsResponseAlpha1, 1),
	}
	errCh := make(chan error, 1)
	go func() { errCh <- a.SubscribeActorEventsAlpha1(stream) }()

	select {
	case ack := <-stream.sent:
		require.NotNil(t, ack.GetInitialResponse())
	case <-time.After(time.Second):
		t.Fatal("callback stream registration acknowledgement not sent")
	}
	require.Eventually(t, func() bool { return configRequests.Load() > 0 }, time.Second, 10*time.Millisecond,
		"stream registration must query the HTTP app config endpoint")
	require.Eventually(t, mgr.HasConnection, time.Second, 10*time.Millisecond)
	require.EqualValues(t, 1, actorsRuntime.registerCount.Load(), "stream must register hosted actors once")
	require.Equal(t, []string{"OrderActor"}, mgr.CurrentConfig().Entities)

	cancelStream()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("callback stream did not shut down")
	}
	require.Eventually(t, func() bool { return !mgr.HasConnection() }, time.Second, 10*time.Millisecond)
	require.EqualValues(t, 1, actorsRuntime.unregisterCount.Load(), "stream teardown must unregister hosted actors once")
}
