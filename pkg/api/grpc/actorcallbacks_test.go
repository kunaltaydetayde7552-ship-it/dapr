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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dapr/dapr/pkg/config"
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
