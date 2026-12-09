// Copyright 2026 LiveKit, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegistrarHTTPAuthConfig(t *testing.T) {
	conf := func() *RegistrarConfig {
		r := &RegistrarConfig{Enabled: true, Domain: "meet.example.local"}
		r.Auth.Mode = RegistrarAuthHTTP
		return r
	}

	t.Setenv(RegistrarTokenEnv, "")
	r := conf()
	assert.ErrorContains(t, r.applyDefaults(), RegistrarTokenEnv, "a token is required")

	r = conf()
	r.Auth.Token = "from-yaml"
	require.NoError(t, r.applyDefaults())
	assert.Equal(t, DefaultRegistrarAuthURL, r.Auth.URL)
	assert.Equal(t, 10*time.Minute, r.Auth.StaleTTL)
	assert.Equal(t, 3*time.Second, r.Auth.Timeout)
	assert.Equal(t, "from-yaml", r.Auth.Token)

	t.Setenv(RegistrarTokenEnv, "from-env")
	r = conf()
	r.Auth.Token = "from-yaml"
	r.Auth.StaleTTL = -1
	require.NoError(t, r.applyDefaults())
	assert.Equal(t, "from-env", r.Auth.Token, "the environment wins")
	assert.Negative(t, r.Auth.StaleTTL, "negative: never use a kept answer")

	r = conf()
	r.Auth.URL = "127.0.0.1:8000/lookup"
	assert.ErrorContains(t, r.applyDefaults(), "not an http(s) URL")
}
