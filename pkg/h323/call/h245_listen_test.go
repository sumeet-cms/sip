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

package call

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestListenH245Range(t *testing.T) {
	// Any port.
	ln, err := listenH245Range("127.0.0.1", PortRange{})
	require.NoError(t, err)
	require.NoError(t, ln.Close())

	// Find two free adjacent-ish ports, occupy the first: the second is used.
	a, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer a.Close()
	pa := a.Addr().(*net.TCPAddr).Port
	r := PortRange{Start: pa, End: pa + 1}
	for range 10 {
		ln, err := listenH245Range("127.0.0.1", r)
		if err != nil {
			t.Skipf("port %d is busy: %v", pa+1, err)
		}
		require.Equal(t, pa+1, ln.Addr().(*net.TCPAddr).Port, "the busy port is skipped")
		require.NoError(t, ln.Close())
	}

	// All busy.
	_, err = listenH245Range("127.0.0.1", PortRange{Start: pa, End: pa})
	require.Error(t, err)
}
