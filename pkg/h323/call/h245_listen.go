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
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
)

// PortRange is an inclusive range of TCP ports. The zero value means any port the system picks.
type PortRange struct {
	Start, End int
}

// listenH245Range listens on host at a free port of r, starting at a random one so concurrent calls
// rarely collide; any port when r is empty.
func listenH245Range(host string, r PortRange) (net.Listener, error) {
	if r.Start <= 0 {
		return net.Listen("tcp", net.JoinHostPort(host, "0"))
	}
	end := r.End
	if end < r.Start {
		end = r.Start
	}
	n := end - r.Start + 1
	first := rand.IntN(n)
	var lastErr error
	for i := 0; i < n; i++ {
		port := r.Start + (first+i)%n
		ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err == nil {
			return ln, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("no free H.245 port in %d-%d: %w", r.Start, end, lastErr)
}
