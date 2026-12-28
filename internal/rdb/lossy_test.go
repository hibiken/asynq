// Copyright 2020 Kentaro Hibino. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package rdb

import (
	"strings"
	"testing"

	h "github.com/hibiken/asynq/internal/testutil"
	"github.com/redis/go-redis/v9"
)

// maxAttempts is how often go-redis sends a command by default.
const maxAttempts = 4

// setupLossy returns an RDB whose replies can get lost, with the given scripts loaded.
func setupLossy(tb testing.TB, scripts ...*redis.Script) (*RDB, *h.LossyDialer) {
	tb.Helper()
	setup(tb).Close()
	dialer := new(h.LossyDialer)
	var client redis.UniversalClient
	if useRedisCluster {
		client = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:  strings.Split(redisClusterAddrs, ","),
			Dialer: dialer.Dial,
			// Same number of attempts as the single node client.
			MaxRedirects: maxAttempts - 1,
		})
	} else {
		client = redis.NewClient(&redis.Options{Addr: redisAddr, DB: redisDB, Dialer: dialer.Dial})
	}
	r := NewRDB(client)
	tb.Cleanup(func() { r.Close() })
	for _, s := range scripts {
		if err := s.Load(tb.Context(), client).Err(); err != nil {
			tb.Fatal(err)
		}
	}
	return r, dialer
}
