/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package cluster

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/apache/kvrocks/tests/gocase/util"
)

var clusterHealthFields = []string{
	"status",
	"workers_total",
	"workers_healthy",
	"workers_stalled",
	"max_worker_heartbeat_lag_ms",
	"oldest_inflight_cmd_ms",
	"cluster_current_epoch",
	"loading",
	"rocksdb_write_stopped",
	"rocksdb_delayed_write_rate",
}

type clusterHealth struct {
	status string
	values map[string]int64
}

func parseClusterHealth(t *testing.T, reply string) clusterHealth {
	lines := strings.Split(strings.TrimSuffix(reply, "\r\n"), "\r\n")
	require.Len(t, lines, len(clusterHealthFields), reply)

	health := clusterHealth{values: map[string]int64{}}
	for i, line := range lines {
		kv := strings.SplitN(line, ":", 2)
		require.Len(t, kv, 2, line)
		require.Equal(t, clusterHealthFields[i], kv[0])
		if kv[0] == "status" {
			require.Contains(t, []string{"ok", "degraded", "stalled"}, kv[1])
			health.status = kv[1]
			continue
		}
		v, err := strconv.ParseInt(kv[1], 10, 64)
		require.NoError(t, err, line)
		health.values[kv[0]] = v
	}
	for _, field := range []string{"loading", "rocksdb_write_stopped"} {
		require.Contains(t, []int64{0, 1}, health.values[field])
	}
	return health
}

func getClusterHealth(t *testing.T, ctx context.Context, rdb *redis.Client) clusterHealth {
	reply, err := rdb.Do(ctx, "CLUSTERX", "HEALTH").Text()
	require.NoError(t, err)
	return parseClusterHealth(t, reply)
}

// readBulkString reads a bulk string reply from a raw connection. The probes use raw
// connections because go-redis sends HELLO when connecting, and HELLO takes the
// works concurrency lock and is subject to CLIENT PAUSE.
func readBulkString(c *util.TCPClient) (string, error) {
	header, err := c.ReadLine()
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(header, "$") {
		return "", fmt.Errorf("unexpected reply: %s", header)
	}
	n, err := strconv.Atoi(header[1:])
	if err != nil {
		return "", err
	}
	var sb strings.Builder
	for sb.Len() < n {
		line, err := c.ReadLine()
		if err != nil {
			return "", err
		}
		sb.WriteString(line + "\r\n")
	}
	return sb.String(), nil
}

func probeClusterHealth(srv *util.KvrocksServer) (string, error) {
	c := srv.NewTCPClient()
	defer func() { _ = c.Close() }()
	if err := c.WriteArgs("CLUSTERX", "HEALTH"); err != nil {
		return "", err
	}
	return readBulkString(c)
}

// probeClusterHealthFastest sends CLUSTERX HEALTH on several new connections and
// returns the first reply. DEBUG SLEEP holds the exclusive lock and blocks the event
// loop of its worker. A new connection may land on that worker, in which case it can't
// be served until DEBUG SLEEP finishes, so callers expect at least one probe to answer
// quickly rather than all of them.
func probeClusterHealthFastest(t *testing.T, srv *util.KvrocksServer) (time.Duration, clusterHealth) {
	type result struct {
		latency time.Duration
		reply   string
		err     error
	}
	const probes = 8
	// Buffered, so probes stuck on the sleeping worker can finish in the background.
	results := make(chan result, probes)
	for i := 0; i < probes; i++ {
		go func() {
			probeStart := time.Now()
			reply, err := probeClusterHealth(srv)
			results <- result{time.Since(probeStart), reply, err}
		}()
	}
	first := <-results
	require.NoError(t, first.err)
	return first.latency, parseClusterHealth(t, first.reply)
}

func clusterInfoEpoch(t *testing.T, ctx context.Context, rdb *redis.Client) int64 {
	info, err := rdb.ClusterInfo(ctx).Result()
	require.NoError(t, err)
	for _, line := range strings.Split(info, "\r\n") {
		if v, ok := strings.CutPrefix(line, "cluster_current_epoch:"); ok {
			epoch, err := strconv.ParseInt(v, 10, 64)
			require.NoError(t, err)
			return epoch
		}
	}
	require.Fail(t, "cluster_current_epoch not found in CLUSTER INFO")
	return 0
}

func TestClusterXHealth(t *testing.T) {
	t.Parallel()
	srv := util.StartServer(t, map[string]string{"cluster-enabled": "yes", "workers": "4"})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("reply format and cluster epoch", func(t *testing.T) {
		health := getClusterHealth(t, ctx, rdb)
		require.Equal(t, "ok", health.status)
		require.EqualValues(t, 4, health.values["workers_total"])
		require.EqualValues(t, 4, health.values["workers_healthy"])
		require.EqualValues(t, 0, health.values["workers_stalled"])
		require.EqualValues(t, 0, health.values["loading"])
		require.EqualValues(t, 0, health.values["rocksdb_write_stopped"])
		require.EqualValues(t, 0, health.values["rocksdb_delayed_write_rate"])
		// The cluster isn't initialized yet, so CLUSTER INFO fails
		require.EqualValues(t, -1, health.values["cluster_current_epoch"])

		nodeID := "07c37dfeb235213a872192d90877d0cd55635b91"
		require.NoError(t, rdb.Do(ctx, "CLUSTERX", "SETNODEID", nodeID).Err())
		clusterNodes := fmt.Sprintf("%s %s %d master - 0-16383", nodeID, srv.Host(), srv.Port())
		for _, version := range []int64{1, 2} {
			require.NoError(t, rdb.Do(ctx, "CLUSTERX", "SETNODES", clusterNodes, version).Err())
			health = getClusterHealth(t, ctx, rdb)
			require.Equal(t, version, health.values["cluster_current_epoch"])
			require.Equal(t, clusterInfoEpoch(t, ctx, rdb), health.values["cluster_current_epoch"])
		}

		require.ErrorContains(t, rdb.Do(ctx, "CLUSTERX", "HEALTH", "extra").Err(), "CLUSTERX command")
	})

	t.Run("responds while an exclusive command is running", func(t *testing.T) {
		sleeper := srv.NewClient()
		defer func() { require.NoError(t, sleeper.Close()) }()

		const sleepSeconds = 3
		start := time.Now()
		sleepDone := make(chan error, 1)
		go func() { sleepDone <- sleeper.Do(ctx, "DEBUG", "SLEEP", sleepSeconds).Err() }()
		time.Sleep(200 * time.Millisecond)

		latency, _ := probeClusterHealthFastest(t, srv)
		require.Less(t, latency, 500*time.Millisecond)

		time.Sleep(time.Until(start.Add(1500 * time.Millisecond)))
		latency, health := probeClusterHealthFastest(t, srv)
		require.Less(t, latency, 500*time.Millisecond)
		require.GreaterOrEqual(t, health.values["workers_stalled"], int64(1))
		require.Contains(t, []string{"degraded", "stalled"}, health.status)
		require.GreaterOrEqual(t, health.values["max_worker_heartbeat_lag_ms"], int64(1000))
		require.GreaterOrEqual(t, health.values["oldest_inflight_cmd_ms"], int64(1000))

		require.NoError(t, <-sleepDone)
		require.Eventually(t, func() bool {
			health := getClusterHealth(t, ctx, rdb)
			return health.status == "ok" && health.values["workers_stalled"] == 0 &&
				health.values["oldest_inflight_cmd_ms"] == 0
		}, 5*time.Second, 100*time.Millisecond)
	})

	t.Run("uses the stall threshold set with CONFIG SET", func(t *testing.T) {
		require.NoError(t, rdb.ConfigSet(ctx, "health-worker-stall-threshold-ms", "60000").Err())
		defer func() { require.NoError(t, rdb.ConfigSet(ctx, "health-worker-stall-threshold-ms", "1000").Err()) }()

		sleeper := srv.NewClient()
		defer func() { require.NoError(t, sleeper.Close()) }()
		start := time.Now()
		sleepDone := make(chan error, 1)
		go func() { sleepDone <- sleeper.Do(ctx, "DEBUG", "SLEEP", 2).Err() }()

		time.Sleep(time.Until(start.Add(1500 * time.Millisecond)))
		latency, health := probeClusterHealthFastest(t, srv)
		require.Less(t, latency, 500*time.Millisecond)
		require.GreaterOrEqual(t, health.values["max_worker_heartbeat_lag_ms"], int64(1000))
		require.Zero(t, health.values["workers_stalled"])
		require.NoError(t, <-sleepDone)
	})

	t.Run("is not held by CLIENT PAUSE WRITE", func(t *testing.T) {
		// kvrocks-controller pauses writes during a manual failover; the probe must keep answering.
		pauser := srv.NewClient()
		defer func() { require.NoError(t, pauser.Close()) }()
		require.NoError(t, pauser.Do(ctx, "CLIENT", "PAUSE", 60000, "WRITE").Err())
		defer func() { require.NoError(t, pauser.Do(ctx, "CLIENT", "UNPAUSE").Err()) }()

		start := time.Now()
		reply, err := probeClusterHealth(srv)
		require.NoError(t, err)
		parseClusterHealth(t, reply)
		require.Less(t, time.Since(start), time.Second)
	})

	t.Run("is held by CLIENT PAUSE ALL until unpaused", func(t *testing.T) {
		pauser := srv.NewClient()
		defer func() { require.NoError(t, pauser.Close()) }()
		require.NoError(t, pauser.Do(ctx, "CLIENT", "PAUSE", 60000, "ALL").Err())
		unpaused := false
		defer func() {
			if !unpaused {
				require.NoError(t, pauser.Do(ctx, "CLIENT", "UNPAUSE").Err())
			}
		}()

		type probeResult struct {
			reply string
			err   error
		}
		done := make(chan probeResult, 1)
		go func() {
			reply, err := probeClusterHealth(srv)
			done <- probeResult{reply, err}
		}()

		select {
		case res := <-done:
			require.Failf(t, "CLUSTERX HEALTH answered during CLIENT PAUSE ALL", "reply: %q, err: %v", res.reply, res.err)
		case <-time.After(time.Second):
		}

		require.NoError(t, pauser.Do(ctx, "CLIENT", "UNPAUSE").Err())
		unpaused = true
		select {
		case res := <-done:
			require.NoError(t, res.err)
			parseClusterHealth(t, res.reply)
		case <-time.After(5 * time.Second):
			require.Fail(t, "CLUSTERX HEALTH didn't answer after CLIENT UNPAUSE")
		}
	})
}

func TestClusterXHealthAuth(t *testing.T) {
	t.Parallel()
	password := "pwd"
	srv := util.StartServer(t, map[string]string{"cluster-enabled": "yes", "requirepass": password})
	defer srv.Close()

	ctx := context.Background()

	t.Run("requires authentication", func(t *testing.T) {
		rdb := srv.NewClient()
		defer func() { require.NoError(t, rdb.Close()) }()
		require.ErrorContains(t, rdb.Do(ctx, "CLUSTERX", "HEALTH").Err(), "NOAUTH")
	})

	t.Run("works with the admin password", func(t *testing.T) {
		rdb := srv.NewClientWithOption(&redis.Options{Password: password})
		defer func() { require.NoError(t, rdb.Close()) }()
		getClusterHealth(t, ctx, rdb)
	})
}

func TestClusterXHealthWithoutCluster(t *testing.T) {
	t.Parallel()
	// Namespaces can't be used in cluster mode, so the namespace token is checked
	// without cluster mode: the admin permission check comes before the cluster
	// mode check, so it still shows that a namespace token isn't accepted.
	password := "pwd"
	srv := util.StartServer(t, map[string]string{"requirepass": password})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClientWithOption(&redis.Options{Password: password})
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("cluster mode is not enabled", func(t *testing.T) {
		require.ErrorContains(t, rdb.Do(ctx, "CLUSTERX", "HEALTH").Err(), "Cluster mode is not enabled")
	})

	t.Run("namespace token is not accepted", func(t *testing.T) {
		require.NoError(t, rdb.ConfigSet(ctx, "repl-namespace-enabled", "yes").Err())
		require.NoError(t, rdb.Do(ctx, "NAMESPACE", "ADD", "ns1", "token1").Err())

		nsClient := srv.NewClientWithOption(&redis.Options{Password: "token1"})
		defer func() { require.NoError(t, nsClient.Close()) }()
		require.ErrorContains(t, nsClient.Do(ctx, "CLUSTERX", "HEALTH").Err(), "admin permission")
	})
}

func TestClusterXHealthOnStaleReplica(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	master := util.StartServer(t, map[string]string{"cluster-enabled": "yes"})
	masterClosed := false
	defer func() {
		if !masterClosed {
			master.Close()
		}
	}()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()
	masterID := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx01"
	require.NoError(t, masterClient.Do(ctx, "clusterx", "SETNODEID", masterID).Err())

	replica := util.StartServer(t, map[string]string{"cluster-enabled": "yes", "slave-serve-stale-data": "no"})
	defer replica.Close()
	replicaClient := replica.NewClientWithOption(&redis.Options{PoolSize: 1})
	defer func() { require.NoError(t, replicaClient.Close()) }()
	replicaID := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx02"
	require.NoError(t, replicaClient.Do(ctx, "clusterx", "SETNODEID", replicaID).Err())

	clusterNodes := fmt.Sprintf("%s %s %d master - 0-16383\n", masterID, master.Host(), master.Port())
	clusterNodes += fmt.Sprintf("%s %s %d slave %s", replicaID, replica.Host(), replica.Port(), masterID)
	require.NoError(t, masterClient.Do(ctx, "clusterx", "SETNODES", clusterNodes, "1").Err())
	require.NoError(t, replicaClient.Do(ctx, "clusterx", "SETNODES", clusterNodes, "1").Err())

	require.Eventually(t, func() bool {
		return util.FindInfoEntry(replicaClient, "master_link_status") == "up"
	}, 10*time.Second, 100*time.Millisecond)
	require.NoError(t, replicaClient.ClusterInfo(ctx).Err())

	master.Close()
	masterClosed = true

	t.Run("CLUSTER INFO is refused while the master link is down", func(t *testing.T) {
		require.Eventually(t, func() bool {
			err := replicaClient.ClusterInfo(ctx).Err()
			return err != nil && strings.HasPrefix(err.Error(), "MASTERDOWN")
		}, 10*time.Second, 100*time.Millisecond)
		require.Equal(t, "down", util.FindInfoEntry(replicaClient, "master_link_status"))
	})

	t.Run("CLUSTERX HEALTH still answers while the master link is down", func(t *testing.T) {
		reply, err := probeClusterHealth(replica)
		require.NoError(t, err)
		health := parseClusterHealth(t, reply)
		require.EqualValues(t, 1, health.values["cluster_current_epoch"])

		reply, err = replicaClient.Do(ctx, "CLUSTERX", "HEALTH").Text()
		require.NoError(t, err)
		require.Contains(t, reply, "cluster_current_epoch:1\r\n")
	})
}
