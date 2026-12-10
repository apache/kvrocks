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

package limits

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func infoInt(t *testing.T, rdb *redis.Client, key, section string) int {
	v, err := strconv.Atoi(util.FindInfoEntry(rdb, key, section))
	require.NoError(t, err)
	return v
}

func infoClientsInt(t *testing.T, rdb *redis.Client, key string) int {
	return infoInt(t, rdb, key, "clients")
}

// connectAndPing opens a raw connection and returns it with the reply to PING.
func connectAndPing(t *testing.T, srv *util.KvrocksServer) (*util.TCPClient, string) {
	c := srv.NewTCPClient()
	require.NoError(t, c.WriteArgs("PING"))
	r, err := c.ReadLine()
	require.NoError(t, err)
	return c, r
}

func TestPriorityClients(t *testing.T) {
	// All test clients connect from 127.0.0.1, so the test switches
	// priority-subnets between a non-matching and a matching subnet.
	srv := util.StartServer(t, map[string]string{
		"maxclients":          "5",
		"maxclients-reserved": "2",
		"priority-subnets":    "10.255.255.0/24",
	})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClientWithOption(&redis.Options{PoolSize: 1})
	defer func() { require.NoError(t, rdb.Close()) }()
	require.NoError(t, rdb.Ping(ctx).Err())

	var normalConns []*util.TCPClient
	defer func() {
		for _, c := range normalConns {
			require.NoError(t, c.Close())
		}
	}()

	t.Run("normal clients are capped at maxclients - maxclients-reserved", func(t *testing.T) {
		// rdb is the first normal client
		for i := 0; i < 2; i++ {
			c, r := connectAndPing(t, srv)
			normalConns = append(normalConns, c)
			require.Equal(t, "+PONG", r)
		}
		c, r := connectAndPing(t, srv)
		require.NoError(t, c.Close())
		require.Regexp(t, "ERR max number of clients reached", r)

		require.Equal(t, 3, infoClientsInt(t, rdb, "connected_clients"))
		require.Equal(t, 0, infoClientsInt(t, rdb, "connected_priority_clients"))
		require.Equal(t, 1, infoInt(t, rdb, "rejected_connections", "stats"))
		require.Equal(t, 0, infoInt(t, rdb, "rejected_priority_connections", "stats"))
	})

	t.Run("priority clients can use connections up to maxclients", func(t *testing.T) {
		require.NoError(t, rdb.ConfigSet(ctx, "priority-subnets", "127.0.0.1/32").Err())

		var priorityConns []*util.TCPClient
		for i := 0; i < 2; i++ {
			c, r := connectAndPing(t, srv)
			priorityConns = append(priorityConns, c)
			require.Equal(t, "+PONG", r)
		}
		c, r := connectAndPing(t, srv)
		require.NoError(t, c.Close())
		require.Regexp(t, "ERR max number of clients reached", r)

		require.Equal(t, 5, infoClientsInt(t, rdb, "connected_clients"))
		require.Equal(t, 2, infoClientsInt(t, rdb, "connected_priority_clients"))
		require.Equal(t, 2, infoInt(t, rdb, "rejected_connections", "stats"))
		require.Equal(t, 1, infoInt(t, rdb, "rejected_priority_connections", "stats"))

		for _, c := range priorityConns {
			require.NoError(t, c.Close())
		}
		require.Eventually(t, func() bool {
			return infoClientsInt(t, rdb, "connected_priority_clients") == 0 &&
				infoClientsInt(t, rdb, "connected_clients") == 3
		}, 5*time.Second, 50*time.Millisecond)
	})

	t.Run("invalid priority-subnets is rejected and the previous value is kept", func(t *testing.T) {
		err := rdb.ConfigSet(ctx, "priority-subnets", "not-a-cidr").Err()
		require.ErrorContains(t, err, "Invalid IP address or CIDR subnet in priority-subnets")
		require.Equal(t, map[string]string{"priority-subnets": "127.0.0.1/32"},
			rdb.ConfigGet(ctx, "priority-subnets").Val())

		// The previous subnets are still in effect
		c, r := connectAndPing(t, srv)
		defer func() { require.NoError(t, c.Close()) }()
		require.Equal(t, "+PONG", r)
		require.Equal(t, 1, infoClientsInt(t, rdb, "connected_priority_clients"))
	})
}

func TestPriorityClientsWithDecreasingWorkers(t *testing.T) {
	srv := util.StartServer(t, map[string]string{
		"workers":             "4",
		"maxclients":          "1000",
		"maxclients-reserved": "10",
		"priority-subnets":    "10.255.255.0/24",
	})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClientWithOption(&redis.Options{PoolSize: 1})
	defer func() { require.NoError(t, rdb.Close()) }()
	require.NoError(t, rdb.Ping(ctx).Err())

	// Which worker accepts a connection depends on the kernel, so open enough
	// connections that some of them are on the workers to be removed, and assert
	// on the counters instead of individual connections.
	const normalCount, idlePriorityCount, subscribedPriorityCount = 16, 16, 16
	var conns []*util.TCPClient
	defer func() {
		for _, c := range conns {
			require.NoError(t, c.Close())
		}
	}()
	for i := 0; i < normalCount; i++ {
		c, r := connectAndPing(t, srv)
		conns = append(conns, c)
		require.Equal(t, "+PONG", r)
	}
	// The connection running CONFIG SET workers can't be migrated while the
	// command is running, so use a separate normal connection for it.
	setter, r := connectAndPing(t, srv)
	conns = append(conns, setter)
	require.Equal(t, "+PONG", r)

	require.NoError(t, rdb.ConfigSet(ctx, "priority-subnets", "127.0.0.1/32").Err())
	var idlePriorityConns []*util.TCPClient
	for i := 0; i < idlePriorityCount; i++ {
		c, r := connectAndPing(t, srv)
		conns = append(conns, c)
		idlePriorityConns = append(idlePriorityConns, c)
		require.Equal(t, "+PONG", r)
	}
	for i := 0; i < subscribedPriorityCount; i++ {
		c := srv.NewTCPClient()
		conns = append(conns, c)
		require.NoError(t, c.WriteArgs("SUBSCRIBE", "chan"))
		for _, line := range []string{"*3", "$9", "subscribe", "$4", "chan", ":1"} {
			c.MustRead(t, line)
		}
	}

	normalTotal := 1 + normalCount + 1 // rdb, normal connections and setter
	require.Equal(t, normalTotal+idlePriorityCount+subscribedPriorityCount,
		infoClientsInt(t, rdb, "connected_clients"))
	require.Equal(t, idlePriorityCount+subscribedPriorityCount, infoClientsInt(t, rdb, "connected_priority_clients"))

	// Idle connections are migrated to the remaining worker. Subscribed connections
	// (and the setter, while it runs CONFIG SET) can't be migrated, and are closed
	// when their retired worker is torn down after its event loop has had up to 10s
	// to finish. CLIENT LIST only shows connections on active workers, so it matches
	// connected_clients once the retired workers are torn down.
	require.NoError(t, setter.WriteArgs("CONFIG", "SET", "workers", "1"))
	// Wait for the reply so that rdb is idle, and migrated, while workers are removed.
	setter.MustRead(t, "+OK")
	clientList := func() string { return rdb.ClientList(ctx).Val() }
	require.Eventually(t, func() bool {
		return infoClientsInt(t, rdb, "connected_clients") == strings.Count(clientList(), "\n")
	}, 30*time.Second, 200*time.Millisecond)

	subscribed := strings.Count(clientList(), "cmd=subscribe")
	require.Less(t, subscribed, subscribedPriorityCount, "some subscribed connections should be on removed workers")
	require.Equal(t, idlePriorityCount+subscribed, infoClientsInt(t, rdb, "connected_priority_clients"))
	normal := infoClientsInt(t, rdb, "connected_clients") - infoClientsInt(t, rdb, "connected_priority_clients")
	require.Contains(t, []int{normalTotal - 1, normalTotal}, normal, "only the setter may have been closed")

	// Migrated priority connections still work
	for _, c := range idlePriorityConns {
		require.NoError(t, c.WriteArgs("PING"))
		c.MustRead(t, "+PONG")
	}
}
