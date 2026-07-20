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

package replication

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestClusterReplication(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	masterSrv := util.StartServer(t, map[string]string{"cluster-enabled": "yes"})
	defer func() { masterSrv.Close() }()
	masterClient := masterSrv.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()
	masterNodeID := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx00"
	require.NoError(t, masterClient.Do(ctx, "clusterx", "SETNODEID", masterNodeID).Err())

	replicaSrv := util.StartServer(t, map[string]string{
		"cluster-enabled": "yes",
		// enabled the replication namespace to reproduce the issue #2214
		"repl-namespace-enabled": "yes",
	})
	defer func() { replicaSrv.Close() }()
	replicaClient := replicaSrv.NewClient()
	// allow to run the read-only command in the replica
	require.NoError(t, replicaClient.ReadOnly(ctx).Err())
	defer func() { require.NoError(t, replicaClient.Close()) }()
	replicaNodeID := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx01"
	require.NoError(t, replicaClient.Do(ctx, "clusterx", "SETNODEID", replicaNodeID).Err())

	clusterNodes := fmt.Sprintf("%s 127.0.0.1 %d master - 0-16383", masterNodeID, masterSrv.Port())
	clusterNodes = fmt.Sprintf("%s\n%s 127.0.0.1 %d slave %s", clusterNodes, replicaNodeID, replicaSrv.Port(), masterNodeID)

	require.NoError(t, masterClient.Do(ctx, "clusterx", "SETNODES", clusterNodes, "1").Err())
	require.NoError(t, replicaClient.Do(ctx, "clusterx", "SETNODES", clusterNodes, "1").Err())

	t.Run("Cluster replication should work", func(t *testing.T) {
		util.WaitForSync(t, replicaClient)
		require.Equal(t, "slave", util.FindInfoEntry(replicaClient, "role"))
		masterClient.Set(ctx, "k0", "v0", 0)
		masterClient.LPush(ctx, "k1", "e0", "e1", "e2")
		util.WaitForOffsetSync(t, masterClient, replicaClient, 5*time.Second)

		require.Equal(t, "v0", replicaClient.Get(ctx, "k0").Val())
		require.Equal(t, []string{"e2", "e1", "e0"}, replicaClient.LRange(ctx, "k1", 0, -1).Val())
	})

	t.Run("Cluster replication should work normally after restart(issue #2214)", func(t *testing.T) {
		replicaSrv.Close()
		masterClient.Set(ctx, "k0", "v1", 0)
		masterClient.HSet(ctx, "k2", "f0", "v0", "f1", "v1")

		// start the replica server again
		replicaSrv.Start()
		_ = replicaClient.Close()
		replicaClient = replicaSrv.NewClient()
		// allow to run the read-only command in the replica
		require.NoError(t, replicaClient.ReadOnly(ctx).Err())

		util.WaitForOffsetSync(t, masterClient, replicaClient, 5*time.Second)
		require.Equal(t, "v1", replicaClient.Get(ctx, "k0").Val())
		require.Equal(t, map[string]string{"f0": "v0", "f1": "v1"}, replicaClient.HGetAll(ctx, "k2").Val())
	})
}

func TestReplicationPubSubSkipsOldMessages(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	masterSrv := util.StartServer(t, map[string]string{})
	defer masterSrv.Close()
	masterClient := masterSrv.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()
	require.NoError(t, masterClient.Publish(ctx, "news", "old message").Err())
	require.NoError(t, masterClient.Do(ctx, "MPUBLISH", "news", "old message 2", "old message 3").Err())

	replicaSrv := util.StartServer(t, map[string]string{})
	defer replicaSrv.Close()
	replicaClient := replicaSrv.NewClient()
	defer func() { require.NoError(t, replicaClient.Close()) }()
	pubsub := replicaClient.Subscribe(ctx, "news")
	defer func() { require.NoError(t, pubsub.Close()) }()
	_, err := pubsub.ReceiveTimeout(ctx, 5*time.Second)
	require.NoError(t, err)

	util.SlaveOf(t, replicaClient, masterSrv)
	util.WaitForOffsetSync(t, masterClient, replicaClient, 10*time.Second)
	require.Equal(t, "1", util.FindInfoEntry(masterClient, "sync_partial_ok"))

	require.NoError(t, masterClient.Publish(ctx, "news", "new message").Err())
	message, err := pubsub.ReceiveTimeout(ctx, 5*time.Second)
	require.NoError(t, err)
	require.Equal(t, &redis.Message{Channel: "news", Payload: "new message"}, message)

	// Messages published while the replica is reconnecting must still be delivered.
	require.NoError(t, masterClient.ConfigSet(ctx, "requirepass", "secret").Err())
	_, err = masterClient.ClientKillByFilter(ctx, "type", "slave").Result()
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return util.FindInfoEntry(replicaClient, "master_link_status") == "down"
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, masterClient.Publish(ctx, "news", "disconnected message").Err())
	require.NoError(t, masterClient.ConfigSet(ctx, "requirepass", "").Err())
	util.WaitForOffsetSync(t, masterClient, replicaClient, 10*time.Second)
	require.Equal(t, "2", util.FindInfoEntry(masterClient, "sync_partial_ok"))

	require.NoError(t, masterClient.Do(ctx, "MPUBLISH", "news", "new message 2", "new message 3").Err())
	for _, payload := range []string{"disconnected message", "new message 2", "new message 3"} {
		message, err = pubsub.ReceiveTimeout(ctx, 5*time.Second)
		require.NoError(t, err)
		require.Equal(t, &redis.Message{Channel: "news", Payload: payload}, message)
	}
}

func TestReplicationWithHostname(t *testing.T) {
	t.Parallel()
	srvA := util.StartServer(t, map[string]string{})
	defer srvA.Close()
	rdbA := srvA.NewClient()
	defer func() { require.NoError(t, rdbA.Close()) }()
	util.Populate(t, rdbA, "", 100, 10)

	srvB := util.StartServer(t, map[string]string{})
	defer srvB.Close()
	rdbB := srvB.NewClient()
	defer func() { require.NoError(t, rdbB.Close()) }()

	t.Run("Set instance A as slave of B with localhost, for issue #1182", func(t *testing.T) {
		require.NoError(t, rdbA.SlaveOf(context.Background(), "localhost", fmt.Sprintf("%d", srvB.Port())).Err())
		util.SlaveOf(t, rdbA, srvB)
		util.WaitForSync(t, rdbA)
		ctx := context.Background()

		require.NoError(t, rdbB.Set(ctx, "mykey", "foo", 0).Err())
		require.Eventually(t, func() bool {
			return rdbA.Get(ctx, "mykey").Val() == "foo"
		}, 50*time.Second, 100*time.Millisecond)
	})
}

func TestReplicationTransferCommandsRequireAdminPermission(t *testing.T) {
	srv := util.StartServer(t, map[string]string{
		"requirepass": "admin",
	})
	defer srv.Close()

	ctx := context.Background()
	adminClient := srv.NewClientWithOption(&redis.Options{Password: "admin"})
	defer func() { require.NoError(t, adminClient.Close()) }()

	require.NoError(t, adminClient.Do(ctx, "NAMESPACE", "ADD", "test_ns", "test_token").Err())

	userClient := srv.NewClientWithOption(&redis.Options{Password: "test_token"})
	defer func() { require.NoError(t, userClient.Close()) }()

	for _, cmd := range []struct {
		name string
		args []interface{}
	}{
		{name: "PSYNC", args: []interface{}{"1"}},
		{name: "_FETCH_META"},
		{name: "_FETCH_FILE", args: []interface{}{"MANIFEST-000001"}},
	} {
		t.Run(cmd.name, func(t *testing.T) {
			args := append([]interface{}{cmd.name}, cmd.args...)
			require.ErrorContains(t, userClient.Do(ctx, args...).Err(), "admin permission required to perform the command")
		})
	}
}

func TestReplicationPSyncWithPipelinedCommands(t *testing.T) {
	t.Parallel()
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	offset, err := strconv.ParseUint(util.FindInfoEntry(rdb, "master_repl_offset"), 10, 64)
	require.NoError(t, err)

	c := srv.NewTCPClient()
	defer func() { require.NoError(t, c.Close()) }()

	// Send PSYNC and the commands behind it in one write, so they are read in the same batch
	require.NoError(t, c.Write(fmt.Sprintf("PSYNC %d\r\nPING\r\nSET foo bar\r\n", offset+1)))
	c.MustRead(t, "+OK")

	// The replication thread owns the connection after PSYNC,
	// so the worker must not execute the commands queued behind it
	require.Never(t, func() bool {
		return rdb.Exists(ctx, "foo").Val() == 1
	}, time.Second, 50*time.Millisecond)
}

func TestReplicationLoading(t *testing.T) {
	t.Parallel()
	srvA := util.StartServer(t, map[string]string{})
	defer srvA.Close()
	rdbA := srvA.NewClient()
	defer func() { require.NoError(t, rdbA.Close()) }()
	util.Populate(t, rdbA, "", 100, 10)

	srvB := util.StartServer(t, map[string]string{})
	defer srvB.Close()
	rdbB := srvB.NewClient()
	defer func() { require.NoError(t, rdbB.Close()) }()

	t.Run("Set instance A as slave of B", func(t *testing.T) {
		ctx := context.Background()
		require.NoError(t, rdbA.ConfigSet(ctx, "slave-empty-db-before-fullsync", "yes").Err())
		require.NoError(t, rdbA.ConfigSet(ctx, "fullsync-recv-file-delay", "2").Err())
		util.SlaveOf(t, rdbA, srvB)
		// Become loading state in 5 second
		require.Eventually(t, func() bool {
			return util.FindInfoEntry(rdbA, "loading") == "1"
		}, 5*time.Second, 50*time.Millisecond)

		require.Eventually(t, func() bool {
			return util.FindInfoEntry(rdbA, "loading") == "0"
		}, 50*time.Second, 100*time.Millisecond)

		// Reset config
		time.Sleep(time.Second)
		require.NoError(t, rdbA.ConfigSet(ctx, "slave-empty-db-before-fullsync", "no").Err())
		require.NoError(t, rdbA.ConfigSet(ctx, "fullsync-recv-file-delay", "0").Err())
		util.WaitForSync(t, rdbA)
	})
}

func TestReplicationBasics(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	ctx := context.Background()
	require.NoError(t, masterClient.Set(ctx, "mykey", "foo", 0).Err())
	require.NoError(t, masterClient.Set(ctx, "mystring", "a", 0).Err())
	require.NoError(t, masterClient.LPush(ctx, "mylist", "a", "b", "c").Err())
	require.NoError(t, masterClient.SAdd(ctx, "myset", "a", "b", "c").Err())
	require.NoError(t, masterClient.HMSet(ctx, "myhash", "a", 1, "b", 2, "c", 3).Err())
	require.NoError(t, masterClient.ZAdd(ctx, "myzset",
		redis.Z{Score: 1, Member: "a"},
		redis.Z{Score: 2, Member: "b"},
		redis.Z{Score: 3, Member: "c"},
	).Err())
	require.NoError(t, masterClient.Do(ctx, "cf.reserve", "mycf", "1000").Err())
	require.NoError(t, masterClient.Do(ctx, "cf.add", "mycf", "item0").Err())

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	t.Run("Second server should have role master at first", func(t *testing.T) {
		util.Populate(t, slaveClient, "", 100, 10)
		require.Equal(t, "master", util.FindInfoEntry(slaveClient, "role"))
	})

	t.Run("The role should immediately be changed to 'replica'", func(t *testing.T) {
		util.SlaveOf(t, slaveClient, master)
		require.Equal(t, "slave", util.FindInfoEntry(slaveClient, "role"))
	})
	util.WaitForSync(t, slaveClient)
	t.Run("Sync should have transferred keys from master", func(t *testing.T) {
		require.Equal(t, masterClient.Get(ctx, "mykey"), slaveClient.Get(ctx, "mykey"))
		require.Equal(t, masterClient.Get(ctx, "mystring"), slaveClient.Get(ctx, "mystring"))
		require.Equal(t, masterClient.LRange(ctx, "mylist", 0, -1),
			slaveClient.LRange(ctx, "mylist", 0, -1))
		require.Equal(t, masterClient.HGetAll(ctx, "myhash"), slaveClient.HGetAll(ctx, "myhash"))
		require.Equal(t, masterClient.ZRangeWithScores(ctx, "myzset", 0, -1),
			slaveClient.ZRangeWithScores(ctx, "myzset", 0, -1))
		require.Equal(t, masterClient.SMembers(ctx, "myhash"), slaveClient.SMembers(ctx, "myhash"))
		require.Equal(t, "MBbloomCF", slaveClient.Type(ctx, "mycf").Val())
	})

	t.Run("The link status should be up", func(t *testing.T) {
		require.Equal(t, "up", util.FindInfoEntry(slaveClient, "master_link_status"))
	})

	t.Run("SET on the master should immediately propagate", func(t *testing.T) {
		require.NoError(t, masterClient.Set(ctx, "mykey", "bar", 0).Err())
		require.Eventually(t, func() bool {
			return slaveClient.Get(ctx, "mykey").Val() == "bar"
		}, 50*time.Second, 100*time.Millisecond)
	})

	t.Run("Cuckoo filter updates should replicate", func(t *testing.T) {
		require.NoError(t, masterClient.Do(ctx, "cf.add", "mycf", "item1").Err())
		util.WaitForOffsetSync(t, masterClient, slaveClient, 5*time.Second)
		require.Equal(t, "MBbloomCF", slaveClient.Type(ctx, "mycf").Val())

		require.NoError(t, masterClient.Do(ctx, "cf.add", "mycf", "item2").Err())
		util.WaitForOffsetSync(t, masterClient, slaveClient, 5*time.Second)
		require.Equal(t, "MBbloomCF", slaveClient.Type(ctx, "mycf").Val())
	})

	t.Run("FLUSHALL should be replicated", func(t *testing.T) {
		require.NoError(t, masterClient.FlushAll(ctx).Err())
		time.Sleep(100 * time.Millisecond)
		require.NoError(t, masterClient.Do(ctx, "dbsize", "scan").Err())
		require.Eventually(t, func() bool {
			masterDBSize, err := masterClient.Do(ctx, "dbsize").Result()
			require.NoError(t, err)
			slaveDBSize, err := slaveClient.Do(ctx, "dbsize").Result()
			require.NoError(t, err)
			return masterDBSize.(int64) == 0 && slaveDBSize.(int64) == 0
		}, 5*time.Second, 100*time.Millisecond)
	})

	t.Run("ROLE in master reports master with a slave", func(t *testing.T) {
		vals, err := masterClient.Do(ctx, "role").Slice()
		require.NoError(t, err)
		require.EqualValues(t, 3, len(vals))
		// The order of vals in master is: role, offset, slaves
		require.EqualValues(t, "master", vals[0])
		masterOffset, err := strconv.Atoi(vals[1].(string))
		require.NoError(t, err)
		require.Greater(t, masterOffset, 0)
		slaves, ok := vals[2].([]interface{})
		require.True(t, ok)
		require.EqualValues(t, 1, len(slaves))
		slave0, _ := slaves[0].([]interface{})
		require.EqualValues(t, 3, len(slave0))
		slaveOffset, err := strconv.Atoi(slave0[2].(string))
		require.NoError(t, err)
		util.BetweenValues(t, slaveOffset, 1, masterOffset)
	})

	t.Run("ROLE in slave reports slave in connected state", func(t *testing.T) {
		vals, err := slaveClient.Do(ctx, "role").StringSlice()
		require.NoError(t, err)
		require.EqualValues(t, 5, len(vals))
		// The order of vals in slave is: role, master_host, master_port, slave_state, offset
		require.Equal(t, "slave", vals[0])
		require.Equal(t, "connected", vals[3])
	})
}

func TestReplicationWithMultiSlaves(t *testing.T) {
	t.Parallel()
	srvA := util.StartServer(t, map[string]string{})
	defer srvA.Close()
	rdbA := srvA.NewClient()
	defer func() { require.NoError(t, rdbA.Close()) }()
	util.Populate(t, rdbA, "", 100, 10)

	srvB := util.StartServer(t, map[string]string{})
	defer srvB.Close()
	rdbB := srvB.NewClient()
	defer func() { require.NoError(t, rdbB.Close()) }()
	util.Populate(t, rdbB, "", 100, 10)

	srvC := util.StartServer(t, map[string]string{})
	defer srvC.Close()
	rdbC := srvC.NewClient()
	defer func() { require.NoError(t, rdbC.Close()) }()
	util.Populate(t, rdbC, "", 50, 10)

	t.Run("Multi slaves full sync with master at the same time", func(t *testing.T) {
		util.SlaveOf(t, rdbA, srvC)
		util.SlaveOf(t, rdbB, srvC)
		util.WaitForSync(t, rdbA)
		util.WaitForSync(t, rdbB)
		require.Eventually(t, func() bool {
			roleA := rdbA.Do(context.Background(), "role").String()
			roleB := rdbB.Do(context.Background(), "role").String()
			return strings.Contains(roleA, "connected") && strings.Contains(roleB, "connected")
		}, 50*time.Second, 100*time.Millisecond)
		require.Equal(t, "2", util.FindInfoEntry(rdbC, "sync_full"))
	})
}

func TestReplicationWithLimitSpeed(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{
		"max-replication-mb":            "1",
		"rocksdb.compression":           "no",
		"rocksdb.write_buffer_size":     "1",
		"rocksdb.target_file_size_base": "1",
	})
	defer master.Close()
	masterClient := master.NewClientWithOption(&redis.Options{
		ReadTimeout: 10 * time.Second,
	})
	defer func() { require.NoError(t, masterClient.Close()) }()
	util.Populate(t, masterClient, "", 1024, 10240)

	ctx := context.Background()
	require.NoError(t, masterClient.Set(ctx, "a", "b", 0).Err())
	require.NoError(t, masterClient.Do(ctx, "compact").Err())

	require.Eventually(t, func() bool {
		return util.FindInfoEntry(masterClient, "is_compacting") == "no"
	}, 10*time.Second, 100*time.Millisecond)

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()
	util.Populate(t, slaveClient, "", 1026, 1)

	t.Run("resume broken transfer based files", func(t *testing.T) {
		// Try to transfer some files, because max-replication-mb 1,
		// so maybe more than 5 files are transferred for sleep 5s.
		util.SlaveOf(t, slaveClient, master)
		time.Sleep(5 * time.Second)

		// Restart master server, let the slave try to full sync with master again,
		// because slave already received some SST files, so we will skip them.
		master.Restart()
		masterClient.Close()
		masterClient = master.NewClient()

		require.NoError(t, masterClient.ConfigSet(ctx, "max-replication-mb", "0").Err())
		require.Eventually(t, func() bool {
			return slave.LogFileMatches(t, ".*skip count: 1.*")
		}, 50*time.Second, 1000*time.Millisecond)
		require.Eventually(t, func() bool {
			return util.FindInfoEntry(slaveClient, "master_link_status") == "up"
		}, 30*time.Second, 100*time.Millisecond)
		require.Equal(t, "b", slaveClient.Get(ctx, "a").Val())
	})
}

func TestReplicationShareCheckpoint(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()
	util.Populate(t, masterClient, "", 1024, 1)
	ctx := context.Background()
	require.NoError(t, masterClient.Set(ctx, "a", "b", 0).Err())
	require.NoError(t, masterClient.Do(ctx, "compact").Err())
	require.Eventually(t, func() bool {
		return util.FindInfoEntry(masterClient, "is_compacting") == "no"
	}, 10*time.Second, 100*time.Millisecond)

	slave1 := util.StartServer(t, map[string]string{})
	defer slave1.Close()
	slave1Client := slave1.NewClient()
	defer func() { require.NoError(t, slave1Client.Close()) }()
	util.Populate(t, slave1Client, "", 1026, 1)

	slave2 := util.StartServer(t, map[string]string{})
	defer slave2.Close()
	slave2Client := slave2.NewClient()
	defer func() { require.NoError(t, slave2Client.Close()) }()
	util.Populate(t, slave2Client, "", 1026, 1)

	t.Run("two slaves share one checkpoint for full replication", func(t *testing.T) {
		util.SlaveOf(t, slave1Client, master)
		util.SlaveOf(t, slave2Client, master)

		require.Eventually(t, func() bool {
			return master.LogFileMatches(t, ".*Using current existing checkpoint.*")
		}, 50*time.Second, 100*time.Millisecond)
		util.WaitForSync(t, slave1Client)
		util.WaitForSync(t, slave2Client)
		require.Equal(t, "b", slave1Client.Get(ctx, "a").Val())
		require.Equal(t, "b", slave2Client.Get(ctx, "a").Val())
	})
}

func TestReplicationContinueRunning(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	util.SlaveOf(t, slaveClient, master)
	util.WaitForSync(t, slaveClient)

	t.Run("Master doesn't pause replicating with replicas, #346", func(t *testing.T) {
		ctx := context.Background()
		// In #346, we find a bug, if one command contains more than special
		// number updates, master won't send replication stream to replicas.
		masterClient.HSet(ctx, "myhash", map[string]interface{}{
			"0": 0, "1": 1, "2": 2, "3": 3, "4": 4, "5": 5, "6": 6, "7": 7, "8": 8, "9": 9,
			"a": "a", "b": "b", "c": "c", "d": "d", "e": "e", "f": "f", "g": "g", "h": "h", "i": "i", "j": "j", "k": "k"})
		require.EqualValues(t, 21, masterClient.HLen(ctx, "myhash").Val())
		util.WaitForOffsetSync(t, masterClient, slaveClient, 5*time.Second)
		require.Equal(t, "1", slaveClient.HGet(ctx, "myhash", "1").Val())
		require.Equal(t, "a", slaveClient.HGet(ctx, "myhash", "a").Val())
	})
}

func TestReplicationChangePassword(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	util.SlaveOf(t, slaveClient, master)
	util.WaitForSync(t, slaveClient)

	t.Run("Slave can re-sync with master after password change", func(t *testing.T) {
		ctx := context.Background()
		require.Contains(t, slaveClient.Info(ctx, "replication").String(), "role:slave")
		masterReplicationInfo := masterClient.Info(ctx, "replication").String()
		require.Contains(t, masterReplicationInfo, "role:master")
		require.Contains(t, masterReplicationInfo, slave.Host())
		require.Contains(t, masterReplicationInfo, strconv.Itoa(int(slave.Port())))

		// Change password and break repl connection
		require.NoError(t, masterClient.ConfigSet(ctx, "requirepass", "pass").Err())
		require.NoError(t, slaveClient.ConfigSet(ctx, "requirepass", "pass").Err())
		require.NoError(t, slaveClient.ConfigSet(ctx, "masterauth", "pass").Err())

		killedSlaveCount, err := masterClient.ClientKillByFilter(ctx, "type", "slave").Result()
		require.NoError(t, err)
		require.Greater(t, killedSlaveCount, int64(0))

		// Sleep to wait for the killed connection state to prevent `WaitForSync` running
		// before the slave finds the connection is down.
		time.Sleep(time.Second)
		util.WaitForSync(t, slaveClient)
		masterReplicationInfo = masterClient.Info(ctx, "replication").String()
		require.Contains(t, masterReplicationInfo, "role:master")
		require.Contains(t, masterReplicationInfo, slave.Host())
		require.Contains(t, masterReplicationInfo, strconv.Itoa(int(slave.Port())))
	})
}

func TestReplicationAnnounceIP(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	ctx := context.Background()

	slave := util.StartServer(t, map[string]string{"replica-announce-ip": "slave-ip.local", "replica-announce-port": "1234"})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	t.Run("Setup second server as replica", func(t *testing.T) {
		util.SlaveOf(t, slaveClient, master)
		require.Equal(t, "slave", util.FindInfoEntry(slaveClient, "role"))
	})

	util.WaitForSync(t, slaveClient)
	t.Run("INFO master for slave0 should contain replica-announce-ip and replica-announce-port", func(t *testing.T) {
		value := util.FindInfoEntry(masterClient, "slave0")
		require.Contains(t, value, "ip=slave-ip.local,port=1234")
	})

	t.Run("ROLE in master reports slaves replica-announce-ip and replica-announce-port", func(t *testing.T) {
		vals, err := masterClient.Do(ctx, "role").Slice()
		require.NoError(t, err)
		require.EqualValues(t, 3, len(vals))
		slaves, ok := vals[2].([]interface{})
		require.True(t, ok)
		slave0, ok := slaves[0].([]interface{})
		require.True(t, ok)
		require.EqualValues(t, 3, len(slave0))

		slave0ip, ok := slave0[0].(string)
		require.True(t, ok)

		slave0port, ok := slave0[1].(string)
		require.True(t, ok)

		require.Equal(t, "slave-ip.local", slave0ip)
		require.Equal(t, "1234", slave0port)
	})
}

func TestShouldNotReplicate(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	ctx := context.Background()

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	t.Run("Setting server as replica of itself should throw error", func(t *testing.T) {
		err := slaveClient.SlaveOf(ctx, slave.Host(), fmt.Sprintf("%d", slave.Port())).Err()
		require.Equal(t, "ERR can't replicate itself", err.Error())
		require.Equal(t, "master", util.FindInfoEntry(slaveClient, "role"))
	})

	t.Run("Master should not be able to replicate slave", func(t *testing.T) {
		util.SlaveOf(t, slaveClient, master)
		util.WaitForSync(t, slaveClient)
		require.Equal(t, "slave", util.FindInfoEntry(slaveClient, "role"))
		err := masterClient.SlaveOf(ctx, slave.Host(), fmt.Sprintf("%d", slave.Port())).Err()
		require.EqualErrorf(t, err, "ERR can't replicate your own replicas", err.Error())
		require.Equal(t, "master", util.FindInfoEntry(masterClient, "role"))
	})
}

func TestFullSyncReplication(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{
		"rocksdb.write_buffer_size":       "4",
		"rocksdb.target_file_size_base":   "16",
		"rocksdb.max_write_buffer_number": "1",
		"rocksdb.wal_ttl_seconds":         "0",
		"rocksdb.wal_size_limit_mb":       "0",
	})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	ctx := context.Background()

	t.Run("Full sync replication should work correctly", func(t *testing.T) {
		value := strings.Repeat("a", 128*1024)
		for i := 0; i < 1024; i++ {
			require.NoError(t, masterClient.Set(ctx, fmt.Sprintf("key%d", i), value, 0).Err())
		}

		util.SlaveOf(t, slaveClient, master)
		// Wait more time for full sync to avoid flake test in CI environment
		util.WaitForOffsetSync(t, masterClient, slaveClient, 60*time.Second)

		// Make sure the full sync happened in replication
		syncFullCount, err := strconv.Atoi(util.FindInfoEntry(masterClient, "sync_full"))
		require.NoError(t, err)
		require.Greater(t, syncFullCount, 0)

		got, err := slaveClient.Get(ctx, "key1").Result()
		require.NoError(t, err)
		require.Equal(t, value, got)

		require.NoError(t, masterClient.Set(ctx, "foo", "bar", 0).Err())
		util.WaitForOffsetSync(t, masterClient, slaveClient, 5*time.Second)
		require.Equal(t, "bar", slaveClient.Get(ctx, "foo").Val())
	})
}

func TestSlaveLostMaster(t *testing.T) {
	t.Parallel()
	// integration test for #2662 and #2671
	ctx := context.Background()

	masterSrv := util.StartServer(t, map[string]string{
		"cluster-enabled":               "yes",
		"max-replication-mb":            "1",
		"rocksdb.compression":           "no",
		"rocksdb.write_buffer_size":     "1",
		"rocksdb.target_file_size_base": "1",
	})
	defer func() { masterSrv.Close() }()
	masterClient := masterSrv.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()
	masterNodeID := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx00"
	require.NoError(t, masterClient.Do(ctx, "clusterx", "SETNODEID", masterNodeID).Err())

	replicaSrv := util.StartServer(t, map[string]string{
		"cluster-enabled":                "yes",
		"replication-connect-timeout-ms": "5000",
		"replication-recv-timeout-ms":    "5100",
	})
	defer func() { replicaSrv.Close() }()
	replicaClient := replicaSrv.NewClient()
	// allow to run the read-only command in the replica
	require.NoError(t, replicaClient.ReadOnly(ctx).Err())
	defer func() { require.NoError(t, replicaClient.Close()) }()
	replicaNodeID := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx01"
	require.NoError(t, replicaClient.Do(ctx, "clusterx", "SETNODEID", replicaNodeID).Err())

	proxyCtx, cancelProxy := context.WithCancel(ctx)
	newMasterPort := util.SimpleTCPProxy(proxyCtx, t, fmt.Sprintf("127.0.0.1:%d", masterSrv.Port()), true)

	masterNodesInfo := fmt.Sprintf("%s 127.0.0.1 %d master - 0-16383\n%s 127.0.0.1 %d slave %s",
		masterNodeID, masterSrv.Port(), replicaNodeID, replicaSrv.Port(), masterNodeID)
	clusterNodesInfo := fmt.Sprintf("%s 127.0.0.1 %d master - 0-16383\n%s 127.0.0.1 %d slave %s",
		masterNodeID, newMasterPort, replicaNodeID, replicaSrv.Port(), masterNodeID)
	unexistNodesInfo := fmt.Sprintf("%s 127.0.0.2 %d master - 0-16383\n%s 127.0.0.1 %d slave %s",
		masterNodeID, newMasterPort, replicaNodeID, replicaSrv.Port(), masterNodeID)

	require.NoError(t, masterClient.Do(ctx, "clusterx", "SETNODES", masterNodesInfo, "1").Err())
	value := strings.Repeat("a", 128*1024)

	for i := 0; i < 1024; i++ {
		require.NoError(t, masterClient.Set(ctx, fmt.Sprintf("key%d", i), value, 0).Err())
	}

	require.NoError(t, replicaClient.Do(ctx, "clusterx", "SETNODES", clusterNodesInfo, "1").Err())

	time.Sleep(2 * time.Second)
	cancelProxy()
	start := time.Now()
	require.NoError(t, replicaClient.Do(ctx, "clusterx", "SETNODES", unexistNodesInfo, "2").Err())
	duration := time.Since(start)
	require.Less(t, duration, time.Second*6)
}

func TestReplicationGroupSyncConfig(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	slave := util.StartServer(t, map[string]string{
		"replication-group-sync":     "yes",
		"rocksdb.write_options.sync": "yes",
	})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	t.Run("Replication should work with replication-group-sync enabled", func(t *testing.T) {
		util.SlaveOf(t, slaveClient, master)
		util.WaitForSync(t, slaveClient)
		require.Equal(t, "slave", util.FindInfoEntry(slaveClient, "role"))

		require.NoError(t, masterClient.Set(ctx, "key1", "value1", 0).Err())
		util.WaitForOffsetSync(t, masterClient, slaveClient, 5*time.Second)
		require.Equal(t, "value1", slaveClient.Get(ctx, "key1").Val())
	})

	// Test with replication-group-sync disabled
	slave2 := util.StartServer(t, map[string]string{
		"replication-group-sync": "no",
	})
	defer slave2.Close()
	slaveClient2 := slave2.NewClient()
	defer func() { require.NoError(t, slaveClient2.Close()) }()

	t.Run("Replication should work with replication-group-sync disabled", func(t *testing.T) {
		util.SlaveOf(t, slaveClient2, master)
		util.WaitForSync(t, slaveClient2)
		require.Equal(t, "slave", util.FindInfoEntry(slaveClient2, "role"))

		require.NoError(t, masterClient.Set(ctx, "key2", "value2", 0).Err())
		util.WaitForOffsetSync(t, masterClient, slaveClient2, 5*time.Second)
		require.Equal(t, "value2", slaveClient2.Get(ctx, "key2").Val())
	})
}

func TestReplicationWatermark(t *testing.T) {
	t.Parallel()
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	ctx := context.Background()
	util.SlaveOf(t, slaveClient, master)
	util.WaitForSync(t, slaveClient)

	// Send a large SET command to trigger a high watermark in the slave
	largeValue := strings.Repeat("a", 16*1024) // 16KB value
	require.NoError(t, masterClient.Set(ctx, "large_key", largeValue, 0).Err())

	// Wait a bit for the large command to be processed
	time.Sleep(50 * time.Millisecond)

	// Immediately send a small SET command
	// Without the fix, this would be delayed due to the high watermark
	start := time.Now()
	require.NoError(t, masterClient.Set(ctx, "small_key", "small_value", 0).Err())

	// Check if the small SET is processed quickly on the slave
	// The small command should appear within 1 second (much faster than the buggy 1 minute delay)
	require.Eventually(t, func() bool {
		val, err := slaveClient.Get(ctx, "small_key").Result()
		if err != nil {
			return false
		}
		return val == "small_value"
	}, 1*time.Second, 50*time.Millisecond, "slave should process small command quickly after large command")

	duration := time.Since(start)
	// The small command should be processed much faster than 1 second
	require.Less(t, duration, 1*time.Second, "small command should be processed promptly")
}

func TestReplicationSlowConsumerConfig(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// This test verifies the slow consumer protection config options are working:
	// - max-replication-lag: threshold before disconnecting slow consumers
	// - replication-send-timeout-ms: timeout for socket sends to replicas
	master := util.StartServer(t, map[string]string{
		"max-replication-lag":         "100000000",
		"replication-send-timeout-ms": "30000",
	})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	t.Run("Slow consumer config options are readable and settable", func(t *testing.T) {
		// Verify initial config values
		maxLag := masterClient.ConfigGet(ctx, "max-replication-lag").Val()
		require.Equal(t, "100000000", maxLag["max-replication-lag"])

		sendTimeout := masterClient.ConfigGet(ctx, "replication-send-timeout-ms").Val()
		require.Equal(t, "30000", sendTimeout["replication-send-timeout-ms"])

		// Test CONFIG SET for max-replication-lag
		require.NoError(t, masterClient.ConfigSet(ctx, "max-replication-lag", "50000000").Err())
		maxLag = masterClient.ConfigGet(ctx, "max-replication-lag").Val()
		require.Equal(t, "50000000", maxLag["max-replication-lag"])

		// Test CONFIG SET for replication-send-timeout-ms
		require.NoError(t, masterClient.ConfigSet(ctx, "replication-send-timeout-ms", "15000").Err())
		sendTimeout = masterClient.ConfigGet(ctx, "replication-send-timeout-ms").Val()
		require.Equal(t, "15000", sendTimeout["replication-send-timeout-ms"])

		// Verify replication still works normally with these config options
		util.SlaveOf(t, slaveClient, master)
		util.WaitForSync(t, slaveClient)
		require.Equal(t, "slave", util.FindInfoEntry(slaveClient, "role"))

		require.NoError(t, masterClient.Set(ctx, "test_key", "test_value", 0).Err())
		util.WaitForOffsetSync(t, masterClient, slaveClient, 5*time.Second)
		require.Equal(t, "test_value", slaveClient.Get(ctx, "test_key").Val())
	})
}

func TestReplicationExponentialBackoff(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	slave := util.StartServer(t, map[string]string{})
	defer slave.Close()
	slaveClient := slave.NewClient()
	defer func() { require.NoError(t, slaveClient.Close()) }()

	t.Run("Slave uses exponential backoff on reconnection", func(t *testing.T) {
		// Connect slave to master
		util.SlaveOf(t, slaveClient, master)
		util.WaitForSync(t, slaveClient)

		// Kill the slave connection from master side to trigger reconnection
		_, err := masterClient.ClientKillByFilter(ctx, "type", "slave").Result()
		require.NoError(t, err)

		// The slave should log backoff messages when reconnecting
		// First reconnection attempt should wait 1 second
		require.Eventually(t, func() bool {
			return slave.LogFileMatches(t, ".*waiting 1 seconds before reconnecting.*")
		}, 10*time.Second, 200*time.Millisecond, "slave should log backoff on first reconnection")

		// Slave should eventually reconnect
		require.Eventually(t, func() bool {
			return util.FindInfoEntry(slaveClient, "master_link_status") == "up"
		}, 15*time.Second, 500*time.Millisecond, "slave should reconnect with backoff")
	})
}

// TestReplicationFlushDBAcrossNamespaces reproduces issue #2177.
func TestReplicationFlushDBAcrossNamespaces(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	password := "pwd"
	master := util.StartServer(t, map[string]string{
		"requirepass":            password,
		"masterauth":             password,
		"repl-namespace-enabled": "yes",
	})
	defer master.Close()
	masterClient := master.NewClientWithOption(&redis.Options{Password: password})
	defer func() { require.NoError(t, masterClient.Close()) }()

	slave := util.StartServer(t, map[string]string{
		"requirepass":            password,
		"masterauth":             password,
		"repl-namespace-enabled": "yes",
	})
	defer slave.Close()
	slaveClient := slave.NewClientWithOption(&redis.Options{Password: password})
	defer func() { require.NoError(t, slaveClient.Close()) }()

	require.NoError(t, masterClient.Do(ctx, "NAMESPACE", "ADD", "test-ns", "test-token").Err())
	require.NoError(t, masterClient.Set(ctx, "default-key", "default-value", 0).Err())

	nsClient := master.NewClientWithOption(&redis.Options{Password: "test-token"})
	defer func() { require.NoError(t, nsClient.Close()) }()
	require.NoError(t, nsClient.Set(ctx, "ns-key", "ns-value", 0).Err())

	util.SlaveOf(t, slaveClient, master)
	util.WaitForOffsetSync(t, masterClient, slaveClient, 5*time.Second)

	require.Equal(t, "default-value", slaveClient.Get(ctx, "default-key").Val())
	slaveNsClient := slave.NewClientWithOption(&redis.Options{Password: "test-token"})
	defer func() { require.NoError(t, slaveNsClient.Close()) }()
	require.Equal(t, "ns-value", slaveNsClient.Get(ctx, "ns-key").Val())

	t.Run("FLUSHALL on master clears keys of every namespace on slave", func(t *testing.T) {
		require.NoError(t, masterClient.FlushAll(ctx).Err())
		util.WaitForOffsetSync(t, masterClient, slaveClient, 5*time.Second)

		require.Eventually(t, func() bool {
			masterDBSize, err := masterClient.DBSize(ctx).Result()
			require.NoError(t, err)
			slaveDBSize, err := slaveClient.DBSize(ctx).Result()
			require.NoError(t, err)
			masterNsSize, err := nsClient.DBSize(ctx).Result()
			require.NoError(t, err)
			slaveNsSize, err := slaveNsClient.DBSize(ctx).Result()
			require.NoError(t, err)
			return masterDBSize == 0 && slaveDBSize == 0 && masterNsSize == 0 && slaveNsSize == 0
		}, 5*time.Second, 100*time.Millisecond)
	})
}
