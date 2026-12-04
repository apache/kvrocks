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

package server

import (
	"context"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/stretchr/testify/require"
)

func TestPollUpdates_CuckooFilterWithTTL(t *testing.T) {
	ctx := context.Background()

	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	const key = "cf-with-ttl"
	require.Equal(t, int64(1), rdb.Do(ctx, "CF.ADD", key, "item1").Val())
	require.NoError(t, rdb.Expire(ctx, key, time.Hour).Err())
	require.Equal(t, int64(1), rdb.Do(ctx, "CF.ADD", key, "item2").Val())

	// Writing a cuckoo filter while its key has a TTL must not break WAL extraction.
	result, err := rdb.Do(ctx, "POLLUPDATES", 0, "MAX", 100, "FORMAT", "RESP").Result()
	require.NoError(t, err)

	pollUpdates := parsePollUpdatesResult(t, result.(map[any]any), true)
	require.Len(t, pollUpdates.Updates, 1)

	commands := pollUpdates.Updates[0].(RESPFormat).Commands
	var expireCommands [][]string
	for _, command := range commands {
		if len(command) > 0 && command[0] == "PEXPIREAT" {
			expireCommands = append(expireCommands, command)
		}
	}
	require.Len(t, expireCommands, 1)
	require.Equal(t, key, expireCommands[0][1])
}
