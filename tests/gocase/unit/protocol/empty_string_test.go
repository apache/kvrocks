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

package protocol

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/stretchr/testify/require"
)

// go-redis decodes a nil inside an array as "", so these tests read the raw reply to tell
// an empty string ("$0") from a nil ("$-1").
func TestEmptyStringsInArrayReplies(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	c := srv.NewTCPClient()
	defer func() { require.NoError(t, c.Close()) }()
	mustRead := func(lines ...string) {
		for _, line := range lines {
			c.MustRead(t, line)
		}
	}

	t.Run("KEYS and COMMAND GETKEYS with an empty key", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "", "v", 0).Err())
		require.NoError(t, c.WriteArgs("keys", "*"))
		mustRead("*1", "$0", "")
		require.NoError(t, c.WriteArgs("command", "getkeys", "get", ""))
		mustRead("*1", "$0", "")
	})

	t.Run("HKEYS with an empty field", func(t *testing.T) {
		require.NoError(t, rdb.HSet(ctx, "h", "", "v").Err())
		require.NoError(t, c.WriteArgs("hkeys", "h"))
		mustRead("*1", "$0", "")
	})

	t.Run("XREADGROUP and XINFO STREAM with an empty field and value", func(t *testing.T) {
		require.NoError(t, rdb.XAdd(ctx, &redis.XAddArgs{Stream: "s", ID: "1-1", Values: []string{"", ""}}).Err())
		require.NoError(t, rdb.XGroupCreate(ctx, "s", "g", "0").Err())
		require.NoError(t, c.WriteArgs("xreadgroup", "group", "g", "c", "streams", "s", ">"))
		mustRead("*1", "*2", "$1", "s", "*1", "*2", "$3", "1-1", "*2", "$0", "", "$0", "")

		require.NoError(t, c.WriteArgs("xinfo", "stream", "s"))
		for _, name := range []string{"first-entry", "last-entry"} {
			for {
				line, err := c.ReadLine()
				require.NoError(t, err)
				if line == name {
					break
				}
			}
			mustRead("*2", "$3", "1-1", "*2", "$0", "", "$0", "")
		}
	})

	t.Run("PUBSUB CHANNELS with an empty channel", func(t *testing.T) {
		sub := srv.NewTCPClient()
		defer func() { require.NoError(t, sub.Close()) }()
		require.NoError(t, sub.WriteArgs("subscribe", ""))
		for _, line := range []string{"*3", "$9", "subscribe", "$0", "", ":1"} {
			sub.MustRead(t, line)
		}
		require.NoError(t, c.WriteArgs("pubsub", "channels"))
		mustRead("*1", "$0", "")
	})
}
