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

package expire

import (
	"context"
	"testing"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/stretchr/testify/require"
)

func TestImmediateExpire(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	for _, cmd := range []string{"EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"} {
		t.Run(cmd, func(t *testing.T) {
			for _, value := range []int64{-2_000_000_000, -2_000_000_000_000, -1, 0} {
				require.NoError(t, rdb.Set(ctx, "key", "v", 0).Err())
				result, err := rdb.Do(ctx, cmd, "key", value).Int64()
				require.NoError(t, err)
				require.EqualValues(t, 1, result)
				exists, err := rdb.Exists(ctx, "key").Result()
				require.NoError(t, err)
				require.Zero(t, exists, "%s key %d", cmd, value)

				result, err = rdb.Do(ctx, cmd, "key", value).Int64()
				require.NoError(t, err)
				require.Zero(t, result)
			}
		})
	}

	t.Run("overflow leaves the key unchanged", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "key", "v", 0).Err())
		for _, cmd := range []string{"EXPIRE", "EXPIREAT", "PEXPIRE"} {
			require.ErrorContains(t, rdb.Do(ctx, cmd, "key", "9223372036854775807").Err(), "invalid expire time")
		}
		require.ErrorContains(t, rdb.Do(ctx, "EXPIRE", "key", "-9223372036854775808").Err(), "invalid expire time")
		require.EqualValues(t, -1, rdb.TTL(ctx, "key").Val())
	})
}
