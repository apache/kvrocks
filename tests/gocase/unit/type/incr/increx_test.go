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

package incr

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestIncrEX(t *testing.T) {
	configsMatrix, err := util.GenerateConfigsMatrix([]util.ConfigOptions{
		{Name: "txn-context-enabled", Options: []string{"yes", "no"}},
		{Name: "resp3-enabled", Options: []string{"yes", "no"}},
	})
	require.NoError(t, err)

	for _, configs := range configsMatrix {
		testIncrEX(t, configs)
	}
}

func testIncrEX(t *testing.T, configs util.KvrocksServerConfigs) {
	srv := util.StartServer(t, configs)
	defer srv.Close()
	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	const key = "increx"
	do := func(args ...interface{}) *redis.Cmd {
		return rdb.Do(ctx, append([]interface{}{"INCREX", key}, args...)...)
	}
	requireInts := func(t *testing.T, value, applied int64, args ...interface{}) {
		t.Helper()
		require.Equal(t, []interface{}{value, applied}, do(args...).Val())
	}
	requireFloats := func(t *testing.T, value, applied float64, args ...interface{}) {
		t.Helper()
		got, err := do(args...).Slice()
		require.NoError(t, err)
		require.Len(t, got, 2)
		for i, expected := range []float64{value, applied} {
			// Doubles are bulk strings in RESP2 and have their own type in RESP3
			actual, err := strconv.ParseFloat(fmt.Sprint(got[i]), 64)
			require.NoError(t, err)
			require.InDelta(t, expected, actual, util.DefaultDelta)
		}
	}

	t.Run("INCREX with BYINT", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, key).Err())
		requireInts(t, 1, 1)
		requireInts(t, 6, 5, "BYINT", 5)
		requireInts(t, -4, -10, "byint", -10)
		require.Equal(t, "-4", rdb.Get(ctx, key).Val())
	})

	t.Run("INCREX with BYINT and bounds", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, key).Err())
		requireInts(t, 0, 0, "BYINT", 15, "UBOUND", 10)
		requireInts(t, 0, 0, "BYINT", 5, "LBOUND", 10)
		require.EqualValues(t, 0, rdb.Exists(ctx, key).Val())

		requireInts(t, 10, 10, "BYINT", 10, "UBOUND", 10)
		requireInts(t, 10, 0, "UBOUND", 10)
		requireInts(t, 0, -10, "BYINT", -10, "LBOUND", 0)
		requireInts(t, 0, 0, "BYINT", -1, "LBOUND", 0)
		requireInts(t, 10, 10, "BYINT", 15, "LBOUND", 0, "UBOUND", 10, "SATURATE")
		requireInts(t, 0, -10, "SATURATE", "UBOUND", 10, "LBOUND", 0, "BYINT", -15)

		// The current value is already out of bounds
		require.NoError(t, rdb.Set(ctx, key, 50, 0).Err())
		requireInts(t, 50, 0, "BYINT", 5, "UBOUND", 30)
		requireInts(t, 30, -20, "BYINT", 5, "UBOUND", 30, "SATURATE")
		requireInts(t, 15, -15, "BYINT", -15, "UBOUND", 20)
	})

	t.Run("INCREX with BYINT overflow", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, key, strconv.Itoa(math.MaxInt64-7), 0).Err())
		requireInts(t, math.MaxInt64-7, 0, "BYINT", math.MaxInt64)
		requireInts(t, math.MaxInt64, 7, "BYINT", math.MaxInt64, "SATURATE")
		util.ErrorRegexp(t, do("UBOUND", math.MinInt64, "SATURATE").Err(), ".*applied increment would overflow.*")

		require.NoError(t, rdb.Set(ctx, key, strconv.Itoa(math.MinInt64+8), 0).Err())
		requireInts(t, math.MinInt64+8, 0, "BYINT", math.MinInt64)
		requireInts(t, math.MinInt64, -8, "BYINT", math.MinInt64, "SATURATE")
	})

	t.Run("INCREX with BYFLOAT", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, key).Err())
		requireFloats(t, 0, 0, "BYFLOAT", 15.5, "UBOUND", 10)
		require.EqualValues(t, 0, rdb.Exists(ctx, key).Val())

		requireFloats(t, 1.5, 1.5, "BYFLOAT", 1.5)
		requireFloats(t, 1.75, 0.25, "BYFLOAT", 0.25)
		require.Equal(t, "1.75", rdb.Get(ctx, key).Val())
		requireFloats(t, 1.75, 0, "UBOUND", 2.5, "BYFLOAT", 1)
		requireFloats(t, 2.5, 0.75, "UBOUND", 2.5, "BYFLOAT", 1, "SATURATE")
		requireFloats(t, -5.5, -8, "BYFLOAT", -100, "LBOUND", -5.5, "SATURATE")
	})

	t.Run("INCREX reply type of BYFLOAT", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, key).Err())
		var expected interface{} = "0.5"
		if configs["resp3-enabled"] == "yes" {
			expected = 0.5
		}
		require.Equal(t, []interface{}{expected, expected}, do("BYFLOAT", 0.5).Val())
	})

	t.Run("INCREX with expiration", func(t *testing.T) {
		for _, args := range [][]interface{}{
			{"EX", 100},
			{"PX", 100000},
			{"EXAT", time.Now().Unix() + 100},
			{"PXAT", time.Now().UnixMilli() + 100000},
		} {
			require.NoError(t, rdb.Del(ctx, key).Err())
			requireInts(t, 1, 1, args...)
			util.BetweenValues(t, rdb.TTL(ctx, key).Val(), 50*time.Second, 101*time.Second)
			requireInts(t, 2, 1)
			util.BetweenValues(t, rdb.TTL(ctx, key).Val(), 50*time.Second, 101*time.Second)
			requireInts(t, 3, 1, "PERSIST")
			require.EqualValues(t, -1, rdb.TTL(ctx, key).Val())
		}
	})

	t.Run("INCREX with expiration in the past", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, key, 10, 0).Err())
		requireInts(t, 11, 1, "EXAT", 1)
		require.EqualValues(t, 0, rdb.Exists(ctx, key).Val())
		requireInts(t, 1, 1)

		// ENX ignores the new expiration because the key already has a TTL
		require.NoError(t, rdb.Set(ctx, key, 10, 100*time.Second).Err())
		requireInts(t, 11, 1, "ENX", "EXAT", 1)
		util.BetweenValues(t, rdb.TTL(ctx, key).Val(), 50*time.Second, 100*time.Second)
	})

	t.Run("INCREX in MULTI and Lua scripts", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, key).Err())
		cmds, err := rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.Do(ctx, "INCREX", key, "EX", 100, "BYINT", 4)
			pipe.Do(ctx, "INCREX", key, "UBOUND", 5)
			pipe.Do(ctx, "INCREX", key, "UBOUND", 5)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, cmds, 3)
		for i, expected := range [][]interface{}{{int64(4), int64(4)}, {int64(5), int64(1)}, {int64(5), int64(0)}} {
			require.Equal(t, expected, cmds[i].(*redis.Cmd).Val())
		}
		util.BetweenValues(t, rdb.TTL(ctx, key).Val(), 50*time.Second, 100*time.Second)

		require.Equal(t, []interface{}{int64(8), int64(3)},
			rdb.Eval(ctx, "return redis.call('INCREX', KEYS[1], 'BYINT', 3)", []string{key}).Val())
	})

	t.Run("INCREX as a fixed window rate limiter", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, key).Err())
		requireInts(t, 1, 1, "UBOUND", 2, "EX", 100, "ENX")
		// ENX doesn't extend the window, and neither does a rejected operation
		requireInts(t, 2, 1, "UBOUND", 2, "EX", 1000, "ENX")
		requireInts(t, 2, 0, "UBOUND", 2, "EX", 1000)
		util.BetweenValues(t, rdb.TTL(ctx, key).Val(), 50*time.Second, 100*time.Second)
	})

	t.Run("INCREX with invalid arguments", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, key, 1, 0).Err())
		for _, args := range [][]interface{}{
			{"FOO"},
			{"BYINT"},
			{"UBOUND"},
			{"BYINT", 1, "BYFLOAT", 1.5},
			{"BYINT", 1, "BYINT", 2},
			{"LBOUND", 0, "LBOUND", 1},
			{"UBOUND", 9, "UBOUND", 8},
			{"SATURATE", "SATURATE"},
			{"ENX", "ENX", "EX", 10},
			{"EX", 10, "EX", 20},
			{"EX", 10, "PX", 5000},
			{"EX", 10, "PERSIST"},
			{"PERSIST", "PERSIST"},
			{"PERSIST", "ENX"},
			{"ENX", "PERSIST"},
		} {
			require.ErrorContains(t, do(args...).Err(), "syntax error", "%v", args)
		}
		require.ErrorContains(t, rdb.Do(ctx, "INCREX").Err(), "wrong number of arguments")
		require.ErrorContains(t, do("ENX").Err(), "ENX flag requires an expiration")
		require.ErrorContains(t, do("BYINT", 1.5).Err(), "Increment is not an integer")
		require.ErrorContains(t, do("BYFLOAT", "abc").Err(), "Increment is not a valid float")
		require.ErrorContains(t, do("BYFLOAT", "nan").Err(), "Increment is not a valid float")
		require.ErrorContains(t, do("BYFLOAT", "inf").Err(), "BYFLOAT increment cannot be Infinity")
		require.ErrorContains(t, do("UBOUND", 1.5).Err(), "UBOUND is not an integer")
		require.ErrorContains(t, do("LBOUND", 10, "UBOUND", 5).Err(), "LBOUND can't be greater than UBOUND")
		require.Error(t, do("EX", 0).Err())
		require.Error(t, do("PX", -1).Err())
		require.Equal(t, "1", rdb.Get(ctx, key).Val())
	})

	t.Run("INCREX against invalid values", func(t *testing.T) {
		for _, value := range []string{"abc", "", " 1", "1 "} {
			require.NoError(t, rdb.Set(ctx, key, value, 0).Err())
			require.ErrorContains(t, do().Err(), "value is not an integer")
			require.ErrorContains(t, do("BYFLOAT", 1).Err(), "value is not a valid float")
		}
		require.NoError(t, rdb.Set(ctx, key, "inf", 0).Err())
		require.ErrorContains(t, do("BYFLOAT", 1).Err(), "value cannot be Infinity")

		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.RPush(ctx, key, 1).Err())
		require.ErrorContains(t, do().Err(), "WRONGTYPE")
		require.ErrorContains(t, do("BYFLOAT", 1).Err(), "WRONGTYPE")
	})
}
