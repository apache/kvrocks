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

package dump

import (
	"context"
	"fmt"
	"testing"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestDump_String(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	keyValues := map[string]string{
		"test_string_key0": "hello,world!",
		"test_string_key1": "654321",
	}
	for key, value := range keyValues {
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Set(ctx, key, value, 0).Err())
		serialized, err := rdb.Dump(ctx, key).Result()
		require.NoError(t, err)

		restoredKey := fmt.Sprintf("restore_%s", key)
		require.NoError(t, rdb.RestoreReplace(ctx, restoredKey, 0, serialized).Err())
		require.Equal(t, value, rdb.Get(ctx, restoredKey).Val())
	}
}

func TestDump_Hash(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	key := "test_hash_key"
	fields := map[string]string{
		"name":        "redis tutorial",
		"description": "redis basic commands for caching",
		"likes":       "20",
		"visitors":    "23000",
	}
	require.NoError(t, rdb.Del(ctx, key).Err())
	require.NoError(t, rdb.HMSet(ctx, key, fields).Err())
	serialized, err := rdb.Dump(ctx, key).Result()
	require.NoError(t, err)

	restoredKey := fmt.Sprintf("restore_%s", key)
	require.NoError(t, rdb.RestoreReplace(ctx, restoredKey, 0, serialized).Err())
	require.EqualValues(t, fields, rdb.HGetAll(ctx, restoredKey).Val())
}

func TestDump_ZSet(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	memberScores := []redis.Z{{Member: "kvrocks1", Score: 1}, {Member: "kvrocks2", Score: 2}, {Member: "kvrocks3", Score: 3}}
	key := "test_zset_key"
	require.NoError(t, rdb.Del(ctx, key).Err())
	require.NoError(t, rdb.ZAdd(ctx, key, memberScores...).Err())
	serialized, err := rdb.Dump(ctx, key).Result()
	require.NoError(t, err)

	restoredKey := fmt.Sprintf("restore_%s", key)
	require.NoError(t, rdb.RestoreReplace(ctx, restoredKey, 0, serialized).Err())

	require.EqualValues(t, memberScores, rdb.ZRangeWithScores(ctx, restoredKey, 0, -1).Val())
}

func TestDump_List(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	elements := []string{"kvrocks1", "kvrocks2", "kvrocks3"}
	key := "test_list_key"
	require.NoError(t, rdb.Del(ctx, key).Err())
	require.NoError(t, rdb.RPush(ctx, key, elements).Err())
	serialized, err := rdb.Dump(ctx, key).Result()
	require.NoError(t, err)
	require.Equal(t, "\x0e\x03\x15\x15\x00\x00\x00\n\x00\x00\x00\x01\x00\x00\bkvrocks1\xff\x15\x15\x00\x00\x00\n\x00\x00\x00\x01\x00\x00\bkvrocks2\xff\x15\x15\x00\x00\x00\n\x00\x00\x00\x01\x00\x00\bkvrocks3\xff\x06\x00u\xc7\x19h\x1da\xd0\xd8", serialized)

	restoredKey := fmt.Sprintf("restore_%s", key)
	require.NoError(t, rdb.RestoreReplace(ctx, restoredKey, 0, serialized).Err())
	require.EqualValues(t, elements, rdb.LRange(ctx, restoredKey, 0, -1).Val())

	//test special case
	elements = []string{"A", " ", "", util.RandString(0, 4000, util.Alpha)}
	require.NoError(t, rdb.Del(ctx, key).Err())
	require.NoError(t, rdb.RPush(ctx, key, elements).Err())
	serialized, err = rdb.Dump(ctx, key).Result()
	require.NoError(t, err)

	require.NoError(t, rdb.RestoreReplace(ctx, restoredKey, 0, serialized).Err())
	require.EqualValues(t, elements, rdb.LRange(ctx, restoredKey, 0, -1).Val())
}

func TestDump_Set(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	members := []string{"kvrocks1", "kvrocks2", "kvrocks3"}
	key := "test_set_key"
	require.NoError(t, rdb.Del(ctx, key).Err())
	require.NoError(t, rdb.SAdd(ctx, key, members).Err())
	serialized, err := rdb.Dump(ctx, key).Result()
	require.NoError(t, err)

	restoredKey := fmt.Sprintf("restore_%s", key)
	require.NoError(t, rdb.RestoreReplace(ctx, restoredKey, 0, serialized).Err())
	require.ElementsMatch(t, members, rdb.SMembers(ctx, restoredKey).Val())
}

func TestDump_Bitset(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	key := "bitsetKey1"
	require.NoError(t, rdb.SetBit(ctx, key, 1, 1).Err())
	serialized, err := rdb.Dump(ctx, key).Result()
	require.NoError(t, err)

	restoredKey := fmt.Sprintf("restore_%s", key)
	require.NoError(t, rdb.RestoreReplace(ctx, restoredKey, 0, serialized).Err())
	require.Equal(t, rdb.Get(ctx, key).Val(), rdb.Get(ctx, restoredKey).Val())
}

func TestDump_IntegerEncoding(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	values := []int64{
		0, 1, -1, 127, -128, 128, -129, 129,
		32767, -32768, 32768, -32769,
		2147483647, -2147483648, 2147483648, -2147483649,
	}
	for i, v := range values {
		key := fmt.Sprintf("key_%d", i)
		require.NoError(t, rdb.Set(ctx, key, v, 0).Err())
		serialized, err := rdb.Dump(ctx, key).Result()
		require.NoError(t, err)
		restoreKey := fmt.Sprintf("restore_%s", key)
		require.NoError(t, rdb.Restore(ctx, restoreKey, 0, serialized).Err())
		got, err := rdb.Get(ctx, restoreKey).Int64()
		require.NoError(t, err)
		require.Equal(t, v, got)
	}
}

func TestDump_NonCanonicalIntegerStrings(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	// Expected behavior matches Redis (rdbTryIntegerEncoding / string2ll, issue #3854):
	// non-canonical integer-like strings (leading zeros, "-0", etc.) must be stored
	// verbatim in the RDB payload rather than integer-encoded, so RESTORE preserves
	// exact values and does not merge distinct set/hash/zset elements.
	t.Run("string values", func(t *testing.T) {
		nonCanonical := []string{
			"00", "000", "01", "007", "02134",
			"00000000000", "00000000001",
			"-0", "-00", "-01", "-007", "-02134", "-0000000001",
			"+0", "+1", " 1", "1 ",
		}
		for i, v := range nonCanonical {
			key := fmt.Sprintf("non_canonical_str_%d", i)
			require.NoError(t, rdb.Set(ctx, key, v, 0).Err())
			serialized, err := rdb.Dump(ctx, key).Result()
			require.NoError(t, err)
			// RDBTypeString (0x00) + 6-bit length prefix + verbatim bytes (matches Redis payload).
			expectedPrefix := string([]byte{0x00, byte(len(v))}) + v
			require.Greater(t, len(serialized), len(expectedPrefix))
			require.Equal(t, expectedPrefix, serialized[:len(expectedPrefix)], "value %q should be stored verbatim", v)

			restoreKey := fmt.Sprintf("restore_%s", key)
			require.NoError(t, rdb.RestoreReplace(ctx, restoreKey, 0, serialized).Err())
			require.Equal(t, v, rdb.Get(ctx, restoreKey).Val())
		}

		// Canonical integers in 32-bit range must still use RDB integer encoding (0xc0/0xc1/0xc2).
		canonicalCases := []struct {
			val     string
			encByte byte
		}{
			{"0", 0xc0},
			{"-128", 0xc0},
			{"127", 0xc0},
			{"2134", 0xc1},
			{"-32768", 0xc1},
			{"32767", 0xc1},
			{"-2147483648", 0xc2},
			{"2147483647", 0xc2},
		}
		for i, tc := range canonicalCases {
			key := fmt.Sprintf("canonical_str_%d", i)
			require.NoError(t, rdb.Set(ctx, key, tc.val, 0).Err())
			serialized, err := rdb.Dump(ctx, key).Result()
			require.NoError(t, err)
			require.Equal(t, byte(0x00), serialized[0])
			require.Equal(t, tc.encByte, serialized[1], "canonical value %q should use integer encoding", tc.val)

			restoreKey := fmt.Sprintf("restore_%s", key)
			require.NoError(t, rdb.RestoreReplace(ctx, restoreKey, 0, serialized).Err())
			require.Equal(t, tc.val, rdb.Get(ctx, restoreKey).Val())
		}
	})

	t.Run("set members", func(t *testing.T) {
		key := "non_canonical_set"
		members := []string{"007", "7", "00", "0", "-0", "-07", "-7", "x"}
		require.NoError(t, rdb.SAdd(ctx, key, members).Err())
		serialized, err := rdb.Dump(ctx, key).Result()
		require.NoError(t, err)

		restoreKey := "restore_" + key
		require.NoError(t, rdb.RestoreReplace(ctx, restoreKey, 0, serialized).Err())
		require.ElementsMatch(t, members, rdb.SMembers(ctx, restoreKey).Val())
	})

	t.Run("hash fields and values", func(t *testing.T) {
		key := "non_canonical_hash"
		fields := map[string]string{
			"zip": "02134",
			"01":  "first",
			"1":   "second",
			"-0":  "neg_zero",
			"0":   "zero",
			"00":  "-007",
		}
		require.NoError(t, rdb.HSet(ctx, key, fields).Err())
		serialized, err := rdb.Dump(ctx, key).Result()
		require.NoError(t, err)

		restoreKey := "restore_" + key
		require.NoError(t, rdb.RestoreReplace(ctx, restoreKey, 0, serialized).Err())
		require.Equal(t, fields, rdb.HGetAll(ctx, restoreKey).Val())
	})

	t.Run("zset members", func(t *testing.T) {
		key := "non_canonical_zset"
		memberScores := []redis.Z{
			{Member: "00", Score: 1},
			{Member: "0", Score: 2},
			{Member: "-0", Score: 3},
			{Member: "007", Score: 4},
			{Member: "7", Score: 5},
		}
		require.NoError(t, rdb.ZAdd(ctx, key, memberScores...).Err())
		serialized, err := rdb.Dump(ctx, key).Result()
		require.NoError(t, err)

		restoreKey := "restore_" + key
		require.NoError(t, rdb.RestoreReplace(ctx, restoreKey, 0, serialized).Err())
		require.EqualValues(t, memberScores, rdb.ZRangeWithScores(ctx, restoreKey, 0, -1).Val())
	})

	t.Run("bitmap bytes matching non-canonical integer text", func(t *testing.T) {
		key := "non_canonical_bitmap"
		raw := "007"
		for byteIdx, b := range []byte(raw) {
			for bit := 0; bit < 8; bit++ {
				if (b & (1 << (7 - bit))) != 0 {
					require.NoError(t, rdb.SetBit(ctx, key, int64(byteIdx*8+bit), 1).Err())
				}
			}
		}
		require.Equal(t, "bitmap", rdb.Type(ctx, key).Val())
		require.Equal(t, raw, rdb.Get(ctx, key).Val())

		serialized, err := rdb.Dump(ctx, key).Result()
		require.NoError(t, err)

		restoreKey := "restore_" + key
		require.NoError(t, rdb.RestoreReplace(ctx, restoreKey, 0, serialized).Err())
		require.Equal(t, raw, rdb.Get(ctx, restoreKey).Val())
	})
}

func TestDump_SortedInt(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	key := "test_sortedint_key"
	require.NoError(t, rdb.Del(ctx, key).Err())

	require.EqualValues(t, 5, rdb.Do(ctx, "SIADD", key, 5, 12, 23, 89, 100).Val())
	require.EqualValues(t, 5, rdb.Do(ctx, "SICARD", key).Val())
	require.EqualValues(t, "sortedint", rdb.Type(ctx, key).Val())

	serialized, err := rdb.Dump(ctx, key).Result()
	require.NoError(t, err)

	restoredKey := fmt.Sprintf("restore_%s", key)
	require.NoError(t, rdb.RestoreReplace(ctx, restoredKey, 0, serialized).Err())

	require.EqualValues(t, "set", rdb.Type(ctx, restoredKey).Val())
	members := rdb.SMembers(ctx, restoredKey).Val()
	expectedMembers := []string{"5", "12", "23", "89", "100"}
	require.ElementsMatch(t, expectedMembers, members)
}
