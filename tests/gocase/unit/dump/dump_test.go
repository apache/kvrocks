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
	"encoding/hex"
	"fmt"
	"testing"
	"time"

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

func TestDump_TDigest(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	// Redis 8.0.6 DUMP after TDIGEST.CREATE src COMPRESSION 20 and TDIGEST.ADD src -5 2 3.5.
	fixture, err := hex.DecodeString("07814c3212f9360f10000400000000000034400400000000000014c0040000000000000c" +
		"400240820203020002010400000000000008400400000000000000000400000000000014" +
		"c0040000000000000040040000000000000c4004000000000000f03f04000000000000f0" +
		"3f04000000000000f03f000c00c86b5295217d1644")
	require.NoError(t, err)
	require.NoError(t, rdb.TDigestCreateWithCompression(ctx, "src", 20).Err())
	require.NoError(t, rdb.TDigestAdd(ctx, "src", -5, 2, 3.5).Err())
	before, err := rdb.TDigestInfo(ctx, "src").Result()
	require.NoError(t, err)
	require.EqualValues(t, 3, before.UnmergedNodes)

	payload, err := rdb.Dump(ctx, "src").Result()
	require.NoError(t, err)
	// The two-byte RDB version and eight-byte checksum depend on the server.
	require.Len(t, payload, len(fixture))
	require.Equal(t, fixture[:len(fixture)-10], []byte(payload[:len(payload)-10]))
	after, err := rdb.TDigestInfo(ctx, "src").Result()
	require.NoError(t, err)
	require.Equal(t, before, after)

	for key, data := range map[string]string{"copy": payload, "redis": string(fixture)} {
		require.NoError(t, rdb.Restore(ctx, key, 0, data).Err())
		info, err := rdb.TDigestInfo(ctx, key).Result()
		require.NoError(t, err)
		require.EqualValues(t, 20, info.Compression)
		require.EqualValues(t, 3, info.Observations)
		require.EqualValues(t, 0, info.UnmergedNodes)
		values, err := rdb.TDigestQuantile(ctx, key, 0, 0.5, 1).Result()
		require.NoError(t, err)
		require.Equal(t, []float64{-5, 2, 3.5}, values)
		require.NoError(t, rdb.TDigestAdd(ctx, key, 7).Err())
		maximum, err := rdb.TDigestMax(ctx, key).Result()
		require.NoError(t, err)
		require.Equal(t, 7.0, maximum)
	}

	t.Run("single observation from Redis 8.0.6", func(t *testing.T) {
		// RedisBloom 8.0 saves a lone observation in min and max, without a centroid.
		data, err := hex.DecodeString("07814c3212f9360f1000040000000000005940040000000000000440040000000000000440" +
			"02426202000201020004000000000000000004000000000000f03f000c00a43304692d8943ef")
		require.NoError(t, err)
		require.NoError(t, rdb.Restore(ctx, "single", 0, string(data)).Err())
		values, err := rdb.TDigestQuantile(ctx, "single", 0, 0.5, 1).Result()
		require.NoError(t, err)
		require.Equal(t, []float64{2.5, 2.5, 2.5}, values)
	})

	t.Run("empty digest with large compression", func(t *testing.T) {
		require.NoError(t, rdb.TDigestCreateWithCompression(ctx, "empty", 1000).Err())
		data, err := rdb.Dump(ctx, "empty").Result()
		require.NoError(t, err)
		require.NoError(t, rdb.Restore(ctx, "empty-copy", time.Minute, data).Err())
		info, err := rdb.TDigestInfo(ctx, "empty-copy").Result()
		require.NoError(t, err)
		require.EqualValues(t, 1000, info.Compression)
		require.Zero(t, info.Observations)
		require.Positive(t, rdb.PTTL(ctx, "empty-copy").Val())
		require.NoError(t, rdb.TDigestAdd(ctx, "empty-copy", 1).Err())
	})

	t.Run("merged centroids and buffered observations", func(t *testing.T) {
		require.NoError(t, rdb.TDigestCreateWithCompression(ctx, "mixed", 10).Err())
		input := make([]float64, 100)
		for i := range input {
			input[i] = float64(i)
		}
		require.NoError(t, rdb.TDigestAdd(ctx, "mixed", input...).Err())
		require.NoError(t, rdb.TDigestAdd(ctx, "mixed", -1, 100).Err())
		info, err := rdb.TDigestInfo(ctx, "mixed").Result()
		require.NoError(t, err)
		require.Positive(t, info.MergedNodes)
		require.EqualValues(t, 2, info.UnmergedNodes)
		data, err := rdb.Dump(ctx, "mixed").Result()
		require.NoError(t, err)
		require.NoError(t, rdb.Restore(ctx, "mixed-copy", 0, data).Err())
		expected, err := rdb.TDigestQuantile(ctx, "mixed", 0, 0.5, 1).Result()
		require.NoError(t, err)
		actual, err := rdb.TDigestQuantile(ctx, "mixed-copy", 0, 0.5, 1).Result()
		require.NoError(t, err)
		require.Equal(t, expected, actual)
	})
}
