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
	"sort"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestExpire(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("EXPIRE - set timeouts multiple times", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "x", "foobar", 0).Err())
		require.True(t, rdb.Expire(ctx, "x", 5*time.Second).Val())
		util.BetweenValues(t, rdb.TTL(ctx, "x").Val(), 4*time.Second, 5*time.Second)
		require.True(t, rdb.Expire(ctx, "x", 10*time.Second).Val())
		util.BetweenValues(t, rdb.TTL(ctx, "x").Val().Seconds(), 9, 10)
		require.NoError(t, rdb.Expire(ctx, "x", 2*time.Second).Err())
	})

	t.Run("EXPIRE - It should be still possible to read 'x'", func(t *testing.T) {
		require.Equal(t, "foobar", rdb.Get(ctx, "x").Val())
	})

	t.Run("EXPIRE - After 3.1 seconds the key should no longer be here", func(t *testing.T) {
		time.Sleep(3100 * time.Millisecond)
		require.Equal(t, "", rdb.Get(ctx, "x").Val())
		require.EqualValues(t, 0, rdb.Exists(ctx, "x").Val())
	})

	t.Run("EXPIRE - write on expire should work", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, "x").Err())
		require.NoError(t, rdb.LPush(ctx, "x", "foo").Err())
		require.NoError(t, rdb.Expire(ctx, "x", 1000*time.Second).Err())
		require.NoError(t, rdb.LPush(ctx, "x", "bar").Err())
		require.Equal(t, []string{"bar", "foo"}, rdb.LRange(ctx, "x", 0, -1).Val())
	})

	t.Run("EXPIREAT - Check for EXPIRE alike behavior", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, "x").Err())
		require.NoError(t, rdb.Set(ctx, "x", "foo", 0).Err())
		require.NoError(t, rdb.ExpireAt(ctx, "x", time.Now().Add(15*time.Second)).Err())
		util.BetweenValues(t, rdb.TTL(ctx, "x").Val(), 13*time.Second, 16*time.Second)
	})

	t.Run("EXPIRETIME  - Check for EXPRIRETIME alike behavior", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, "x").Err())
		require.NoError(t, rdb.Set(ctx, "x", "foo", 0).Err())

		require.NoError(t, rdb.ExpireTime(ctx, "x").Err())
		require.Equal(t, int64(-1), rdb.ExpireTime(ctx, "x").Val().Nanoseconds())

		expireTime := time.Unix(time.Now().Unix()+1, 0)
		require.NoError(t, rdb.ExpireAt(ctx, "x", time.Unix(time.Now().Unix()+1, 0)).Err())
		require.NoError(t, rdb.ExpireTime(ctx, "x").Err())
		require.Equal(t, expireTime.UnixMilli(), rdb.ExpireTime(ctx, "x").Val().Milliseconds())

		require.NoError(t, rdb.ExpireTime(ctx, "x_key_no_exist").Err())
		require.Equal(t, int64(-2), rdb.ExpireTime(ctx, "x_key_no_exist").Val().Nanoseconds())

		time.Sleep(1001 * time.Millisecond)
		require.NoError(t, rdb.ExpireTime(ctx, "x").Err())
		require.Equal(t, int64(-2), rdb.ExpireTime(ctx, "x").Val().Nanoseconds())
	})

	t.Run("PEXPIRETIME  - Check for PEXPRIRETIME alike behavior", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, "x").Err())
		require.NoError(t, rdb.Set(ctx, "x", "foo", 0).Err())

		require.NoError(t, rdb.PExpireTime(ctx, "x").Err())
		require.Equal(t, int64(-1), rdb.PExpireTime(ctx, "x").Val().Nanoseconds())

		expireTime := time.Unix(time.Now().Unix()+1, 0)
		require.NoError(t, rdb.PExpireAt(ctx, "x", expireTime).Err())
		require.NoError(t, rdb.PExpireTime(ctx, "x").Err())
		require.Equal(t, expireTime.UnixMilli(), rdb.PExpireTime(ctx, "x").Val().Milliseconds())

		expireTime = time.UnixMilli(time.Now().Unix()*1000 + 1456)
		require.NoError(t, rdb.PExpireAt(ctx, "x", expireTime).Err())
		require.NoError(t, rdb.PExpireTime(ctx, "x").Err())
		require.GreaterOrEqual(t, expireTime.UnixMilli(), rdb.PExpireTime(ctx, "x").Val().Milliseconds())
		require.LessOrEqual(t, (expireTime.UnixMilli()+499)/1000*1000, rdb.PExpireTime(ctx, "x").Val().Milliseconds())

		expireTime = time.UnixMilli(time.Now().Unix()*1000 + 1789)
		require.NoError(t, rdb.PExpireAt(ctx, "x", expireTime).Err())
		require.NoError(t, rdb.PExpireTime(ctx, "x").Err())
		require.LessOrEqual(t, expireTime.UnixMilli(), rdb.PExpireTime(ctx, "x").Val().Milliseconds())
		require.GreaterOrEqual(t, (expireTime.UnixMilli()+499)/1000*1000, rdb.PExpireTime(ctx, "x").Val().Milliseconds())

		require.NoError(t, rdb.PExpireTime(ctx, "x_key_no_exist").Err())
		require.Equal(t, int64(-2), rdb.PExpireTime(ctx, "x_key_no_exist").Val().Nanoseconds())

		time.Sleep(2000 * time.Millisecond)
		require.NoError(t, rdb.PExpireTime(ctx, "x").Err())
		require.Equal(t, int64(-2), rdb.PExpireTime(ctx, "x").Val().Nanoseconds())
	})

	t.Run("SETEX - Set + Expire combo operation. Check for TTL", func(t *testing.T) {
		require.NoError(t, rdb.SetEx(ctx, "x", "test", 12*time.Second).Err())
		util.BetweenValues(t, rdb.TTL(ctx, "x").Val(), 10*time.Second, 12*time.Second)
	})

	t.Run("SETEX - Check value", func(t *testing.T) {
		require.Equal(t, "test", rdb.Get(ctx, "x").Val())
	})

	t.Run("SETEX - Overwrite old key", func(t *testing.T) {
		require.NoError(t, rdb.SetEx(ctx, "y", "foo", 1*time.Second).Err())
		require.Equal(t, "foo", rdb.Get(ctx, "y").Val())
	})

	t.Run("SETEX - Wait for the key to expire", func(t *testing.T) {
		time.Sleep(2100 * time.Millisecond)
		require.Equal(t, "", rdb.Get(ctx, "y").Val())
	})

	t.Run("SETEX - Wrong time parameter", func(t *testing.T) {
		util.ErrorRegexp(t, rdb.SetEx(ctx, "z", "foo", -10).Err(), ".*invalid expire*.")
	})

	t.Run("PERSIST can undo an EXPIRE", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "x", "foo", 0).Err())
		require.NoError(t, rdb.Expire(ctx, "x", 12*time.Second).Err())
		util.BetweenValues(t, rdb.TTL(ctx, "x").Val(), 10*time.Second, 12*time.Second)
		require.True(t, rdb.Persist(ctx, "x").Val())
		require.EqualValues(t, -1, rdb.TTL(ctx, "x").Val())
		require.Equal(t, "foo", rdb.Get(ctx, "x").Val())
	})

	t.Run("PERSIST returns 0 against non existing or non volatile keys", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "x", "foo", 0).Err())
		require.False(t, rdb.Persist(ctx, "foo").Val())
		require.False(t, rdb.Persist(ctx, "nokeyatall").Val())
	})

	t.Run("EXPIRE precision is now the millisecond", func(t *testing.T) {
		util.RetryEventually(t, func() bool {
			require.NoError(t, rdb.Del(ctx, "x").Err())
			require.NoError(t, rdb.SetEx(ctx, "x", "somevalue", 1500*time.Millisecond).Err())
			time.Sleep(50 * time.Millisecond)
			a := rdb.Get(ctx, "x").Val()
			time.Sleep(2000 * time.Millisecond)
			b := rdb.Get(ctx, "x").Val()
			return a == "somevalue" && b == ""
		}, 3)
	})

	t.Run("PEXPIRE can set sub-second expires", func(t *testing.T) {
		util.RetryEventually(t, func() bool {
			require.NoError(t, rdb.Del(ctx, "x").Err())
			require.NoError(t, rdb.Set(ctx, "x", "somevalue", 0).Err())
			require.NoError(t, rdb.PExpire(ctx, "x", 1500*time.Millisecond).Err())
			time.Sleep(50 * time.Millisecond)
			a := rdb.Get(ctx, "x").Val()
			time.Sleep(2000 * time.Millisecond)
			b := rdb.Get(ctx, "x").Val()
			return a == "somevalue" && b == ""
		}, 3)
	})

	t.Run("PEXPIREAT can set sub-second expires", func(t *testing.T) {
		util.RetryEventually(t, func() bool {
			require.NoError(t, rdb.Del(ctx, "x").Err())
			require.NoError(t, rdb.Set(ctx, "x", "somevalue", 0).Err())
			require.NoError(t, rdb.PExpireAt(ctx, "x", time.UnixMilli(time.Now().Unix()*1000+1500)).Err())
			time.Sleep(50 * time.Millisecond)
			a := rdb.Get(ctx, "x").Val()
			time.Sleep(2000 * time.Millisecond)
			b := rdb.Get(ctx, "x").Val()
			return a == "somevalue" && b == ""
		}, 3)
	})

	t.Run("PSETEX can set sub-second expires", func(t *testing.T) {
		util.RetryEventually(t, func() bool {
			require.NoError(t, rdb.Del(ctx, "x").Err())
			require.NoError(t, rdb.Set(ctx, "x", "somevalue", 1500*time.Millisecond).Err())
			time.Sleep(50 * time.Millisecond)
			a := rdb.Get(ctx, "x").Val()
			time.Sleep(2000 * time.Millisecond)
			b := rdb.Get(ctx, "x").Val()
			return a == "somevalue" && b == ""
		}, 3)
	})

	t.Run("TTL returns time to live in seconds", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, "x").Err())
		require.NoError(t, rdb.SetEx(ctx, "x", "somevalue", 10*time.Second).Err())
		util.BetweenValues(t, rdb.TTL(ctx, "x").Val(), 8*time.Second, 10*time.Second)
	})

	t.Run("PTTL returns time to live in milliseconds", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, "x").Err())
		require.NoError(t, rdb.SetEx(ctx, "x", "somevalue", 2*time.Second).Err())
		util.BetweenValues(t, rdb.PTTL(ctx, "x").Val(), 500*time.Millisecond, 2500*time.Millisecond)
	})

	t.Run("TTL / PTTL return -1 if key has no expire", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, "x").Err())
		require.NoError(t, rdb.Set(ctx, "x", "hello", 0).Err())
		require.EqualValues(t, -1, rdb.TTL(ctx, "x").Val())
		require.EqualValues(t, -1, rdb.PTTL(ctx, "x").Val())
	})

	t.Run("TTL / PTTL return -2 if key does not exit", func(t *testing.T) {
		require.NoError(t, rdb.Del(ctx, "x").Err())
		require.EqualValues(t, -2, rdb.TTL(ctx, "x").Val())
		require.EqualValues(t, -2, rdb.PTTL(ctx, "x").Val())
	})

	t.Run("Redis should actively expire keys incrementally", func(t *testing.T) {
		require.NoError(t, rdb.FlushDB(ctx).Err())
		require.NoError(t, rdb.Do(ctx, "PSETEX", "key1", 1500, "a").Err())
		require.NoError(t, rdb.Do(ctx, "PSETEX", "key2", 1500, "a").Err())
		require.NoError(t, rdb.Do(ctx, "PSETEX", "key3", 1500, "a").Err())
		require.NoError(t, rdb.Do(ctx, "DBSIZE", "scan").Err())
		time.Sleep(50 * time.Millisecond)
		require.EqualValues(t, 3, rdb.DBSize(ctx).Val())
		time.Sleep(2000 * time.Millisecond)
		require.NoError(t, rdb.Do(ctx, "DBSIZE", "scan").Err())
		time.Sleep(100 * time.Millisecond)
		require.EqualValues(t, 0, rdb.DBSize(ctx).Val())
	})

	t.Run("5 keys in, 5 keys out", func(t *testing.T) {
		require.NoError(t, rdb.FlushDB(ctx).Err())
		require.NoError(t, rdb.Set(ctx, "a", "c", 0).Err())
		require.NoError(t, rdb.Expire(ctx, "a", 5*time.Second).Err())
		require.NoError(t, rdb.Set(ctx, "t", "c", 0).Err())
		require.NoError(t, rdb.Set(ctx, "e", "c", 0).Err())
		require.NoError(t, rdb.Set(ctx, "s", "c", 0).Err())
		require.NoError(t, rdb.Set(ctx, "foo", "b", 0).Err())
		res := rdb.Keys(ctx, "*").Val()
		sort.Strings(res)
		require.Equal(t, []string{"a", "e", "foo", "s", "t"}, res)
	})

	t.Run("EXPIRE with empty string as TTL should report an error", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "foo", "bar", 0).Err())
		util.ErrorRegexp(t, rdb.Do(ctx, "expire", "foo", "").Err(), ".*not started as an integer*.")
	})

}

func TestExpireOverflowAndImmediateDelete(t *testing.T) {
	srv := util.StartServer(t, map[string]string{"notify-keyspace-events": "KEg"})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	pubsub := rdb.PSubscribe(ctx, "__keyspace@0__:*", "__keyevent@0__:*")
	defer func() { require.NoError(t, pubsub.Close()) }()
	for range 2 {
		msg, err := pubsub.ReceiveTimeout(ctx, 2*time.Second)
		require.NoError(t, err)
		require.IsType(t, &redis.Subscription{}, msg)
	}

	expectDelEvents := func(key string) {
		t.Helper()
		msg, err := pubsub.ReceiveTimeout(ctx, 2*time.Second)
		require.NoError(t, err)
		m, ok := msg.(*redis.Message)
		require.Truef(t, ok, "expected *redis.Message, got %T", msg)
		require.Equal(t, "__keyspace@0__:"+key, m.Channel)
		require.Equal(t, "del", m.Payload)

		msg, err = pubsub.ReceiveTimeout(ctx, 2*time.Second)
		require.NoError(t, err)
		m, ok = msg.(*redis.Message)
		require.Truef(t, ok, "expected *redis.Message, got %T", msg)
		require.Equal(t, "__keyevent@0__:del", m.Channel)
		require.Equal(t, key, m.Payload)
	}

	expectNoEvents := func() {
		t.Helper()
		_, err := pubsub.ReceiveTimeout(ctx, 300*time.Millisecond)
		require.Error(t, err)
	}

	t.Run("EXPIREAT rejects a timestamp whose milliseconds overflow", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "k", "v", 0).Err())
		util.ErrorRegexp(t, rdb.Do(ctx, "EXPIREAT", "k", "2305843009213693952").Err(), ".*invalid expire time.*")
		require.Equal(t, time.Duration(-1), rdb.TTL(ctx, "k").Val())
		require.Equal(t, "v", rdb.Get(ctx, "k").Val())
		expectNoEvents()
	})

	t.Run("EXPIRE rejects INT64_MAX instead of wrapping into the past", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "k", "v", 0).Err())
		util.ErrorRegexp(t, rdb.Do(ctx, "EXPIRE", "k", "9223372036854775807").Err(), ".*invalid expire time.*")
		require.Equal(t, "v", rdb.Get(ctx, "k").Val())
		require.Equal(t, time.Duration(-1), rdb.TTL(ctx, "k").Val())
		expectNoEvents()
	})

	t.Run("PEXPIRE rejects a sum with the current time that overflows", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "k", "v", 0).Err())
		util.ErrorRegexp(t, rdb.Do(ctx, "PEXPIRE", "k", "9223372036854775807").Err(), ".*invalid expire time.*")
		require.Equal(t, "v", rdb.Get(ctx, "k").Val())
		expectNoEvents()
	})

	t.Run("EXPIRE with 0 deletes the key and publishes del", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "k", "v", 0).Err())
		require.True(t, rdb.Expire(ctx, "k", 0).Val())
		require.Equal(t, int64(0), rdb.Exists(ctx, "k").Val())
		expectDelEvents("k")
	})

	t.Run("past absolute and relative times delete the key and publish del", func(t *testing.T) {
		cases := []struct {
			name string
			args []interface{}
		}{
			{"EXPIREAT 0", []interface{}{"EXPIREAT", "k", "0"}},
			{"EXPIREAT past", []interface{}{"EXPIREAT", "k", "1"}},
			{"PEXPIREAT past", []interface{}{"PEXPIREAT", "k", "1"}},
			{"PEXPIRE negative", []interface{}{"PEXPIRE", "k", "-1000"}},
			{"EXPIRE negative", []interface{}{"EXPIRE", "k", "-1"}},
		}
		for _, c := range cases {
			require.NoError(t, rdb.Set(ctx, "k", "v", 0).Err(), c.name)
			require.Equal(t, int64(1), rdb.Do(ctx, c.args...).Val(), c.name)
			require.Equal(t, int64(0), rdb.Exists(ctx, "k").Val(), c.name)
			expectDelEvents("k")
		}
	})

	t.Run("immediate expire on a missing key returns 0 and publishes nothing", func(t *testing.T) {
		require.False(t, rdb.Expire(ctx, "missing", 0).Val())
		expectNoEvents()
	})

	t.Run("future expire keeps the key without publishing", func(t *testing.T) {
		require.NoError(t, rdb.Set(ctx, "k", "v", 0).Err())
		require.True(t, rdb.Expire(ctx, "k", 100*time.Second).Val())
		require.Greater(t, rdb.TTL(ctx, "k").Val(), 90*time.Second)
		expectNoEvents()
	})
}
