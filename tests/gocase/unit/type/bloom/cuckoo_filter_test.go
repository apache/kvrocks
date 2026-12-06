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

package bloom

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func requireWrongType(t *testing.T, err error) {
	t.Helper()
	require.ErrorContains(t, err, "WRONGTYPE")
	require.True(t, strings.HasPrefix(err.Error(), "WRONGTYPE"), "unexpected error prefix: %v", err)
}

func TestCuckooFilter(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()
	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("Add creates filter", func(t *testing.T) {
		key := "test_cuckoo_filter_add_create"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "item").Val())
		require.Equal(t, "MBbloomCF", rdb.Type(ctx, key).Val())
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err(), "already exists")
	})

	t.Run("Wrong type", func(t *testing.T) {
		key := "test_cuckoo_filter_wrong_type"
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.add", key, "item").Err())
	})

	t.Run("CF.EXISTS missing key returns false", func(t *testing.T) {
		key := "test_cuckoo_filter_exists_missing_key"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, false, rdb.Do(ctx, "cf.exists", key, "item").Val())
	})

	t.Run("CF.EXISTS existing and absent item", func(t *testing.T) {
		key := "test_cuckoo_filter_exists_items"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "present").Val())
		require.Equal(t, true, rdb.Do(ctx, "cf.exists", key, "present").Val())
		require.Equal(t, false, rdb.Do(ctx, "cf.exists", key, "absent").Val())
	})

	t.Run("CF.MEXISTS returns ordered booleans", func(t *testing.T) {
		key := "test_cuckoo_filter_mexists_ordered"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "alpha").Val())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "gamma").Val())
		require.Equal(t, []interface{}{true, false, true}, rdb.Do(ctx, "cf.mexists", key, "alpha", "beta", "gamma").Val())
	})

	t.Run("CF.EXISTS wrong type returns WRONGTYPE", func(t *testing.T) {
		key := "test_cuckoo_filter_exists_wrong_type"
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.exists", key, "item").Err())
	})

	t.Run("CF.MEXISTS wrong type returns WRONGTYPE", func(t *testing.T) {
		key := "test_cuckoo_filter_mexists_wrong_type"
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.mexists", key, "item1", "item2").Err())
	})

	t.Run("CF.EXISTS and CF.MEXISTS wrong number of arguments", func(t *testing.T) {
		require.Error(t, rdb.Do(ctx, "cf.exists").Err())
		require.Error(t, rdb.Do(ctx, "cf.exists", "key_only").Err())
		require.Error(t, rdb.Do(ctx, "cf.exists", "key", "item1", "item2").Err())
		require.Error(t, rdb.Do(ctx, "cf.mexists").Err())
		require.Error(t, rdb.Do(ctx, "cf.mexists", "key_only").Err())
	})

	t.Run("Reserve expansion", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "cf.reserve", "test_cuckoo_filter_expansion_256", "1000", "EXPANSION", "256").Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", "test_cuckoo_filter_expansion_max", "1000", "EXPANSION", "32768").Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "test_cuckoo_filter_expansion_too_large", "1000", "EXPANSION", "32769").Err(), "expansion must be between 0 and 32768")
	})

	t.Run("Reserve creates cuckoo filter type", func(t *testing.T) {
		key := "test_cuckoo_filter_reserve_type"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		require.Equal(t, "MBbloomCF", rdb.Type(ctx, key).Val())
	})

	t.Run("Reserve invalid capacity", func(t *testing.T) {
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_cap_str", "abc").Err(), "invalid capacity")
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_cap_neg", "-1").Err(), "invalid capacity")
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_cap_zero", "0").Err(), "capacity must be larger than 0")
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_cap_one", "1").Err(), "capacity must be at least 2")
	})

	t.Run("Reserve invalid bucket size", func(t *testing.T) {
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_bs_str", "1000", "BUCKETSIZE", "abc").Err(), "invalid bucket size")
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_bs_zero", "1000", "BUCKETSIZE", "0").Err(), "bucket size must be between 1 and 255")
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_bs_neg", "1000", "BUCKETSIZE", "-1").Err(), "invalid bucket size")
	})

	t.Run("Reserve invalid max iterations", func(t *testing.T) {
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_mi_str", "1000", "MAXITERATIONS", "abc").Err(), "invalid max iterations")
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_mi_zero", "1000", "MAXITERATIONS", "0").Err(), "max iterations must be larger than 0")
	})

	t.Run("Reserve invalid expansion", func(t *testing.T) {
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_exp_str", "1000", "EXPANSION", "abc").Err(), "invalid expansion factor")
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_exp_big", "1000", "EXPANSION", "32769").Err(), "expansion must be between 0 and 32768")
	})

	t.Run("Reserve invalid syntax", func(t *testing.T) {
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", "cf_bad_syntax", "1000", "UNKNOWNOPT").Err(), "syntax error")
	})

	t.Run("Reserve wrong type", func(t *testing.T) {
		key := "test_cuckoo_filter_reserve_wrong_type"
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.reserve", key, "100").Err())
	})

	t.Run("Reserve duplicate key", func(t *testing.T) {
		key := "test_cuckoo_filter_reserve_dup"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", key, "2000").Err(), "already exists")
	})

	t.Run("Reserve wrong number of arguments", func(t *testing.T) {
		require.Error(t, rdb.Do(ctx, "cf.reserve").Err())
		require.Error(t, rdb.Do(ctx, "cf.reserve", "key_only").Err())
	})

	t.Run("Add wrong number of arguments", func(t *testing.T) {
		require.Error(t, rdb.Do(ctx, "cf.add").Err())
		require.Error(t, rdb.Do(ctx, "cf.add", "key_only").Err())
		require.Error(t, rdb.Do(ctx, "cf.add", "key", "item1", "item2").Err())
	})

	t.Run("Del wrong number of arguments", func(t *testing.T) {
		require.Error(t, rdb.Do(ctx, "cf.del").Err())
		require.Error(t, rdb.Do(ctx, "cf.del", "key_only").Err())
		require.Error(t, rdb.Do(ctx, "cf.del", "key", "item1", "item2").Err())
	})

	t.Run("Del missing key", func(t *testing.T) {
		key := "test_cuckoo_filter_del_missing"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.del", key, "item").Val())
	})

	t.Run("Del wrong type", func(t *testing.T) {
		key := "test_cuckoo_filter_del_wrong_type"
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.del", key, "item").Err())
	})

	t.Run("Del basic", func(t *testing.T) {
		key := "test_cuckoo_filter_del_basic"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "item").Val())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, "item").Val())
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.del", key, "item").Val())
	})

	t.Run("Del duplicate item", func(t *testing.T) {
		key := "test_cuckoo_filter_del_dup"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "same_item").Val())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "same_item").Val())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, "same_item").Val())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, "same_item").Val())
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.del", key, "same_item").Val())
	})

	t.Run("Del duplicates across multiple sub-filters", func(t *testing.T) {
		key := "test_cuckoo_filter_del_multi_filter"
		require.NoError(t, rdb.Del(ctx, key).Err())
		// Small capacity with expansion enabled so duplicates span several sub-filters
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "2", "BUCKETSIZE", "1", "MAXITERATIONS", "1", "EXPANSION", "2").Err())
		for i := 0; i < 20; i++ {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "same_item").Val())
		}
		for i := 0; i < 20; i++ {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, "same_item").Val())
		}
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.del", key, "same_item").Val())
	})

	t.Run("Add many items", func(t *testing.T) {
		key := "test_cuckoo_filter_add_many"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		for i := 0; i < 500; i++ {
			result := rdb.Do(ctx, "cf.add", key, fmt.Sprintf("item_%d", i))
			require.NoError(t, result.Err())
			require.Equal(t, int64(1), result.Val())
		}
	})

	t.Run("Add duplicate items allowed", func(t *testing.T) {
		key := "test_cuckoo_filter_add_dup"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		for i := 0; i < 10; i++ {
			result := rdb.Do(ctx, "cf.add", key, "same_item")
			require.NoError(t, result.Err())
			require.Equal(t, int64(1), result.Val())
		}
	})

	t.Run("Add triggers expansion", func(t *testing.T) {
		key := "test_cuckoo_filter_add_expansion"
		require.NoError(t, rdb.Del(ctx, key).Err())
		// Small capacity with expansion enabled to trigger expansion quickly
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "4", "BUCKETSIZE", "1", "MAXITERATIONS", "1", "EXPANSION", "2").Err())
		// Add enough items to trigger expansion
		for i := 0; i < 20; i++ {
			result := rdb.Do(ctx, "cf.add", key, fmt.Sprintf("expand_item_%d", i))
			require.NoError(t, result.Err())
			require.Equal(t, int64(1), result.Val())
		}
	})

	t.Run("CF.EXISTS and CF.MEXISTS after expansion", func(t *testing.T) {
		key := "test_cuckoo_filter_exists_after_expansion"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "4", "BUCKETSIZE", "1", "MAXITERATIONS", "1", "EXPANSION", "2").Err())
		for i := 0; i < 20; i++ {
			result := rdb.Do(ctx, "cf.add", key, fmt.Sprintf("expand_item_%d", i))
			require.NoError(t, result.Err())
			require.Equal(t, int64(1), result.Val())
		}
		require.Equal(t, true, rdb.Do(ctx, "cf.exists", key, "expand_item_0").Val())
		require.Equal(t, true, rdb.Do(ctx, "cf.exists", key, "expand_item_19").Val())
		require.Equal(t, []interface{}{true, false, true}, rdb.Do(ctx, "cf.mexists", key, "expand_item_0", "not_inserted", "expand_item_19").Val())
	})

	t.Run("Add to full non-scaling filter returns error", func(t *testing.T) {
		key := "test_cuckoo_filter_full_nonscaling"
		require.NoError(t, rdb.Del(ctx, key).Err())
		// expansion=0 disables scaling; small capacity fills quickly
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "4", "BUCKETSIZE", "1", "MAXITERATIONS", "1", "EXPANSION", "0").Err())
		full := false
		for i := 0; i < 100; i++ {
			result := rdb.Do(ctx, "cf.add", key, fmt.Sprintf("full_item_%d", i))
			if result.Err() != nil {
				require.ErrorContains(t, result.Err(), "filter is full")
				full = true
				break
			}
		}
		require.True(t, full, "Non-scaling filter should eventually become full")
	})

	t.Run("Reserve with all optional params", func(t *testing.T) {
		key := "test_cuckoo_filter_all_opts"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "5000", "BUCKETSIZE", "8", "MAXITERATIONS", "100", "EXPANSION", "4").Err())
		require.Equal(t, "MBbloomCF", rdb.Type(ctx, key).Val())
		result, err := rdb.Do(ctx, "cf.info", key).Result()
		require.NoError(t, err)
		require.IsType(t, map[interface{}]interface{}{}, result)
		info := result.(map[interface{}]interface{})
		require.Equal(t, int64(8), info["Bucket size"])
		require.Equal(t, int64(100), info["Max iterations"])
		require.Equal(t, int64(4), info["Expansion rate"])
	})

	t.Run("Add empty string item", func(t *testing.T) {
		key := "test_cuckoo_filter_empty_item"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "100").Err())
		result := rdb.Do(ctx, "cf.add", key, "")
		require.NoError(t, result.Err())
		require.Equal(t, int64(1), result.Val())
	})

	t.Run("Add large item", func(t *testing.T) {
		key := "test_cuckoo_filter_large_item"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "100").Err())
		largeItem := make([]byte, 10000)
		for i := range largeItem {
			largeItem[i] = byte('a' + i%26)
		}
		result := rdb.Do(ctx, "cf.add", key, string(largeItem))
		require.NoError(t, result.Err())
		require.Equal(t, int64(1), result.Val())
	})

	t.Run("Info of no exists key", func(t *testing.T) {
		key := "no_exist_key"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.info", key).Err(), "Not found")
	})

	t.Run("Info wrong number of arguments", func(t *testing.T) {
		require.ErrorContains(t, rdb.Do(ctx, "cf.info").Err(), "wrong number of arguments")
		require.ErrorContains(t, rdb.Do(ctx, "cf.info", "key", "size", "extra").Err(), "wrong number of arguments")
	})

	t.Run("Info empty filter", func(t *testing.T) {
		key := "test_cf_info_empty"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1024").Err())

		all, err := rdb.Do(ctx, "cf.info", key).Result()
		require.NoError(t, err)
		require.Equal(t, map[interface{}]interface{}{
			"Size":                     int64(2048),
			"Number of buckets":        int64(1024),
			"Number of filters":        int64(1),
			"Number of items inserted": int64(0),
			"Number of items deleted":  int64(0),
			"Bucket size":              int64(2),
			"Expansion rate":           int64(1),
			"Max iterations":           int64(20),
		}, all)
	})

	t.Run("Info full output for non-scaling filter", func(t *testing.T) {
		key := "test_cf_info_non_scaling_full"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000", "EXPANSION", "0").Err())

		all, err := rdb.Do(ctx, "cf.info", key).Result()
		require.NoError(t, err)
		info := all.(map[interface{}]interface{})
		require.Equal(t, int64(2048), info["Size"])
		require.Equal(t, int64(1024), info["Number of buckets"])
		require.Equal(t, int64(1), info["Number of filters"])
		expansion, ok := info["Expansion rate"]
		require.True(t, ok)
		require.Equal(t, int64(0), expansion)
	})

	t.Run("Info wrong type key", func(t *testing.T) {
		key := "test_cf_info_wrong_type"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.info", key).Err(), "WRONGTYPE")
	})

	t.Run("Info invalid argument", func(t *testing.T) {
		key := "test_cf_info_invalid_arg"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.info", key, "invalid").Err(), "Invalid info argument")
	})

	t.Run("Info items after add", func(t *testing.T) {
		key := "test_cf_info_items_add"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		for count := int64(0); count <= 2; count++ {
			if count > 0 {
				require.NoError(t, rdb.Do(ctx, "cf.add", key, fmt.Sprintf("item%d", count)).Err())
			}
			items, err := rdb.Do(ctx, "cf.info", key, "items").Result()
			require.NoError(t, err)
			require.Equal(t, map[interface{}]interface{}{
				"Number of items inserted": count,
				"Number of items deleted":  int64(0),
			}, items)
		}
	})

	t.Run("Info items after deletion", func(t *testing.T) {
		key := "test_cf_info_items_delete"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		for i := 0; i < 3; i++ {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "item").Val())
		}
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, "item").Val())
		items, err := rdb.Do(ctx, "cf.info", key, "items").Result()
		require.NoError(t, err)
		require.Equal(t, map[interface{}]interface{}{
			"Number of items inserted": int64(2),
			"Number of items deleted":  int64(1),
		}, items)
	})

	t.Run("Info filter deleted by negative TTL", func(t *testing.T) {
		key := "test_cf_info_deleted_by_ttl"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "pexpire", key, "-1000").Val())
		require.ErrorContains(t, rdb.Do(ctx, "cf.info", key).Err(), "Not found")
	})

	t.Run("Info naturally expired filter", func(t *testing.T) {
		key := "test_cf_info_naturally_expired"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		require.NoError(t, rdb.Do(ctx, "cf.info", key).Err())
		expire := rdb.PExpire(ctx, key, time.Second)
		require.NoError(t, expire.Err())
		require.True(t, expire.Val())
		require.Eventually(t, func() bool {
			err := rdb.Do(ctx, "cf.info", key).Err()
			return err != nil && strings.Contains(err.Error(), "Not found")
		}, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("Info duplicate items increments", func(t *testing.T) {
		key := "test_cf_info_items_dup"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		for i := 0; i < 3; i++ {
			require.NoError(t, rdb.Do(ctx, "cf.add", key, "dup_item").Err())
		}
		items, err := rdb.Do(ctx, "cf.info", key, "items").Result()
		require.NoError(t, err)
		require.Equal(t, map[interface{}]interface{}{
			"Number of items inserted": int64(3),
			"Number of items deleted":  int64(0),
		}, items)
	})

	t.Run("Info filters after expansion", func(t *testing.T) {
		key := "test_cf_info_expansion"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "4", "BUCKETSIZE", "1", "MAXITERATIONS", "1", "EXPANSION", "2").Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.info", key, "filters").Val())
		require.Equal(t, int64(8), rdb.Do(ctx, "cf.info", key, "buckets").Val())
		require.Equal(t, int64(8), rdb.Do(ctx, "cf.info", key, "size").Val())
		for i := 0; i < 10; i++ {
			require.NoError(t, rdb.Do(ctx, "cf.add", key, fmt.Sprintf("expand_%d", i)).Err())
		}
		filters, err := rdb.Do(ctx, "cf.info", key, "filters").Int64()
		require.NoError(t, err)
		require.Greater(t, filters, int64(1))
		require.Equal(t, int64(8), rdb.Do(ctx, "cf.info", key, "buckets").Val())
		require.Equal(t, int64(8)*((int64(1)<<filters)-1), rdb.Do(ctx, "cf.info", key, "size").Val())
		result, err := rdb.Do(ctx, "cf.info", key).Result()
		require.NoError(t, err)
		require.IsType(t, map[interface{}]interface{}{}, result)
		all := result.(map[interface{}]interface{})
		require.Equal(t, int64(8), all["Number of buckets"])
		require.Equal(t, filters, all["Number of filters"])
		require.Equal(t, int64(8)*((int64(1)<<filters)-1), all["Size"])
	})

	t.Run("Info equal-sized expanded filters", func(t *testing.T) {
		key := "test_cf_info_expansion_one"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "2", "BUCKETSIZE", "1", "MAXITERATIONS", "1", "EXPANSION", "1").Err())

		for i := 0; i < 100; i++ {
			require.NoError(t, rdb.Do(ctx, "cf.add", key, fmt.Sprintf("equal_%d", i)).Err())
		}

		filters, err := rdb.Do(ctx, "cf.info", key, "filters").Int64()
		require.NoError(t, err)
		require.Greater(t, filters, int64(1))
		require.Equal(t, int64(4), rdb.Do(ctx, "cf.info", key, "buckets").Val())
		require.Equal(t, int64(4)*filters, rdb.Do(ctx, "cf.info", key, "size").Val())
	})

	t.Run("Info individual fields", func(t *testing.T) {
		key := "test_cf_info_fields"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "500", "BUCKETSIZE", "4", "MAXITERATIONS", "20", "EXPANSION", "0").Err())
		require.Equal(t, int64(1024), rdb.Do(ctx, "cf.info", key, "size").Val())
		require.Equal(t, int64(256), rdb.Do(ctx, "cf.info", key, "buckets").Val())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.info", key, "filters").Val())
		items, err := rdb.Do(ctx, "cf.info", key, "items").Result()
		require.NoError(t, err)
		require.Equal(t, map[interface{}]interface{}{
			"Number of items inserted": int64(0),
			"Number of items deleted":  int64(0),
		}, items)
		require.Equal(t, int64(4), rdb.Do(ctx, "cf.info", key, "bucket_size").Val())
		expansion, err := rdb.Do(ctx, "cf.info", key, "expansion").Result()
		require.NoError(t, err)
		require.Equal(t, int64(0), expansion)
		require.Equal(t, int64(20), rdb.Do(ctx, "cf.info", key, "max_iterations").Val())
	})

	t.Run("Count missing key returns zero", func(t *testing.T) {
		key := "test_cuckoo_filter_count_missing"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.count", key, "item").Val())
	})

	t.Run("Count empty filter", func(t *testing.T) {
		key := "test_cuckoo_filter_count_empty"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "100").Err())
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.count", key, "item").Val())
	})

	t.Run("Count after add", func(t *testing.T) {
		key := "test_cuckoo_filter_count_after_add"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "100").Err())
		require.NoError(t, rdb.Do(ctx, "cf.add", key, "my_item").Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.count", key, "my_item").Val())
	})

	t.Run("Count duplicate items", func(t *testing.T) {
		key := "test_cuckoo_filter_count_dup"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "100").Err())
		for i := 0; i < 5; i++ {
			require.NoError(t, rdb.Do(ctx, "cf.add", key, "same_item").Err())
		}
		require.Equal(t, int64(5), rdb.Do(ctx, "cf.count", key, "same_item").Val())
	})

	t.Run("Count duplicates across sub-filters and after delete", func(t *testing.T) {
		key := "test_cuckoo_filter_count_multi_filter"
		require.NoError(t, rdb.Del(ctx, key).Err())
		// Small capacity with expansion enabled so duplicates span several sub-filters.
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "2", "BUCKETSIZE", "1", "MAXITERATIONS", "1", "EXPANSION", "2").Err())
		for i := 0; i < 20; i++ {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "same_item").Val())
		}
		require.Equal(t, int64(20), rdb.Do(ctx, "cf.count", key, "same_item").Val())

		for i := 0; i < 7; i++ {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, "same_item").Val())
		}
		require.Equal(t, int64(13), rdb.Do(ctx, "cf.count", key, "same_item").Val())

		for i := 0; i < 13; i++ {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, "same_item").Val())
		}
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.count", key, "same_item").Val())
	})

	t.Run("Count empty string item", func(t *testing.T) {
		key := "test_cuckoo_filter_count_empty_item"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "100").Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "").Val())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.count", key, "").Val())
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.count", key, "item").Val())
	})

	t.Run("Count non-existent item", func(t *testing.T) {
		key := "test_cuckoo_filter_count_not_exist_item"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "100").Err())
		require.NoError(t, rdb.Do(ctx, "cf.add", key, "item1").Err())
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.count", key, "item2").Val())
	})

	t.Run("Count wrong type key", func(t *testing.T) {
		key := "test_cuckoo_filter_count_wrong_type"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.count", key, "item").Err())
	})

	t.Run("Count wrong number of arguments", func(t *testing.T) {
		require.Error(t, rdb.Do(ctx, "cf.count").Err())
		require.Error(t, rdb.Do(ctx, "cf.count", "key_only").Err())
		require.Error(t, rdb.Do(ctx, "cf.count", "key", "item1", "item2").Err())
	})

	t.Run("CF.ADDNX creates filter", func(t *testing.T) {
		key := "test_cuckoo_filter_addnx_create"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, true, rdb.Do(ctx, "cf.addnx", key, "item").Val())
		require.Equal(t, "MBbloomCF", rdb.Type(ctx, key).Val())
		require.Equal(t, true, rdb.Do(ctx, "cf.exists", key, "item").Val())
	})

	t.Run("CF.ADDNX duplicate returns 0", func(t *testing.T) {
		key := "test_cuckoo_filter_addnx_dup"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, true, rdb.Do(ctx, "cf.addnx", key, "item").Val())
		require.Equal(t, false, rdb.Do(ctx, "cf.addnx", key, "item").Val())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.count", key, "item").Val())
	})

	t.Run("CF.ADDNX after CF.ADD returns 0", func(t *testing.T) {
		key := "test_cuckoo_filter_addnx_after_add"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, "item").Val())
		require.Equal(t, false, rdb.Do(ctx, "cf.addnx", key, "item").Val())
	})

	t.Run("CF.ADDNX wrong number of arguments", func(t *testing.T) {
		require.Error(t, rdb.Do(ctx, "cf.addnx", "key_only").Err())
		require.Error(t, rdb.Do(ctx, "cf.addnx", "key", "item1", "item2").Err())
	})

	t.Run("CF.ADDNX wrong type returns WRONGTYPE", func(t *testing.T) {
		key := "test_cuckoo_filter_addnx_wrong_type"
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.addnx", key, "item").Err())
	})

	t.Run("CF.ADDNX full non-scaling filter returns error", func(t *testing.T) {
		key := "test_cuckoo_filter_addnx_full"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "2", "BUCKETSIZE", "1", "EXPANSION", "0").Err())
		var err error
		for i := 0; i < 100 && err == nil; i++ {
			err = rdb.Do(ctx, "cf.addnx", key, fmt.Sprintf("item_%d", i)).Err()
		}
		require.ErrorContains(t, err, "filter is full")
	})

	t.Run("CF.ADDNX preserves TTL on duplicate", func(t *testing.T) {
		key := "test_cuckoo_filter_addnx_ttl"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.Equal(t, true, rdb.Do(ctx, "cf.addnx", key, "item").Val())
		require.NoError(t, rdb.Expire(ctx, key, 1000*time.Second).Err())
		require.Equal(t, false, rdb.Do(ctx, "cf.addnx", key, "item").Val())
		ttl := rdb.TTL(ctx, key).Val()
		require.Greater(t, ttl, 900*time.Second)
		require.LessOrEqual(t, ttl, 1000*time.Second)
	})
}

func TestCuckooFilterInsert(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()
	ctx := context.Background()
	rdb := srv.NewClientWithOption(&redis.Options{Protocol: 2})
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("Insert wrong number of arguments", func(t *testing.T) {
		require.Error(t, rdb.Do(ctx, "cf.insert").Err())
		require.Error(t, rdb.Do(ctx, "cf.insert", "key_only").Err())
		require.Error(t, rdb.Do(ctx, "cf.insert", "key_only", "ITEMS").Err())
		require.Error(t, rdb.Do(ctx, "cf.insert", "key_only", "item1").Err())
	})

	t.Run("Insert missing ITEMS keyword returns syntax error", func(t *testing.T) {
		key := "test_cf_insert_no_items_kw"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "NOCREATE", "item1").Err(), "syntax error")
	})

	t.Run("Insert auto-creates filter", func(t *testing.T) {
		key := "test_cf_insert_autocreate"
		require.NoError(t, rdb.Del(ctx, key).Err())
		result := rdb.Do(ctx, "cf.insert", key, "ITEMS", "item1", "item2", "item3")
		require.NoError(t, result.Err())
		require.Equal(t, []interface{}{int64(1), int64(1), int64(1)}, result.Val())
		require.Equal(t, "MBbloomCF", rdb.Type(ctx, key).Val())
	})

	t.Run("Insert NOCREATE on non-existent key returns error", func(t *testing.T) {
		key := "test_cf_insert_nocreate_missing"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "NOCREATE", "ITEMS", "item1").Err(), "ERR NotFound:")
	})

	t.Run("Insert NOCREATE on existing filter succeeds", func(t *testing.T) {
		key := "test_cf_insert_nocreate_existing"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		result := rdb.Do(ctx, "cf.insert", key, "NOCREATE", "ITEMS", "item1", "item2")
		require.NoError(t, result.Err())
		require.Equal(t, []interface{}{int64(1), int64(1)}, result.Val())
	})

	t.Run("Insert invalid CAPACITY returns error", func(t *testing.T) {
		key := "test_cf_insert_bad_capacity"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "CAPACITY", "abc", "ITEMS", "item1").Err(), "invalid capacity")
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "CAPACITY", "0", "ITEMS", "item1").Err(), "capacity must be larger than 0")
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "CAPACITY", "1", "ITEMS", "item1").Err(), "capacity must be at least 2")
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "NOCREATE", "CAPACITY", "1", "ITEMS", "item1").Err(), "capacity must be at least 2")

		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "CAPACITY", "1", "ITEMS", "item1").Err(), "capacity must be at least 2")
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "CAPACITY", "18446744073709551615", "ITEMS", "item1").Err(), "capacity is too large")
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.exists", key, "item1").Val())
	})

	t.Run("Insert CAPACITY ignored when filter already exists", func(t *testing.T) {
		key := "test_cf_insert_capacity_ignored"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		result := rdb.Do(ctx, "cf.insert", key, "CAPACITY", "9999", "ITEMS", "item1")
		require.NoError(t, result.Err())
		require.Equal(t, []interface{}{int64(1)}, result.Val())
		// The existing filter remains reserved; its metadata is checked by the C++ tests.
		require.ErrorContains(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err(), "already exists")
	})

	t.Run("Insert multiple items returns per-item results", func(t *testing.T) {
		key := "test_cf_insert_multi"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		result := rdb.Do(ctx, "cf.insert", key, "ITEMS", "alpha", "beta", "gamma")
		require.NoError(t, result.Err())
		require.Equal(t, []interface{}{int64(1), int64(1), int64(1)}, result.Val())
	})

	t.Run("Insert duplicate items all succeed (CF.INSERT allows duplicates)", func(t *testing.T) {
		key := "test_cf_insert_duplicates"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		result := rdb.Do(ctx, "cf.insert", key, "ITEMS", "dup", "dup", "dup")
		require.NoError(t, result.Err())
		require.Equal(t, []interface{}{int64(1), int64(1), int64(1)}, result.Val())
	})

	t.Run("Insert into non-scaling full filter", func(t *testing.T) {
		key := "test_cf_insert_full_nonscaling"
		// expansion=0 disables scaling; small capacity fills quickly
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "4", "BUCKETSIZE", "1", "MAXITERATIONS", "1", "EXPANSION", "0").Err())
		full := false
		for i := 0; i < 100; i++ {
			result := rdb.Do(ctx, "cf.add", key, fmt.Sprintf("full_item_%d", i))
			if result.Err() != nil {
				require.ErrorContains(t, result.Err(), "filter is full")
				full = true
			}
		}
		require.True(t, full, "Non-scaling filter should eventually become full")
		result := rdb.Do(ctx, "cf.insert", key, "ITEMS", "full_item_101", "full_item_102")
		require.NoError(t, result.Err()) // command succeeds at the protocol level
		vals := result.Val().([]interface{})
		require.Equal(t, 2, len(vals))
		for _, v := range vals {
			// RESP2 reports each full insertion as -1.
			require.Equal(t, int64(-1), v)
		}
	})

	t.Run("Insert empty string item", func(t *testing.T) {
		key := "test_cf_insert_empty_item"
		require.NoError(t, rdb.Del(ctx, key).Err())
		result := rdb.Do(ctx, "cf.insert", key, "ITEMS", "")
		require.NoError(t, result.Err())
		require.Equal(t, []interface{}{int64(1)}, result.Val())
	})

	t.Run("Insert unknown option returns syntax error", func(t *testing.T) {
		key := "test_cf_insert_unknown_opt"
		require.NoError(t, rdb.Del(ctx, key).Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "UNKNOWNOPT", "ITEMS", "item1").Err(), "syntax error")
	})

	t.Run("Insert rejects malformed options without creating a key", func(t *testing.T) {
		cases := []struct {
			args    []interface{}
			message string
		}{
			{[]interface{}{"CAPACITY", "10"}, "syntax error"},
			{[]interface{}{"NOCREATE", "ITEMS"}, "num of items should be greater than 0"},
			{[]interface{}{"CAPACITY", "-1", "ITEMS", "item"}, "invalid capacity"},
			{[]interface{}{"CAPACITY", "18446744073709551616", "ITEMS", "item"}, "invalid capacity"},
			{[]interface{}{"CAPACITY", "18446744073709551615", "ITEMS", "item"}, "capacity is too large"},
		}
		for i, test := range cases {
			key := fmt.Sprintf("insert_invalid_%d", i)
			args := append([]interface{}{"cf.insert", key}, test.args...)
			require.ErrorContains(t, rdb.Do(ctx, args...).Err(), test.message)
			exists, err := rdb.Exists(ctx, key).Result()
			require.NoError(t, err)
			require.Equal(t, int64(0), exists)
		}
	})

	t.Run("Insert preserves wrong-type values", func(t *testing.T) {
		key := "insert_wrongtype"
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "ITEMS", "item").Err(), "WRONGTYPE")
		require.ErrorContains(t, rdb.Do(ctx, "cf.insert", key, "NOCREATE", "ITEMS", "item").Err(), "WRONGTYPE")
		value, err := rdb.Get(ctx, key).Result()
		require.NoError(t, err)
		require.Equal(t, "value", value)
	})

	t.Run("Insert preserves TTL and treats option names after ITEMS as data", func(t *testing.T) {
		key := "insert_ttl"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		require.NoError(t, rdb.PExpire(ctx, key, time.Minute).Err())
		items := []interface{}{"CAPACITY", "NOCREATE", "ITEMS", "", "binary\x00item"}
		args := append([]interface{}{"cf.insert", key, "nOcReAtE", "cApAcItY", "9999", "iTeMs"}, items...)
		result, err := rdb.Do(ctx, args...).Result()
		require.NoError(t, err)
		require.Equal(t, []interface{}{int64(1), int64(1), int64(1), int64(1), int64(1)}, result)
	})
}

func TestCuckooFilterInsertNX(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()
	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("Auto-create and skip repeated items", func(t *testing.T) {
		const key = "insertnx_duplicates"
		result, err := rdb.Do(ctx, "cf.insertnx", key, "CAPACITY", "64", "ITEMS", "alpha", "alpha", "beta", "alpha").Result()
		require.NoError(t, err)
		require.Equal(t, []interface{}{int64(1), int64(0), int64(1), int64(0)}, result)
		result, err = rdb.Do(ctx, "cf.insertnx", key, "ITEMS", "beta", "alpha", "beta").Result()
		require.NoError(t, err)
		require.Equal(t, []interface{}{int64(0), int64(0), int64(0)}, result)
		count, err := rdb.Do(ctx, "cf.count", key, "alpha").Int64()
		require.NoError(t, err)
		require.Equal(t, int64(1), count)
		require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, "alpha").Val())
		count, err = rdb.Do(ctx, "cf.count", key, "alpha").Int64()
		require.NoError(t, err)
		require.Zero(t, count)
	})

	t.Run("NOCREATE", func(t *testing.T) {
		const key = "insertnx_nocreate"
		require.ErrorContains(t, rdb.Do(ctx, "cf.insertnx", key, "NOCREATE", "ITEMS", "alpha").Err(), "NotFound")
		require.Equal(t, int64(0), rdb.Exists(ctx, key).Val())
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "64").Err())
		result, err := rdb.Do(ctx, "cf.insertnx", key, "NOCREATE", "ITEMS", "alpha", "alpha").Result()
		require.NoError(t, err)
		require.Equal(t, []interface{}{int64(1), int64(0)}, result)
	})

	t.Run("Wrong type error preserves prefix and value", func(t *testing.T) {
		const key = "insertnx_wrong_type"
		require.NoError(t, rdb.Set(ctx, key, "value", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.insertnx", key, "ITEMS", "alpha").Err())
		value, err := rdb.Get(ctx, key).Result()
		require.NoError(t, err)
		require.Equal(t, "value", value)
	})

	t.Run("Reject malformed options without creating a key", func(t *testing.T) {
		cases := [][]interface{}{
			{},
			{"ITEMS"},
			{"CAPACITY", "10"},
			{"CAPACITY", "invalid", "ITEMS", "alpha"},
			{"CAPACITY", "0", "ITEMS", "alpha"},
			{"CAPACITY", "1", "ITEMS", "alpha"},
			{"CAPACITY", "-1", "ITEMS", "alpha"},
			{"CAPACITY", "18446744073709551616", "ITEMS", "alpha"},
			{"UNKNOWN", "ITEMS", "alpha"},
			{"NOCREATE", "ITEMS"},
		}
		require.Error(t, rdb.Do(ctx, "cf.insertnx").Err())
		for i, args := range cases {
			key := fmt.Sprintf("insertnx_invalid_%d", i)
			command := append([]interface{}{"cf.insertnx", key}, args...)
			require.Error(t, rdb.Do(ctx, command...).Err(), "%v", command)
			require.Equal(t, int64(0), rdb.Exists(ctx, key).Val())
		}
	})

	t.Run("Preserve TTL and accept binary items and option names as data", func(t *testing.T) {
		const key = "insertnx_ttl"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "1000").Err())
		require.NoError(t, rdb.PExpire(ctx, key, time.Minute).Err())
		items := []interface{}{"CAPACITY", "NOCREATE", "ITEMS", "", "binary\x00item"}
		args := append([]interface{}{"cf.insertnx", key, "nOcReAtE", "iTeMs"}, items...)
		result, err := rdb.Do(ctx, args...).Result()
		require.NoError(t, err)
		require.Equal(t, []interface{}{int64(1), int64(1), int64(1), int64(1), int64(1)}, result)
		result, err = rdb.Do(ctx, args...).Result()
		require.NoError(t, err)
		require.Equal(t, []interface{}{int64(0), int64(0), int64(0), int64(0), int64(0)}, result)
		ttl, err := rdb.PTTL(ctx, key).Result()
		require.NoError(t, err)
		require.Positive(t, ttl)
		require.LessOrEqual(t, ttl, time.Minute+time.Second)
	})

	t.Run("Distinguish existing items from a full filter", func(t *testing.T) {
		const key = "insertnx_full"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "2", "BUCKETSIZE", "1", "EXPANSION", "0").Err())
		args := []interface{}{"cf.insert", key, "ITEMS"}
		for i := 0; i < 100; i++ {
			args = append(args, fmt.Sprintf("full_%d", i))
		}
		require.NoError(t, rdb.Do(ctx, args...).Err())
		absent := ""
		for i := 0; i < 100; i++ {
			candidate := fmt.Sprintf("absent_%d", i)
			exists, err := rdb.Do(ctx, "cf.exists", key, candidate).Bool()
			require.NoError(t, err)
			if !exists {
				absent = candidate
				break
			}
		}
		require.NotEmpty(t, absent)
		result, err := rdb.Do(ctx, "cf.insertnx", key, "ITEMS", "full_0", absent, "full_0").Result()
		require.NoError(t, err)
		require.Equal(t, []interface{}{int64(0), int64(-1), int64(0)}, result)
	})
}

func TestCuckooFilterRESP3(t *testing.T) {
	srv := util.StartServer(t, map[string]string{
		"resp3-enabled": "yes",
	})
	defer srv.Close()

	c := srv.NewTCPClient()
	defer func() { require.NoError(t, c.Close()) }()

	require.NoError(t, c.WriteArgs("HELLO", "3"))
	for _, line := range []string{
		"%6",
		"$6", "server", "$5", "redis",
		"$7", "version", "$5", "7.0.0",
		"$5", "proto", ":3",
		"$4", "mode", "$10", "standalone",
		"$4", "role", "$6", "master",
		"$7", "modules", "_",
	} {
		c.MustRead(t, line)
	}

	key := "test_cuckoo_filter_resp3"
	require.NoError(t, c.WriteArgs("cf.add", key, "alpha"))
	c.MustRead(t, ":1")

	require.NoError(t, c.WriteArgs("cf.exists", key, "alpha"))
	c.MustRead(t, "#t")

	require.NoError(t, c.WriteArgs("cf.exists", key, "beta"))
	c.MustRead(t, "#f")

	require.NoError(t, c.WriteArgs("cf.mexists", key, "alpha", "beta"))
	c.MustRead(t, "*2")
	c.MustRead(t, "#t")
	c.MustRead(t, "#f")

	require.NoError(t, c.WriteArgs("cf.addnx", key, "gamma"))
	c.MustRead(t, "#t")
	require.NoError(t, c.WriteArgs("cf.addnx", key, "gamma"))
	c.MustRead(t, "#f")

	t.Run("CF.INSERTNX returns integers", func(t *testing.T) {
		const key = "insertnx_resp3"
		require.NoError(t, c.WriteArgs("cf.reserve", key, "2", "BUCKETSIZE", "1", "EXPANSION", "0"))
		c.MustRead(t, "+OK")
		require.NoError(t, c.WriteArgs("cf.insertnx", key, "ITEMS", "alpha", "alpha"))
		c.MustRead(t, "*2")
		c.MustRead(t, ":1")
		c.MustRead(t, ":0")

		args := []string{"cf.insert", key, "ITEMS"}
		for i := 0; i < 100; i++ {
			args = append(args, fmt.Sprintf("full_%d", i))
		}
		require.NoError(t, c.WriteArgs(args...))
		c.MustRead(t, "*100")
		for i := 0; i < 100; i++ {
			reply, err := c.ReadLine()
			require.NoError(t, err)
			require.Contains(t, []string{"#t", "#f"}, reply)
		}
		require.NoError(t, c.WriteArgs("cf.exists", key, "beta"))
		c.MustRead(t, "#f")
		require.NoError(t, c.WriteArgs("cf.insertnx", key, "ITEMS", "alpha", "beta", "alpha"))
		c.MustRead(t, "*3")
		c.MustRead(t, ":0")
		c.MustRead(t, ":-1")
		c.MustRead(t, ":0")
	})
}

func TestCuckooFilterInsertRESP3(t *testing.T) {
	srv := util.StartServer(t, map[string]string{"resp3-enabled": "yes"})
	defer srv.Close()
	ctx := context.Background()
	rdb := srv.NewClientWithOption(&redis.Options{Protocol: 3})
	defer func() { require.NoError(t, rdb.Close()) }()

	result, err := rdb.Do(ctx, "cf.insert", "insert_resp3", "ITEMS", "alpha", "alpha", "beta").Result()
	require.NoError(t, err)
	require.Equal(t, []interface{}{true, true, true}, result)

	require.NoError(t, rdb.Do(ctx, "cf.reserve", "insert_resp3_full", "2", "BUCKETSIZE", "1", "EXPANSION", "0").Err())
	result, err = rdb.Do(ctx, "cf.insert", "insert_resp3_full", "ITEMS", "duplicate", "duplicate", "duplicate").Result()
	require.NoError(t, err)
	require.Equal(t, []interface{}{true, true, false}, result)
}

func TestCuckooFilterInsertPersistence(t *testing.T) {
	for _, txnContext := range []string{"yes", "no"} {
		func() {
			t.Logf("txn-context-enabled=%s", txnContext)
			srv := util.StartServer(t, map[string]string{"txn-context-enabled": txnContext})
			defer srv.Close()
			ctx := context.Background()
			rdb := srv.NewClientWithOption(&redis.Options{Protocol: 2})
			defer func() { require.NoError(t, rdb.Close()) }()
			const key = "insert_persist"
			require.NoError(t, rdb.Do(ctx, "cf.reserve", key, "2", "BUCKETSIZE", "1", "EXPANSION", "2").Err())
			args := []interface{}{"cf.insert", key, "ITEMS"}
			items := make([]interface{}, 50)
			expected := make([]interface{}, len(items))
			for i := range items {
				items[i] = fmt.Sprintf("item_%d", i)
				expected[i] = int64(1)
			}
			args = append(args, items...)
			result, err := rdb.Do(ctx, args...).Result()
			require.NoError(t, err)
			require.Equal(t, expected, result)
			srv.Restart()
			args = append([]interface{}{"cf.mexists", key}, items...)
			result, err = rdb.Do(ctx, args...).Result()
			require.NoError(t, err)
			require.Equal(t, expected, result)
		}()
	}
}

func TestCuckooFilterInsertReplication(t *testing.T) {
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	replica := util.StartServer(t, map[string]string{})
	defer replica.Close()
	ctx := context.Background()
	primary := master.NewClientWithOption(&redis.Options{Protocol: 2})
	defer func() { require.NoError(t, primary.Close()) }()
	secondary := replica.NewClientWithOption(&redis.Options{Protocol: 2})
	defer func() { require.NoError(t, secondary.Close()) }()
	util.SlaveOf(t, secondary, master)
	util.WaitForSync(t, secondary)

	require.NoError(t, primary.Do(ctx, "cf.reserve", "replicated_full", "2", "BUCKETSIZE", "1", "EXPANSION", "0").Err())
	result, err := primary.Do(ctx, "cf.insert", "replicated_full", "ITEMS", "duplicate", "duplicate", "duplicate").Result()
	require.NoError(t, err)
	require.Equal(t, []interface{}{int64(1), int64(1), int64(-1)}, result)
	require.NoError(t, primary.Do(ctx, "cf.reserve", "replicated_expanded", "2", "BUCKETSIZE", "1", "EXPANSION", "2").Err())
	items := make([]interface{}, 50)
	expected := make([]interface{}, len(items))
	for i := range items {
		items[i] = fmt.Sprintf("item_%d", i)
		expected[i] = int64(1)
	}
	args := append([]interface{}{"cf.insert", "replicated_expanded", "ITEMS"}, items...)
	result, err = primary.Do(ctx, args...).Result()
	require.NoError(t, err)
	require.Equal(t, expected, result)
	util.WaitForOffsetSync(t, primary, secondary, 5*time.Second)
	args = append([]interface{}{"cf.mexists", "replicated_expanded"}, items...)
	result, err = secondary.Do(ctx, args...).Result()
	require.NoError(t, err)
	require.Equal(t, expected, result)

	for i, expectedDelete := range []int64{1, 1, 0} {
		result, err = primary.Do(ctx, "cf.del", "replicated_full", "duplicate").Result()
		require.NoError(t, err)
		require.Equal(t, expectedDelete, result)
		util.WaitForOffsetSync(t, primary, secondary, 5*time.Second)
		exists, err := secondary.Do(ctx, "cf.exists", "replicated_full", "duplicate").Result()
		require.NoError(t, err)
		var expectedExists int64
		if i == 0 {
			expectedExists = 1
		}
		require.Equal(t, expectedExists, exists)
	}
}
