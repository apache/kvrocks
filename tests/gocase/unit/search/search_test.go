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

package search

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func SetBinaryBuffer(buf *bytes.Buffer, vec []float64) error {
	buf.Reset()

	for _, v := range vec {
		if err := binary.Write(buf, binary.LittleEndian, v); err != nil {
			return err
		}
	}

	return nil
}

func TestSearch(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("FT.CREATE", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "FT.CREATE", "testidx1", "ON", "JSON", "PREFIX", "1", "test1:", "SCHEMA", "a", "TAG", "b", "NUMERIC",
			"c", "VECTOR", "HNSW", "6", "TYPE", "FLOAT64", "DIM", "3", "DISTANCE_METRIC", "L2").Err())

		verify := func(t *testing.T) {
			require.Equal(t, []interface{}{"testidx1"}, rdb.Do(ctx, "FT._LIST").Val())
			infoRes := rdb.Do(ctx, "FT.INFO", "testidx1")
			require.NoError(t, infoRes.Err())
			idxInfo := infoRes.Val().([]interface{})
			require.Equal(t, "index_name", idxInfo[0])
			require.Equal(t, "testidx1", idxInfo[1])
			require.Equal(t, "index_definition", idxInfo[2])
			require.Equal(t, []interface{}{"key_type", "ReJSON-RL", "prefixes", []interface{}{"test1:"}}, idxInfo[3])
			require.Equal(t, "fields", idxInfo[4])
			require.Equal(t, []interface{}{"identifier", "a", "type", "tag", "properties", []interface{}{"separator", ",", "case_sensitive", false}}, idxInfo[5].([]interface{})[0])
			require.Equal(t, []interface{}{"identifier", "b", "type", "numeric", "properties", []interface{}{}}, idxInfo[5].([]interface{})[1])
			require.Equal(t, []interface{}{"identifier", "c", "type", "vector", "properties", []interface{}{"algorithm", "HNSW", "vector_type", "FLOAT64", "dim", int64(3), "distance_metric", "L2", "m", int64(16), "ef_construction", int64(200), "ef_runtime", int64(10), "epsilon", 0.01}}, idxInfo[5].([]interface{})[2])
		}
		verify(t)

		srv.Restart()
		verify(t)

		require.NoError(t, rdb.Do(ctx, "FT.CREATE", "testidx2", "SCHEMA", "x", "NUMERIC").Err())
		require.NoError(t, rdb.Do(ctx, "FT.DROPINDEX", "testidx2").Err())
	})

	t.Run("FT.SEARCH", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "JSON.SET", "test1:k1", "$", `{"a": "x,y", "b": 11, "c": [2,3,4]}`).Err())
		require.NoError(t, rdb.Do(ctx, "JSON.SET", "test1:k2", "$", `{"a": "x,z", "b": 22, "c": [12,13,14]}`).Err())
		require.NoError(t, rdb.Do(ctx, "JSON.SET", "test1:k3", "$", `{"a": "y,z", "b": 33, "c": [23,24,25]}`).Err())
		require.NoError(t, rdb.Do(ctx, "JSON.SET", "test2:k4", "$", `{"a": "x,y,z", "b": 44, "c": [33,34,35]}`).Err())

		verify := func(t *testing.T, res *redis.Cmd) {
			require.NoError(t, res.Err())
			require.Equal(t, 7, len(res.Val().([]interface{})))
			require.Equal(t, int64(3), res.Val().([]interface{})[0])
			require.Equal(t, "test1:k1", res.Val().([]interface{})[1])
			require.Equal(t, "test1:k2", res.Val().([]interface{})[3])
			require.Equal(t, "test1:k3", res.Val().([]interface{})[5])
		}

		res := rdb.Do(ctx, "FT.SEARCHSQL", "select * from testidx1")
		verify(t, res)
		res = rdb.Do(ctx, "FT.SEARCH", "testidx1", "*")
		verify(t, res)

		verify = func(t *testing.T, res *redis.Cmd) {
			require.NoError(t, res.Err())
			require.Equal(t, 3, len(res.Val().([]interface{})))
			require.Equal(t, int64(1), res.Val().([]interface{})[0])
			require.Equal(t, "test1:k2", res.Val().([]interface{})[1])

			fields := res.Val().([]interface{})[2].([]interface{})
			fieldMap := make(map[string]string)
			for i := 0; i < len(fields); i += 2 {
				fieldMap[fields[i].(string)] = fields[i+1].(string)
			}

			_, aExists := fieldMap["a"]
			_, bExists := fieldMap["b"]
			_, cExists := fieldMap["c"]

			require.True(t, aExists, "'a' should exist in the result")
			require.True(t, bExists, "'b' should exist in the result")
			require.True(t, cExists, "'c' should exist in the result")

			require.Equal(t, "x,z", fieldMap["a"])
			require.Equal(t, "22", fieldMap["b"])
			require.Equal(t, "12.000000, 13.000000, 14.000000", fieldMap["c"])
		}

		res = rdb.Do(ctx, "FT.SEARCHSQL", `select * from testidx1 where a hastag "z" and b < 30`)
		verify(t, res)
		res = rdb.Do(ctx, "FT.SEARCH", "testidx1", `@a:{z} @b:[-inf (30]`)
		verify(t, res)
		res = rdb.Do(ctx, "FT.SEARCHSQL", `select * from testidx1 order by c <-> [13,14,15] limit 1`)
		verify(t, res)
		res = rdb.Do(ctx, "FT.SEARCHSQL", `select * from testidx1 where c <-> [16,17,18] < 7`)
		verify(t, res)
		res = rdb.Do(ctx, "FT.SEARCHSQL", `select * from testidx1 where a hastag "z" and c <-> [2,3,4] < 18`)
		verify(t, res)

		var buf bytes.Buffer

		vec := []float64{13, 14, 15}
		require.NoError(t, SetBinaryBuffer(&buf, vec), "Failed to set binary buffer")
		vecBinary := buf.Bytes()
		res = rdb.Do(ctx, "FT.SEARCH", "testidx1", `*=>[KNN 1 @c $BLOB]`, "PARAMS", "2", "BLOB", vecBinary)
		verify(t, res)

		vec = []float64{16, 17, 18}
		require.NoError(t, SetBinaryBuffer(&buf, vec), "Failed to set binary buffer")
		vecBinary = buf.Bytes()
		res = rdb.Do(ctx, "FT.SEARCH", "testidx1", `@c:[VECTOR_RANGE 7 $BLOB]`, "PARAMS", "2", "BLOB", vecBinary)
		verify(t, res)

		vec = []float64{2, 3, 4}
		require.NoError(t, SetBinaryBuffer(&buf, vec), "Failed to set binary buffer")
		vecBinary = buf.Bytes()
		res = rdb.Do(ctx, "FT.SEARCH", "testidx1", `@a:{z} @c:[VECTOR_RANGE 18 $BLOB]`, "PARAMS", "2", "BLOB", vecBinary)
		verify(t, res)
	})

	t.Run("FT.TAGVALS with updated index", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "JSON.SET", "test1:k1", "$", `{"a": "x,y", "b": 11, "c": [1, 2, 3]}`).Err())
		require.NoError(t, rdb.Do(ctx, "JSON.SET", "test1:k2", "$", `{"a": "x,z", "b": 22, "c": [4, 5, 6]}`).Err())
		require.NoError(t, rdb.Do(ctx, "JSON.SET", "test1:k3", "$", `{"a": "y,z", "b": 33, "c": [7, 8, 9]}`).Err())
		require.NoError(t, rdb.Do(ctx, "JSON.SET", "test1:k4", "$", `{"a": "a,b,c", "b": 44, "c": [10, 11, 12]}`).Err())

		// Helper function to verify tag values
		verifyTagVals := func(t *testing.T, res *redis.Cmd, expected map[string]struct{}) {
			require.NoError(t, res.Err())
			values, err := res.Result()
			require.NoError(t, err)
			for _, val := range values.([]interface{}) {
				tag := val.(string)
				_, exists := expected[tag]
				require.True(t, exists, "Unexpected tag value: %s", tag)
				delete(expected, tag)
			}
			require.Empty(t, expected, "Missing expected tag values")
		}

		// Query tag values for the field 'a', which is indexed as a tag field
		res := rdb.Do(ctx, "FT.TAGVALS", "testidx1", "a")
		expectedA := map[string]struct{}{
			"a": {}, "b": {}, "c": {}, "x": {}, "y": {}, "z": {},
		}
		verifyTagVals(t, res, expectedA)

		// Querying tag values for the field 'b', which is a numeric field, should return an empty result.
		res = rdb.Do(ctx, "FT.TAGVALS", "testidx1", "b")
		expectedB := map[string]struct{}{}
		verifyTagVals(t, res, expectedB)

		// Querying tag values for the field 'c', which is a vector field, should return an empty result.
		res = rdb.Do(ctx, "FT.TAGVALS", "testidx1", "c")
		expectedC := map[string]struct{}{}
		verifyTagVals(t, res, expectedC)
	})

	t.Run("FT.DROPINDEX", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "FT.DROPINDEX", "testidx1").Err())

		verify := func(t *testing.T) {
			require.Equal(t, []interface{}{}, rdb.Do(ctx, "FT._LIST").Val())
			infoRes := rdb.Do(ctx, "FT.INFO", "testidx1")
			require.Equal(t, "ERR index not found", infoRes.Err().Error())
		}
		verify(t)

		srv.Restart()
		verify(t)
	})

	t.Run("FT.SEARCH with expired keys", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "FT.CREATE", "testidx_expired", "ON", "HASH", "PREFIX", "1", "test_expired:", "SCHEMA", "a", "TAG", "b", "NUMERIC").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "test_expired:k1", "a", "x,y", "b", "11").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "test_expired:k2", "a", "x,z", "b", "22").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "test_expired:k3", "a", "y,z", "b", "33").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "test_expired:k4", "a", "x,y,z", "b", "44").Err())

		res := rdb.Do(ctx, "FT.SEARCHSQL", "select * from testidx_expired where a hastag \"z\" and b < 40")
		require.NoError(t, res.Err())
		// result should be [2 test_expired:k2 [a x,z b 22] test_expired:k3 [a y,z b 33]]
		require.Equal(t, 5, len(res.Val().([]interface{})))
		require.Equal(t, int64(2), res.Val().([]interface{})[0])
		require.Equal(t, "test_expired:k2", res.Val().([]interface{})[1])
		require.Equal(t, "test_expired:k3", res.Val().([]interface{})[3])

		require.NoError(t, rdb.Do(ctx, "EXPIRE", "test_expired:k2", 1).Err())
		time.Sleep(time.Millisecond * 1500) // wait for the key to expire

		res = rdb.Do(ctx, "FT.SEARCHSQL", "select * from testidx_expired where a hastag \"z\" and b < 40")
		require.NoError(t, res.Err())
		// result should be [1 test_expired:k3 [a y,z b 33]]
		require.Equal(t, 3, len(res.Val().([]interface{})))
		require.Equal(t, int64(1), res.Val().([]interface{})[0])
		require.Equal(t, "test_expired:k3", res.Val().([]interface{})[1])
	})
}

func TestSearchTag(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("FT.SEARCH with number literal tags", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "FT.CREATE", "testidx_number", "ON", "HASH", "PREFIX", "1", "testidx_number:", "SCHEMA", "a", "TAG").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "testidx_number:k1", "a", "3.1415926").Err())

		res := rdb.Do(ctx, "FT.SEARCH", "testidx_number", `@a:{3.1415926}`)
		require.NoError(t, res.Err())
		// result should be [1 testidx_number:k1 [a 3.1415926]]
		require.Equal(t, 3, len(res.Val().([]interface{})))
		require.Equal(t, int64(1), res.Val().([]interface{})[0])
		require.Equal(t, "testidx_number:k1", res.Val().([]interface{})[1])
	})

	t.Run("FT.SEARCH with escaped characters in tags", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "FT.CREATE", "testidx_escape", "ON", "HASH", "PREFIX", "1", "testidx_escape:", "SCHEMA", "a", "TAG").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "testidx_escape:k1", "a", "email@example.com").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "testidx_escape:k2", "a", "Hello World").Err())

		res := rdb.Do(ctx, "FT.SEARCH", "testidx_escape", `@a:{email\@example\.com}`)
		require.NoError(t, res.Err())
		// result should be [1 testidx_escape:k1 [a email@example.com]]
		require.Equal(t, 3, len(res.Val().([]interface{})))
		require.Equal(t, int64(1), res.Val().([]interface{})[0])
		require.Equal(t, "testidx_escape:k1", res.Val().([]interface{})[1])

		res = rdb.Do(ctx, "FT.SEARCH", "testidx_escape", `@a:{Hello\ World}`)
		require.NoError(t, res.Err())
		// result should be [1 testidx_escape:k2 [b Hello World]]
		require.Equal(t, 3, len(res.Val().([]interface{})))
		require.Equal(t, int64(1), res.Val().([]interface{})[0])
		require.Equal(t, "testidx_escape:k2", res.Val().([]interface{})[1])
	})

	t.Run("FT.SEARCH with case insensitive tags", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "FT.CREATE", "testidx_case_insensitive", "ON", "HASH", "PREFIX", "1", "testidx_case_insensitive:", "SCHEMA", "a", "TAG").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "testidx_case_insensitive:k1", "a", "Aa").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "testidx_case_insensitive:k2", "a", "Ab").Err())

		res := rdb.Do(ctx, "FT.SEARCH", "testidx_case_insensitive", `@a:{Ab}`)
		require.NoError(t, res.Err())
		// result should be [1 testidx_case_insensitive:k2 [a Ab]]
		require.Equal(t, 3, len(res.Val().([]interface{})))
		require.Equal(t, int64(1), res.Val().([]interface{})[0])
		require.Equal(t, "testidx_case_insensitive:k2", res.Val().([]interface{})[1])
	})
}

func TestSearchNumeric(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()

	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("FT.SEARCH reverse scan DBL_MAX", func(t *testing.T) {
		require.NoError(t, rdb.Do(ctx, "FT.CREATE", "testidx_dbl_max", "ON", "HASH", "PREFIX", "1", "testidx_dbl_max:", "SCHEMA", "a", "NUMERIC").Err())
		require.NoError(t, rdb.Do(ctx, "HSET", "testidx_dbl_max:k1", "a", math.MaxFloat64).Err())

		res := rdb.Do(ctx, "FT.SEARCH", "testidx_dbl_max", "*", "SORTBY", "a", "DESC")
		require.NoError(t, res.Err())
		// result should be [1 testidx_dbl_max:k1 [a 1.7976931348623157e+308]]
		require.Equal(t, 3, len(res.Val().([]interface{})))
		require.Equal(t, int64(1), res.Val().([]interface{})[0])
		require.Equal(t, "testidx_dbl_max:k1", res.Val().([]interface{})[1])
	})
}

func TestSearchTopNDescending(t *testing.T) {
	srv := util.StartServer(t, map[string]string{})
	defer srv.Close()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()
	ctx := context.Background()

	require.NoError(t, rdb.HSet(ctx, "rank:a", "n", 1).Err())
	require.NoError(t, rdb.HSet(ctx, "rank:b", "n", 2).Err())
	require.NoError(t, rdb.HSet(ctx, "rank:c", "n", 3).Err())
	require.NoError(t, rdb.HSet(ctx, "rank:missing", "other", "value").Err())
	require.NoError(t, rdb.Do(ctx, "FT.CREATE", "rank", "ON", "HASH", "PREFIX", 1, "rank:",
		"SCHEMA", "n", "NUMERIC", "NOINDEX").Err())

	for _, tc := range []struct {
		direction string
		offset    int
		key       string
	}{
		{"DESC", 0, "rank:c"},
		{"DESC", 1, "rank:b"},
		{"DESC", 3, "rank:missing"},
		{"ASC", 0, "rank:a"},
		{"ASC", 3, "rank:missing"},
	} {
		hits, err := rdb.Do(ctx, "FT.SEARCH", "rank", "*", "SORTBY", "n", tc.direction, "LIMIT", tc.offset, 1).Slice()
		require.NoError(t, err)
		require.Len(t, hits, 3)
		require.Equal(t, int64(1), hits[0])
		require.Equal(t, tc.key, hits[1])
	}
}
