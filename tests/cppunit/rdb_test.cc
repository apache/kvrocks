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
 *
 */
#include "storage/rdb/rdb.h"

#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/rdb_stream.h"
#include "config/config.h"
#include "rdb_util.h"
#include "storage/storage.h"
#include "test_base.h"
#include "types/redis_hash.h"
#include "types/redis_list.h"
#include "types/redis_set.h"
#include "types/redis_string.h"
#include "types/redis_zset.h"
#include "vendor/crc64.h"

class RDBTest : public TestBase {
 public:
  RDBTest(const RDBTest &) = delete;
  RDBTest &operator=(const RDBTest &) = delete;

 protected:
  explicit RDBTest() : ns_(kDefaultNamespace) {}
  ~RDBTest() override = default;
  void SetUp() override { crc64_init(); }

  void loadRdb(const std::string &path) {
    auto stream_ptr = std::make_unique<RdbFileStream>(path);
    auto s = stream_ptr->Open();
    ASSERT_TRUE(s.IsOK());

    RDB rdb(storage_.get(), ns_, std::move(stream_ptr));
    s = rdb.LoadRdb(*ctx_, 0);
    ASSERT_TRUE(s.IsOK());
  }

  void stringCheck(const std::string &key, const std::string &expect) {
    redis::String string_db(storage_.get(), ns_);
    std::string value;
    auto s = string_db.Get(*ctx_, key, &value);
    ASSERT_TRUE(s.ok());
    ASSERT_TRUE(expect == value);
  }

  void setCheck(const std::string &key, const std::vector<std::string> &expect) {
    redis::Set set_db(storage_.get(), ns_);
    std::vector<std::string> members;
    auto s = set_db.Members(*ctx_, key, &members);
    ASSERT_TRUE(s.ok());
    ASSERT_TRUE(expect == members);
  }

  void hashCheck(const std::string &key, const std::map<std::string, std::string> &expect) {
    redis::Hash hash_db(storage_.get(), ns_);
    std::vector<FieldValue> field_values;
    auto s = hash_db.GetAll(*ctx_, key, &field_values);
    ASSERT_TRUE(s.ok());

    // size check
    ASSERT_TRUE(field_values.size() == expect.size());
    for (const auto &p : field_values) {
      auto iter = expect.find(p.field);
      if (iter == expect.end()) {
        ASSERT_TRUE(false);
      }
      ASSERT_TRUE(iter->second == p.value);
    }
  }

  void listCheck(const std::string &key, const std::vector<std::string> &expect) {
    redis::List list_db(storage_.get(), ns_);
    std::vector<std::string> values;
    auto s = list_db.Range(*ctx_, key, 0, -1, &values);
    ASSERT_TRUE(s.ok());
    ASSERT_TRUE(expect == values);
  }

  void zsetCheck(const std::string &key, const std::vector<MemberScore> &expect) {
    redis::ZSet zset_db(storage_.get(), ns_);
    std::vector<MemberScore> member_scores;

    RangeRankSpec spec;
    auto s = zset_db.RangeByRank(*ctx_, key, spec, &member_scores, nullptr);
    ASSERT_TRUE(s.ok());
    ASSERT_TRUE(expect.size() == member_scores.size());
    for (size_t i = 0; i < expect.size(); ++i) {
      ASSERT_TRUE(expect[i].member == member_scores[i].member);
      ASSERT_TRUE(std::fabs(expect[i].score - member_scores[i].score) < 0.000001);
    }
  }

  rocksdb::Status keyExist(const std::string &key) {
    redis::Database redis(storage_.get(), ns_);
    return redis.KeyExist(*ctx_, key);
  }

  void flushDB() {
    redis::Database redis(storage_.get(), ns_);
    auto s = redis.FlushDB(*ctx_);
    ASSERT_TRUE(s.ok());
  }

  void encodingDataCheck();

  std::string ns_;
  std::string tmp_rdb_;
};

void RDBTest::encodingDataCheck() {
  // string
  stringCheck("compressible",
              "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
              "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
  stringCheck("string", "Hello World");
  stringCheck("number", "10");

  // list
  std::vector<std::string> list_expect = {"1", "2", "3", "a", "b", "c", "100000", "6000000000",
                                          "1", "2", "3", "a", "b", "c", "100000", "6000000000",
                                          "1", "2", "3", "a", "b", "c", "100000", "6000000000"};
  listCheck("list", list_expect);

  std::vector<std::string> list_zipped_expect = {"1", "2", "3", "a", "b", "c", "100000", "6000000000"};
  listCheck("list_zipped", list_zipped_expect);

  // set
  std::vector<std::string> set_expect = {"1", "100000", "2", "3", "6000000000", "a", "b", "c"};
  setCheck("set", set_expect);

  std::vector<std::string> set_zipped_1_expect = {"1", "2", "3", "4"};
  setCheck("set_zipped_1", set_zipped_1_expect);

  std::vector<std::string> set_zipped_2_expect = {"100000", "200000", "300000", "400000"};
  setCheck("set_zipped_2", set_zipped_2_expect);

  std::vector<std::string> set_zipped_3_expect = {"1000000000", "2000000000", "3000000000",
                                                  "4000000000", "5000000000", "6000000000"};
  setCheck("set_zipped_3", set_zipped_3_expect);

  // hash
  std::map<std::string, std::string> hash_expect = {{"a", "1"},     {"aa", "10"},   {"aaa", "100"},       {"b", "2"},
                                                    {"bb", "20"},   {"bbb", "200"}, {"c", "3"},           {"cc", "30"},
                                                    {"ccc", "300"}, {"ddd", "400"}, {"eee", "5000000000"}};
  hashCheck("hash", hash_expect);

  std::map<std::string, std::string> hash_zipped_expect = {
      {"a", "1"},
      {"b", "2"},
      {"c", "3"},
  };
  hashCheck("hash_zipped", hash_zipped_expect);

  // zset
  std::vector<MemberScore> zset_expect = {
      {"a", 1},     {"b", 2},     {"c", 3},     {"aa", 10},     {"bb", 20},          {"cc", 30},
      {"aaa", 100}, {"bbb", 200}, {"ccc", 300}, {"aaaa", 1000}, {"cccc", 123456789}, {"bbbb", 5000000000}};
  zsetCheck("zset", zset_expect);

  std::vector<MemberScore> zset_zipped_expect = {
      {"a", 1},
      {"b", 2},
      {"c", 3},
  };
  zsetCheck("zset_zipped", zset_zipped_expect);
}

std::string ConvertToString(const char *data, size_t len) { return {data, data + len}; }

TEST_F(RDBTest, LoadEncodings) {
  std::map<std::string, std::string> data;
  data.insert({"encodings.rdb", ConvertToString(encodings_rdb_payload, sizeof(encodings_rdb_payload) - 1)});
  data.insert(
      {"encodings_ver10.rdb", ConvertToString(encodings_ver10_rdb_payload, sizeof(encodings_ver10_rdb_payload) - 1)});
  for (const auto &kv : data) {
    tmp_rdb_ = kv.first;
    ScopedTestRDBFile temp(tmp_rdb_, kv.second.data(), kv.second.size());
    loadRdb(tmp_rdb_);
    encodingDataCheck();
    flushDB();
  }
}

TEST_F(RDBTest, LoadHashZipMap) {
  tmp_rdb_ = "hash-zipmap.rdb";
  ScopedTestRDBFile temp(tmp_rdb_, hash_zipmap_payload, sizeof(hash_zipmap_payload) - 1);
  loadRdb(tmp_rdb_);

  // hash
  std::map<std::string, std::string> hash_expect = {
      {"f1", "v1"},
      {"f2", "v2"},
  };
  hashCheck("hash", hash_expect);
}

TEST_F(RDBTest, LoadHashZipList) {
  tmp_rdb_ = "hash-ziplist.rdb";
  ScopedTestRDBFile temp(tmp_rdb_, hash_ziplist_payload, sizeof(hash_ziplist_payload) - 1);
  loadRdb(tmp_rdb_);

  // hash
  std::map<std::string, std::string> hash_expect = {
      {"f1", "v1"},
      {"f2", "v2"},
  };
  hashCheck("hash", hash_expect);
}

TEST_F(RDBTest, LoadListQuickList) {
  tmp_rdb_ = "list-quicklist.rdb";
  ScopedTestRDBFile temp(tmp_rdb_, list_quicklist_payload, sizeof(list_quicklist_payload) - 1);
  loadRdb(tmp_rdb_);

  // list
  std::vector<std::string> list_expect = {"7"};
  listCheck("list", list_expect);
}

TEST_F(RDBTest, LoadZSetZipList) {
  tmp_rdb_ = "zset-ziplist.rdb";
  ScopedTestRDBFile temp(tmp_rdb_, zset_ziplist_payload, sizeof(zset_ziplist_payload) - 1);
  loadRdb(tmp_rdb_);

  // zset
  std::vector<MemberScore> zset_expect = {
      {"one", 1},
      {"two", 2},
  };
  zsetCheck("zset", zset_expect);
}

TEST_F(RDBTest, LoadEmptyKeys) {
  tmp_rdb_ = "corrupt_empty_keys.rdb";
  ScopedTestRDBFile temp(tmp_rdb_, corrupt_empty_keys_payload, sizeof(corrupt_empty_keys_payload) - 1);
  loadRdb(tmp_rdb_);

  /* corrupt_empty_keys.rdb contains 9 keys with empty value:
   "set"  "hash" "list_ziplist" "zset" "zset_listpack" "hash_ziplist" "list_quicklist" "zset_ziplist"
   "list_quicklist_empty_ziplist"
  */

  // string
  rocksdb::Status s = keyExist("empty_string");  // empty_string not exist in rdb file
  ASSERT_TRUE(s.IsNotFound());

  // list
  s = keyExist("list_ziplist");
  ASSERT_TRUE(s.IsNotFound());

  s = keyExist("list_quicklist");
  ASSERT_TRUE(s.IsNotFound());

  s = keyExist("list_quicklist_empty_ziplist");

  // set
  s = keyExist("set");
  ASSERT_TRUE(s.IsNotFound());

  // hash
  s = keyExist("hash");
  ASSERT_TRUE(s.IsNotFound());

  s = keyExist("hash_ziplist");
  ASSERT_TRUE(s.IsNotFound());

  // zset
  s = keyExist("zset");
  ASSERT_TRUE(s.IsNotFound());

  s = keyExist("zset_ziplist");
  ASSERT_TRUE(s.IsNotFound());

  s = keyExist("zset_listpack");
  ASSERT_TRUE(s.IsNotFound());
}

TEST_F(RDBTest, SaveStringObjectCanonicalIntEncoding) {
  // Expected behavior matches Redis rdbTryIntegerEncoding / string2ll (issue #3854):
  // only canonical base-10 integers in the 32-bit signed range use RDB integer encoding,
  // while non-canonical forms (leading zeros, "-0") and out-of-range values are stored verbatim.
  auto encode_and_roundtrip = [this](const std::string &value) -> std::string {
    RDB writer(storage_.get(), ns_, std::make_unique<RdbStringStream>(""));
    EXPECT_TRUE(writer.SaveStringObject(value).IsOK());
    std::string encoded = static_cast<RdbStringStream *>(writer.GetStream().get())->GetInput();

    RDB reader(storage_.get(), ns_, std::make_unique<RdbStringStream>(encoded));
    auto decoded = reader.LoadStringObject();
    EXPECT_TRUE(decoded.IsOK());
    if (decoded.IsOK()) {
      EXPECT_EQ(*decoded, value);
    }
    return encoded;
  };

  struct CanonicalCase {
    std::string value;
    uint8_t enc_byte;
    size_t encoded_len;
  };
  const std::vector<CanonicalCase> canonical_cases = {
      // RDBEncInt8
      {"0", 0xc0, 2},
      {"1", 0xc0, 2},
      {"-1", 0xc0, 2},
      {"127", 0xc0, 2},
      {"-128", 0xc0, 2},
      // RDBEncInt16
      {"128", 0xc1, 3},
      {"-129", 0xc1, 3},
      {"32767", 0xc1, 3},
      {"-32768", 0xc1, 3},
      // RDBEncInt32
      {"32768", 0xc2, 5},
      {"-32769", 0xc2, 5},
      {"2147483647", 0xc2, 5},
      {"-2147483648", 0xc2, 5},
  };
  for (const auto &tc : canonical_cases) {
    std::string encoded = encode_and_roundtrip(tc.value);
    ASSERT_EQ(encoded.size(), tc.encoded_len) << "value: " << tc.value;
    ASSERT_EQ(static_cast<uint8_t>(encoded[0]), tc.enc_byte) << "value: " << tc.value;
  }

  const std::vector<std::string> verbatim_cases = {
      // Non-canonical integer-like strings (leading zeros, negative zero, signs, whitespace, embedded NUL)
      "00",
      "000",
      "01",
      "007",
      "02134",
      "00000000000",
      "00000000001",
      "-0",
      "-00",
      "-01",
      "-007",
      "-02134",
      "-0000000001",
      "+0",
      "+1",
      " 1",
      "1 ",
      "-",
      "",
      std::string("1\0", 2),
      std::string("0\0", 2),
      std::string("-1\0", 3),
      // Out of 32-bit signed integer range
      "2147483648",
      "-2147483649",
  };
  for (const auto &val : verbatim_cases) {
    std::string encoded = encode_and_roundtrip(val);
    std::string expected = std::string(1, static_cast<char>(val.size())) + val;
    ASSERT_EQ(encoded, expected) << "value len=" << val.size() << " value=" << val;
  }
}