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

#include <gtest/gtest.h>

#include <memory>

#include "string_util.h"
#include "test_base.h"
#include "time_util.h"
#include "types/redis_string.h"

class RedisStringTest : public TestBase {
 protected:
  explicit RedisStringTest() { string_ = std::make_unique<redis::String>(storage_.get(), "string_ns"); }
  ~RedisStringTest() override = default;

  void SetUp() override {
    key_ = "test-string-key";
    pairs_ = {
        {"test-string-key1", "test-strings-value1"}, {"test-string-key2", "test-strings-value2"},
        {"test-string-key3", "test-strings-value3"}, {"test-string-key4", "test-strings-value4"},
        {"test-string-key5", "test-strings-value5"}, {"test-string-key6", "test-strings-value6"},
    };
  }

  std::unique_ptr<redis::String> string_;
  std::vector<StringPair> pairs_;
};

TEST_F(RedisStringTest, Append) {
  uint64_t ret = 0;
  for (size_t i = 0; i < 32; i++) {
    rocksdb::Status s = string_->Append(*ctx_, key_, "a", &ret);
    EXPECT_TRUE(s.ok());
    EXPECT_EQ(static_cast<uint64_t>(i + 1), ret);
  }
  auto s = string_->Del(*ctx_, key_);
}

TEST_F(RedisStringTest, GetAndSet) {
  for (auto &pair : pairs_) {
    string_->Set(*ctx_, pair.key.ToString(), pair.value.ToString());
  }
  for (auto &pair : pairs_) {
    std::string got_value;
    string_->Get(*ctx_, pair.key.ToString(), &got_value);
    EXPECT_EQ(pair.value, got_value);
  }
  for (auto &pair : pairs_) {
    auto s = string_->Del(*ctx_, pair.key);
  }
}

TEST_F(RedisStringTest, MGetAndMSet) {
  string_->MSet(*ctx_, pairs_);
  std::vector<Slice> keys;
  std::vector<std::string> values;
  keys.reserve(pairs_.size());
  for (const auto &pair : pairs_) {
    keys.emplace_back(pair.key);
  }
  string_->MGet(*ctx_, keys, &values);
  for (size_t i = 0; i < pairs_.size(); i++) {
    EXPECT_EQ(pairs_[i].value, values[i]);
  }
  for (auto &pair : pairs_) {
    auto s = string_->Del(*ctx_, pair.key);
  }
}

TEST_F(RedisStringTest, IncrByFloat) {
  double f = 0.0;
  double max_float = std::numeric_limits<double>::max();
  string_->IncrByFloat(*ctx_, key_, 1.0, &f);
  EXPECT_EQ(1.0, f);
  string_->IncrByFloat(*ctx_, key_, max_float - 1, &f);
  EXPECT_EQ(max_float, f);
  string_->IncrByFloat(*ctx_, key_, 1.2, &f);
  EXPECT_EQ(max_float, f);
  string_->IncrByFloat(*ctx_, key_, -1 * max_float, &f);
  EXPECT_EQ(0, f);
  string_->IncrByFloat(*ctx_, key_, -1 * max_float, &f);
  EXPECT_EQ(-1 * max_float, f);
  string_->IncrByFloat(*ctx_, key_, -1.2, &f);
  EXPECT_EQ(-1 * max_float, f);
  // key hold value is not the number
  string_->Set(*ctx_, key_, "abc");
  rocksdb::Status s = string_->IncrByFloat(*ctx_, key_, 1.2, &f);
  EXPECT_TRUE(s.IsInvalidArgument());
  s = string_->Del(*ctx_, key_);
}

TEST_F(RedisStringTest, IncrByFloatStoredFormat) {
  double f = 0.0;
  std::string value;

  // Stored value should use compact format without trailing zeros
  auto s = string_->IncrByFloat(*ctx_, key_, 10.5, &f);
  EXPECT_TRUE(s.ok());
  EXPECT_DOUBLE_EQ(10.5, f);
  s = string_->Get(*ctx_, key_, &value);
  EXPECT_TRUE(s.ok());
  EXPECT_EQ("10.5", value);

  s = string_->Del(*ctx_, key_);
  EXPECT_TRUE(s.ok());

  // Integer-valued floats should not have decimal point
  s = string_->IncrByFloat(*ctx_, key_, 3.0, &f);
  EXPECT_TRUE(s.ok());
  s = string_->Get(*ctx_, key_, &value);
  EXPECT_TRUE(s.ok());
  EXPECT_EQ("3", value);

  // Subsequent IncrByFloat should parse the stored compact format correctly
  s = string_->IncrByFloat(*ctx_, key_, 1.5, &f);
  EXPECT_TRUE(s.ok());
  EXPECT_DOUBLE_EQ(4.5, f);
  s = string_->Get(*ctx_, key_, &value);
  EXPECT_TRUE(s.ok());
  EXPECT_EQ("4.5", value);

  s = string_->Del(*ctx_, key_);
}

TEST_F(RedisStringTest, IncrBy) {
  int64_t ret = 0;
  string_->IncrBy(*ctx_, key_, 1, &ret);
  EXPECT_EQ(1, ret);
  string_->IncrBy(*ctx_, key_, INT64_MAX - 1, &ret);
  EXPECT_EQ(INT64_MAX, ret);
  rocksdb::Status s = string_->IncrBy(*ctx_, key_, 1, &ret);
  EXPECT_TRUE(s.IsInvalidArgument());
  string_->IncrBy(*ctx_, key_, INT64_MIN + 1, &ret);
  EXPECT_EQ(0, ret);
  string_->IncrBy(*ctx_, key_, INT64_MIN, &ret);
  EXPECT_EQ(INT64_MIN, ret);
  s = string_->IncrBy(*ctx_, key_, -1, &ret);
  EXPECT_TRUE(s.IsInvalidArgument());
  // key hold value is not the number
  string_->Set(*ctx_, key_, "abc");
  s = string_->IncrBy(*ctx_, key_, 1, &ret);
  EXPECT_TRUE(s.IsInvalidArgument());
  s = string_->Del(*ctx_, key_);
}

TEST_F(RedisStringTest, IncrEXBounds) {
  StringIncrEXResult<int64_t> result;
  auto incr = [&](const StringIncrEXArgs<int64_t> &args, int64_t value, int64_t applied) {
    auto s = string_->IncrEX(*ctx_, key_, args, &result);
    ASSERT_TRUE(s.ok()) << s.ToString();
    EXPECT_EQ(value, result.value);
    EXPECT_EQ(applied, result.increment);
  };

  // A rejected operation must not create the key
  incr({.increment = 11, .upper_bound = 10}, 0, 0);
  std::string value;
  EXPECT_TRUE(string_->Get(*ctx_, key_, &value).IsNotFound());

  incr({}, 1, 1);
  incr({.increment = 9, .upper_bound = 10}, 10, 9);
  incr({.upper_bound = 10}, 10, 0);
  incr({.increment = -11, .lower_bound = 0}, 10, 0);
  incr({.increment = -11, .lower_bound = 0, .saturate = true}, 0, -10);
  incr({.increment = 15, .upper_bound = 10, .saturate = true}, 10, 10);

  // The current value is already out of bounds
  incr({.increment = -1, .upper_bound = 5}, 10, 0);
  incr({.increment = 1, .upper_bound = 5, .saturate = true}, 5, -5);

  EXPECT_TRUE(string_->Del(*ctx_, key_).ok());
}

TEST_F(RedisStringTest, IncrEXOverflow) {
  StringIncrEXResult<int64_t> result;
  string_->Set(*ctx_, key_, std::to_string(INT64_MAX - 7));
  EXPECT_TRUE(string_->IncrEX(*ctx_, key_, {.increment = INT64_MAX}, &result).ok());
  EXPECT_EQ(INT64_MAX - 7, result.value);
  EXPECT_EQ(0, result.increment);
  EXPECT_TRUE(string_->IncrEX(*ctx_, key_, {.increment = INT64_MAX, .saturate = true}, &result).ok());
  EXPECT_EQ(INT64_MAX, result.value);
  EXPECT_EQ(7, result.increment);
  // The distance from INT64_MAX to INT64_MIN doesn't fit in int64_t
  auto s = string_->IncrEX(*ctx_, key_, {.increment = -1, .upper_bound = INT64_MIN, .saturate = true}, &result);
  EXPECT_TRUE(s.IsInvalidArgument());

  string_->Set(*ctx_, key_, std::to_string(INT64_MIN + 8));
  EXPECT_TRUE(string_->IncrEX(*ctx_, key_, {.increment = INT64_MIN, .saturate = true}, &result).ok());
  EXPECT_EQ(INT64_MIN, result.value);
  EXPECT_EQ(-8, result.increment);

  constexpr double max = std::numeric_limits<double>::max();
  StringIncrEXResult<double> float_result;
  EXPECT_TRUE(string_->Del(*ctx_, key_).ok());
  EXPECT_TRUE(string_->IncrEX(*ctx_, key_, StringIncrEXArgs<double>{.increment = max}, &float_result).ok());
  EXPECT_TRUE(string_->IncrEX(*ctx_, key_, StringIncrEXArgs<double>{.increment = max}, &float_result).ok());
  EXPECT_EQ(max, float_result.value);
  EXPECT_EQ(0, float_result.increment);

  EXPECT_TRUE(string_->Del(*ctx_, key_).ok());
}

TEST_F(RedisStringTest, IncrEXExpire) {
  StringIncrEXResult<int64_t> result;
  auto incr = [&](const StringIncrEXArgs<int64_t> &args) {
    auto s = string_->IncrEX(*ctx_, key_, args, &result);
    ASSERT_TRUE(s.ok()) << s.ToString();
  };
  auto expect_ttl = [&](int64_t min, int64_t max) {
    int64_t ttl = 0;
    ASSERT_TRUE(string_->TTL(*ctx_, key_, &ttl).ok());
    EXPECT_GE(ttl, min);
    EXPECT_LE(ttl, max);
  };
  uint64_t now = util::GetTimeStampMS();

  incr({});
  expect_ttl(-1, -1);
  incr({.expire = now + 100000, .enx = true});
  expect_ttl(50000, 100000);
  // The existing TTL is kept with no expiration option, with ENX, and when the operation is rejected
  incr({});
  expect_ttl(50000, 100000);
  incr({.expire = now + 900000, .enx = true});
  expect_ttl(50000, 100000);
  incr({.upper_bound = 4, .expire = now + 900000});
  EXPECT_EQ(0, result.increment);
  expect_ttl(50000, 100000);
  incr({.upper_bound = 4, .saturate = true, .expire = now + 900000});
  EXPECT_EQ(4, result.value);
  expect_ttl(800000, 900000);
  incr({.persist = true});
  EXPECT_EQ(5, result.value);
  expect_ttl(-1, -1);

  EXPECT_TRUE(string_->Del(*ctx_, key_).ok());
}

TEST_F(RedisStringTest, GetEmptyValue) {
  const std::string key = "empty_value_key";
  auto s = string_->Set(*ctx_, key, "");
  EXPECT_TRUE(s.ok());
  std::string value;
  s = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(s.ok() && value.empty());
}

TEST_F(RedisStringTest, GetSet) {
  int64_t ttl = 0;
  int64_t now = 0;
  rocksdb::Env::Default()->GetCurrentTime(&now);
  std::vector<std::string> values = {"a", "b", "c", "d"};
  for (size_t i = 0; i < values.size(); i++) {
    std::optional<std::string> old_value;
    auto s = string_->Expire(*ctx_, key_, now * 1000 + 100000);
    string_->GetSet(*ctx_, key_, values[i], old_value);
    if (i != 0) {
      EXPECT_EQ(values[i - 1], old_value);
      auto s = string_->TTL(*ctx_, key_, &ttl);
      EXPECT_TRUE(ttl == -1);
    } else {
      EXPECT_TRUE(!old_value.has_value());
    }
  }
  auto s = string_->Del(*ctx_, key_);
}

TEST_F(RedisStringTest, DelEX) {
  DelExOption option = {DelExOption::NONE, ""};
  bool deleted = false;

  std::string key = "test-string-key69";
  std::string value = "test-strings-value69";
  auto status = string_->Set(*ctx_, key, value);
  ASSERT_TRUE(status.ok());
  status = string_->Get(*ctx_, key, &value);
  ASSERT_TRUE(status.ok() && !status.IsNotFound());
  EXPECT_EQ("test-strings-value69", value);

  // Check no args delete works
  auto s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_TRUE(deleted);
  EXPECT_EQ(option.type, DelExOption::NONE);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(!status.ok() && status.IsNotFound());
  EXPECT_NE("test-strings-value69", value);

  // Check no args delete on same key
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.IsNotFound());
  EXPECT_FALSE(deleted);

  // Check no args delete on invalid/notfound key
  key = "random";
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.IsNotFound());
  EXPECT_FALSE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(!status.ok() && status.IsNotFound());

  // Checking true false cases for all args
  key = "test-string-key69";
  value = "test-strings-value69";
  status = string_->Set(*ctx_, key, value);
  EXPECT_TRUE(status.ok());
  option.type = DelExOption::IFDEQ;
  option.value = "xxxxxxxxxxxxxxxx";
  deleted = false;
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_FALSE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(status.ok() && !status.IsNotFound());
  EXPECT_EQ("test-strings-value69", value);

  option.type = DelExOption::IFDEQ;
  option.value = util::StringDigest(value);
  deleted = false;
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_TRUE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(!status.ok());
  EXPECT_TRUE(status.IsNotFound());
  EXPECT_NE("test-strings-value69", value);

  key = "test-string-key69";
  value = "test-strings-value69";
  status = string_->Set(*ctx_, key, value);
  EXPECT_TRUE(status.ok());
  option.type = DelExOption::IFDNE;
  option.value = util::StringDigest(value);
  deleted = false;
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_FALSE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(status.ok() && !status.IsNotFound());
  EXPECT_EQ("test-strings-value69", value);

  option.type = DelExOption::IFDNE;
  option.value = "xxxxxxxxxxxxxxxx";
  deleted = false;
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_TRUE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(!status.ok());
  EXPECT_TRUE(status.IsNotFound());
  EXPECT_NE("test-strings-value69", value);

  key = "test-string-key69";
  value = "test-strings-value69";
  status = string_->Set(*ctx_, key, value);
  EXPECT_TRUE(status.ok());
  option.type = DelExOption::IFEQ;
  option.value = "random";
  deleted = false;
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_FALSE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(status.ok() && !status.IsNotFound());
  EXPECT_EQ("test-strings-value69", value);

  option.type = DelExOption::IFEQ;
  option.value = "test-strings-value69";
  deleted = false;
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_TRUE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(!status.ok());
  EXPECT_TRUE(status.IsNotFound());
  EXPECT_NE("test-strings-value69", value);

  key = "test-string-key69";
  value = "test-strings-value69";
  status = string_->Set(*ctx_, key, value);
  EXPECT_TRUE(status.ok());
  option.type = DelExOption::IFNE;
  option.value = "test-strings-value69";
  deleted = false;
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_FALSE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(status.ok() && !status.IsNotFound());
  EXPECT_EQ("test-strings-value69", value);

  option.type = DelExOption::IFNE;
  option.value = "random";
  deleted = false;
  s = string_->DelEX(*ctx_, key, option, deleted);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(s.IsNotFound());
  EXPECT_TRUE(deleted);
  status = string_->Get(*ctx_, key, &value);
  EXPECT_TRUE(!status.ok());
  EXPECT_TRUE(status.IsNotFound());
  EXPECT_NE("test-strings-value69", value);
}

TEST_F(RedisStringTest, GetDel) {
  for (auto &pair : pairs_) {
    string_->Set(*ctx_, pair.key.ToString(), pair.value.ToString());
  }
  for (auto &pair : pairs_) {
    std::string got_value;
    string_->GetDel(*ctx_, pair.key.ToString(), &got_value);
    EXPECT_EQ(pair.value, got_value);

    std::string second_got_value;
    auto s = string_->GetDel(*ctx_, pair.key.ToString(), &second_got_value);
    EXPECT_TRUE(!s.ok() && s.IsNotFound());
  }
}

TEST_F(RedisStringTest, MSetXX) {
  bool flag = false;
  string_->SetXX(*ctx_, key_, "test-value", util::GetTimeStampMS() + 3000, &flag);
  EXPECT_FALSE(flag);
  string_->Set(*ctx_, key_, "test-value");
  string_->SetXX(*ctx_, key_, "test-value", util::GetTimeStampMS() + 3000, &flag);
  EXPECT_TRUE(flag);
  int64_t ttl = 0;
  auto s = string_->TTL(*ctx_, key_, &ttl);
  EXPECT_TRUE(ttl >= 2000 && ttl <= 4000);
  s = string_->Del(*ctx_, key_);
}

TEST_F(RedisStringTest, MSetNX) {
  bool flag = false;
  string_->MSetNX(*ctx_, pairs_, &flag);
  EXPECT_TRUE(flag);
  std::vector<Slice> keys;
  std::vector<std::string> values;
  keys.reserve(pairs_.size());
  for (const auto &pair : pairs_) {
    keys.emplace_back(pair.key);
  }
  string_->MGet(*ctx_, keys, &values);
  for (size_t i = 0; i < pairs_.size(); i++) {
    EXPECT_EQ(pairs_[i].value, values[i]);
  }

  std::vector<StringPair> new_pairs{
      {"a", "1"}, {"b", "2"}, {"c", "3"}, {pairs_[0].key, pairs_[0].value}, {"d", "4"},
  };
  string_->MSetNX(*ctx_, pairs_, &flag);
  EXPECT_FALSE(flag);

  for (auto &pair : pairs_) {
    auto s = string_->Del(*ctx_, pair.key);
  }
}

TEST_F(RedisStringTest, MSetNXWithTTL) {
  bool flag = false;
  string_->SetNX(*ctx_, key_, "test-value", util::GetTimeStampMS() + 3000, &flag);
  int64_t ttl = 0;
  auto s = string_->TTL(*ctx_, key_, &ttl);
  EXPECT_TRUE(ttl >= 2000 && ttl <= 4000);
  s = string_->Del(*ctx_, key_);
}

TEST_F(RedisStringTest, MSetEX) {
  {
    bool flag = false;
    string_->MSetEX(*ctx_, pairs_, {0, StringSetType::NX, false}, &flag);
    EXPECT_TRUE(flag);
    std::vector<Slice> keys;
    std::vector<std::string> values;
    keys.reserve(pairs_.size());
    for (const auto &pair : pairs_) {
      keys.emplace_back(pair.key);
    }
    string_->MGet(*ctx_, keys, &values);
    for (const auto &pair : pairs_) {
      int64_t ttl = 0;
      auto s = string_->TTL(*ctx_, pair.key.ToString(), &ttl);
      EXPECT_EQ(ttl, -1);
    }
  }
  {
    bool flag = false;
    pairs_.emplace_back(StringPair{"a", "1"});
    string_->MSetEX(*ctx_, pairs_, {0, StringSetType::XX, true}, &flag);
    EXPECT_FALSE(flag);
  }
  for (auto &pair : pairs_) {
    auto s = string_->Del(*ctx_, pair.key);
  }
}

TEST_F(RedisStringTest, MSetEXWithTTL) {
  {
    bool flag = false;
    string_->MSetEX(*ctx_, pairs_, {util::GetTimeStampMS() + 3000, StringSetType::NONE, false}, &flag);
    EXPECT_TRUE(flag);
    for (const auto &pair : pairs_) {
      int64_t ttl = 0;
      auto s = string_->TTL(*ctx_, pair.key.ToString(), &ttl);
      EXPECT_TRUE(ttl >= 2000 && ttl <= 4000);
    }
  }
  {
    bool flag = false;
    pairs_[0].value = "new-test-strings-value1";
    pairs_[1].value = "new-test-strings-value2";
    string_->MSetEX(*ctx_, pairs_, {0, StringSetType::XX, true}, &flag);
    EXPECT_TRUE(flag);
    std::vector<Slice> keys;
    std::vector<std::string> values;
    keys.reserve(pairs_.size());
    for (const auto &pair : pairs_) {
      keys.emplace_back(pair.key);
    }
    string_->MGet(*ctx_, keys, &values);
    for (size_t i = 0; i < pairs_.size(); i++) {
      EXPECT_EQ(pairs_[i].value, values[i]);
      int64_t ttl = 0;
      auto s = string_->TTL(*ctx_, pairs_[i].key.ToString(), &ttl);
      EXPECT_TRUE(ttl >= 2000 && ttl <= 4000);
    }
  }
  for (auto &pair : pairs_) {
    auto s = string_->Del(*ctx_, pair.key);
  }
}

TEST_F(RedisStringTest, SetEX) {
  string_->SetEX(*ctx_, key_, "test-value", util::GetTimeStampMS() + 3000);
  int64_t ttl = 0;
  auto s = string_->TTL(*ctx_, key_, &ttl);
  EXPECT_TRUE(ttl >= 2000 && ttl <= 4000);
  s = string_->Del(*ctx_, key_);
}

TEST_F(RedisStringTest, SetRange) {
  uint64_t ret = 0;
  string_->Set(*ctx_, key_, "hello,world");
  string_->SetRange(*ctx_, key_, 6, "redis", &ret);
  EXPECT_EQ(11, ret);
  std::string value;
  string_->Get(*ctx_, key_, &value);
  EXPECT_EQ("hello,redis", value);

  string_->SetRange(*ctx_, key_, 6, "test", &ret);
  EXPECT_EQ(11, ret);
  string_->Get(*ctx_, key_, &value);
  EXPECT_EQ("hello,tests", value);

  string_->SetRange(*ctx_, key_, 6, "redis-1234", &ret);
  string_->Get(*ctx_, key_, &value);
  EXPECT_EQ("hello,redis-1234", value);

  string_->SetRange(*ctx_, key_, 15, "1", &ret);
  EXPECT_EQ(16, ret);
  string_->Get(*ctx_, key_, &value);
  EXPECT_EQ(16, value.size());
  auto s = string_->Del(*ctx_, key_);

  string_->SetEX(*ctx_, key_, "test-value", 1);
  sleep(2);
  s = string_->Get(*ctx_, key_, &value);
  EXPECT_TRUE(s.IsNotFound());
  string_->SetRange(*ctx_, key_, 0, "12345", &ret);
  EXPECT_EQ(5, ret);
  string_->Get(*ctx_, key_, &value);
  EXPECT_EQ("12345", value);
}

TEST_F(RedisStringTest, CAS) {
  int flag = 0;
  std::string key = "cas_key", value = "cas_value", new_value = "new_value";

  auto status = string_->Set(*ctx_, key, value);
  ASSERT_TRUE(status.ok());

  status = string_->CAS(*ctx_, "non_exist_key", value, new_value, util::GetTimeStampMS() + 10000, &flag);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(-1, flag);

  status = string_->CAS(*ctx_, key, "cas_value_err", new_value, util::GetTimeStampMS() + 10000, &flag);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(0, flag);

  status = string_->CAS(*ctx_, key, value, new_value, util::GetTimeStampMS() + 10000, &flag);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(1, flag);

  std::string current_value;
  status = string_->Get(*ctx_, key, &current_value);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(new_value, current_value);

  int64_t ttl = 0;
  status = string_->TTL(*ctx_, key, &ttl);
  EXPECT_TRUE(ttl >= 9000 && ttl <= 11000);

  status = string_->Del(*ctx_, key);
}

TEST_F(RedisStringTest, CAD) {
  int ret = 0;
  std::string key = "cas_key", value = "cas_value";

  auto status = string_->Set(*ctx_, key, value);
  ASSERT_TRUE(status.ok());

  status = string_->CAD(*ctx_, "non_exist_key", value, &ret);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(-1, ret);

  status = string_->CAD(*ctx_, key, "cas_value_err", &ret);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(0, ret);

  status = string_->CAD(*ctx_, key, value, &ret);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(1, ret);

  std::string current_value;
  status = string_->Get(*ctx_, key, &current_value);
  ASSERT_TRUE(status.IsNotFound());

  status = string_->Del(*ctx_, key);
}

TEST_F(RedisStringTest, LCS) {
  auto expect_result_eq = [](const StringLCSIdxResult &val1, const StringLCSIdxResult &val2) {
    ASSERT_EQ(val1.len, val2.len);
    ASSERT_EQ(val1.matches.size(), val2.matches.size());
    for (size_t i = 0; i < val1.matches.size(); i++) {
      ASSERT_EQ(val1.matches[i].match_len, val2.matches[i].match_len);
      ASSERT_EQ(val1.matches[i].a.start, val2.matches[i].a.start);
      ASSERT_EQ(val1.matches[i].a.end, val2.matches[i].a.end);
      ASSERT_EQ(val1.matches[i].b.start, val2.matches[i].b.start);
      ASSERT_EQ(val1.matches[i].b.end, val2.matches[i].b.end);
    }
  };

  StringLCSResult rst;
  std::string key1 = "lcs_key1";
  std::string key2 = "lcs_key2";
  std::string value1 = "abcdef";
  std::string value2 = "acdf";

  auto status = string_->Set(*ctx_, key1, value1);
  ASSERT_TRUE(status.ok());
  status = string_->Set(*ctx_, key2, value2);
  ASSERT_TRUE(status.ok());

  status = string_->LCS(*ctx_, key1, key2, {}, &rst);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ("acdf", std::get<std::string>(rst));

  status = string_->LCS(*ctx_, key1, key2, {StringLCSType::LEN}, &rst);
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(4, std::get<uint32_t>(rst));

  status = string_->LCS(*ctx_, key1, key2, {StringLCSType::IDX}, &rst);
  ASSERT_TRUE(status.ok());
  expect_result_eq({{
                        {{5, 5}, {3, 3}, 1},
                        {{2, 3}, {1, 2}, 2},
                        {{0, 0}, {0, 0}, 1},
                    },
                    4},
                   std::get<StringLCSIdxResult>(rst));

  status = string_->LCS(*ctx_, key1, key2, {StringLCSType::IDX, 2}, &rst);
  ASSERT_TRUE(status.ok());
  expect_result_eq({{
                        {{2, 3}, {1, 2}, 2},
                    },
                    4},
                   std::get<StringLCSIdxResult>(rst));
}

TEST_F(RedisStringTest, SetIFDEQ) {
  std::string key = "ifdeq-key";
  std::string value = "hello";
  std::optional<std::string> ret;

  // key not found → condition not met, no write
  auto s = string_->Set(*ctx_, key, "new", {0, StringSetType::IFDEQ, false, false, util::StringDigest(value)}, ret);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(ret.has_value());
  std::string got;
  EXPECT_TRUE(string_->Get(*ctx_, key, &got).IsNotFound());

  // set up the key
  string_->Set(*ctx_, key, value);

  // digest matches → write succeeds
  ret = std::nullopt;
  s = string_->Set(*ctx_, key, "new", {0, StringSetType::IFDEQ, false, false, util::StringDigest(value)}, ret);
  EXPECT_TRUE(s.ok());
  EXPECT_TRUE(ret.has_value());
  string_->Get(*ctx_, key, &got);
  EXPECT_EQ("new", got);

  // digest mismatches → no write
  ret = std::nullopt;
  s = string_->Set(*ctx_, key, "newer", {0, StringSetType::IFDEQ, false, false, "xxxxxxxxxxxxxxxx"}, ret);
  EXPECT_TRUE(s.ok());
  EXPECT_FALSE(ret.has_value());
  string_->Get(*ctx_, key, &got);
  EXPECT_EQ("new", got);

  // empty string edge case: digest of "" is well-defined
  string_->Set(*ctx_, key, "");
  ret = std::nullopt;
  s = string_->Set(*ctx_, key, "nonempty", {0, StringSetType::IFDEQ, false, false, util::StringDigest("")}, ret);
  EXPECT_TRUE(s.ok());
  EXPECT_TRUE(ret.has_value());
  string_->Get(*ctx_, key, &got);
  EXPECT_EQ("nonempty", got);

  EXPECT_TRUE(string_->Del(*ctx_, key).ok());
}
