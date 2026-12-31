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

#include "storage/batch_extractor.h"

#include <gtest/gtest.h>

#include <tuple>

#include "config/config.h"
#include "server/redis_reply.h"
#include "test_base.h"
#include "types/json.h"
#include "types/redis_string.h"

TEST(WriteBatchExtractorTest, IgnoreNonFlushOperations) {
  const std::vector<std::string> targets{kDefaultNamespace};
  WriteBatchExtractor extractor(false, -1, true, &targets);
  extractor.LogData(redis::WriteBatchLogData(kRedisNone, {std::to_string(kRedisCmdFlushDB)}).Encode());
  extractor.LogData(redis::WriteBatchLogData(kRedisNone, {std::to_string(kRedisCmdFlushAll), "extra"}).Encode());
  extractor.LogData(redis::WriteBatchLogData(kRedisList, {std::to_string(kRedisCmdFlushAll)}).Encode());
  EXPECT_TRUE(extractor.GetRESPCommands()->empty());

  WriteBatchExtractor without_targets(false, -1, true);
  without_targets.LogData(redis::WriteBatchLogData(kRedisNone, {std::to_string(kRedisCmdFlushAll)}).Encode());
  EXPECT_TRUE(without_targets.GetRESPCommands()->empty());
}

class WriteBatchExtractorFlushTest : public TestBase {
 protected:
  void extractUpdatesSince(uint64_t sequence) {
    std::unique_ptr<rocksdb::TransactionLogIterator> iter;
    auto status = storage_->GetWALIter(sequence, &iter);
    ASSERT_TRUE(status.IsOK()) << status.Msg();
    ASSERT_TRUE(iter->Valid());
    for (; iter->Valid(); iter->Next()) {
      auto s = iter->GetBatch().writeBatchPtr->Iterate(&extractor_);
      ASSERT_TRUE(s.ok()) << s.ToString();
    }
    ASSERT_TRUE(iter->status().ok());
  }

  const std::vector<std::string> targets_{kDefaultNamespace, "test-ns"};
  WriteBatchExtractor extractor_{storage_->IsSlotIdEncoded(), -1, true, &targets_};
};

TEST_F(WriteBatchExtractorFlushTest, ExtractFlushDB) {
  const std::string ns = "test-ns";
  redis::String db(storage_.get(), ns);
  auto sequence = storage_->LatestSeqNumber() + 1;
  ASSERT_TRUE(db.Set(*ctx_, "before", "1").ok());
  ASSERT_TRUE(db.FlushDB(*ctx_).ok());
  ASSERT_TRUE(db.Set(*ctx_, "after", "2").ok());

  extractUpdatesSince(sequence);
  const auto &commands = *extractor_.GetRESPCommands();
  ASSERT_EQ(commands.size(), 1);
  const std::vector<std::string> expected = {redis::ArrayOfBulkStrings({"SET", "before", "1"}),
                                             redis::ArrayOfBulkStrings({"FLUSHDB"}),
                                             redis::ArrayOfBulkStrings({"SET", "after", "2"})};
  EXPECT_EQ(commands.at(ns), expected);
}

TEST_F(WriteBatchExtractorFlushTest, ExtractFlushAll) {
  redis::String db(storage_.get(), kDefaultNamespace);
  redis::String unmapped(storage_.get(), "unmapped");
  ASSERT_TRUE(db.Set(*ctx_, "key", "1").ok());
  ASSERT_TRUE(unmapped.Set(*ctx_, "key", "2").ok());

  auto sequence = storage_->LatestSeqNumber() + 1;
  ASSERT_TRUE(db.FlushAll(*ctx_).ok());
  std::string value;
  EXPECT_TRUE(db.Get(*ctx_, "key", &value).IsNotFound());
  EXPECT_TRUE(unmapped.Get(*ctx_, "key", &value).IsNotFound());

  ASSERT_TRUE(db.FlushAll(*ctx_).ok());
  ASSERT_TRUE(db.Set(*ctx_, "after", "value").ok());
  extractUpdatesSince(sequence);

  const auto &commands = *extractor_.GetRESPCommands();
  const auto flush = redis::ArrayOfBulkStrings({"FLUSHDB"});
  ASSERT_EQ(commands.size(), 2);
  EXPECT_EQ(commands.at(kDefaultNamespace),
            (std::vector<std::string>{flush, flush, redis::ArrayOfBulkStrings({"SET", "after", "value"})}));
  EXPECT_EQ(commands.at("test-ns"), (std::vector<std::string>{flush, flush}));
}

TEST_F(WriteBatchExtractorFlushTest, FlushDBWithMaximalNamespace) {
  const std::string ns(255, '\xff');
  redis::String db(storage_.get(), ns);
  redis::String other(storage_.get(), kDefaultNamespace);
  ASSERT_TRUE(other.Set(*ctx_, "keep", "value").ok());
  ASSERT_TRUE(db.FlushDB(*ctx_).ok());
  ASSERT_TRUE(db.Set(*ctx_, "a", "1").ok());
  ASSERT_TRUE(db.Set(*ctx_, "\xff", "2").ok());

  auto sequence = storage_->LatestSeqNumber() + 1;
  ASSERT_TRUE(db.FlushDB(*ctx_).ok());
  std::string value;
  EXPECT_TRUE(db.Get(*ctx_, "a", &value).IsNotFound());
  EXPECT_TRUE(db.Get(*ctx_, "\xff", &value).IsNotFound());
  EXPECT_TRUE(other.Get(*ctx_, "keep", &value).ok());
  extractUpdatesSince(sequence);
  const auto &commands = *extractor_.GetRESPCommands();
  ASSERT_EQ(commands.size(), 1);
  EXPECT_EQ(commands.at(ns), std::vector<std::string>{redis::ArrayOfBulkStrings({"FLUSHDB"})});
}

TEST(WriteBatchLogData, HashEncoding) {
  redis::WriteBatchLogData legacy(HashSubkeyEncodingMode::kLegacy);
  redis::WriteBatchLogData hfe(HashSubkeyEncodingMode::kFieldExpiration);
  EXPECT_EQ(legacy.Encode(), "2");
  EXPECT_EQ(hfe.Encode(), "2 13 1");

  redis::WriteBatchLogData decoded;
  for (const auto &log : {hfe, legacy}) {
    ASSERT_TRUE(decoded.Decode(log.Encode()).IsOK());
    auto mode = decoded.GetHashSubkeyEncodingMode();
    ASSERT_TRUE(mode.IsOK());
    EXPECT_EQ(*mode, *log.GetHashSubkeyEncodingMode());
  }
}

class HashBatchExtractorTest : public ::testing::TestWithParam<bool> {};

TEST_P(HashBatchExtractorTest, MixedEncodingsWithoutMetadata) {
  bool slot_encoded = GetParam();
  HashMetadata hfe(false, HashSubkeyEncodingMode::kFieldExpiration);
  auto ns_key = ComposeNamespaceKey("ns", "hash", slot_encoded);
  auto key = InternalKey(ns_key, "field", 1, slot_encoded).Encode();
  const std::string binary_value("\0value\xff", 7);
  const auto legacy_value = hfe.EncodeSubkeyValue(binary_value, 123);
  rocksdb::WriteBatch batch;
  std::vector<std::string> expected;

  // Include an already-expired timestamp: replay must remove any older destination value.
  for (uint64_t expire : {0ULL, 1ULL, 4000000000000ULL}) {
    ASSERT_TRUE(batch.PutLogData(redis::WriteBatchLogData(hfe.mode).Encode()).ok());
    ASSERT_TRUE(batch.Put(key, hfe.EncodeSubkeyValue(binary_value, expire)).ok());
    expected.emplace_back(redis::ArrayOfBulkStrings({"HSET", "hash", "field", binary_value}));
    if (expire != 0) {
      expected.emplace_back(
          redis::ArrayOfBulkStrings({"HPEXPIREAT", "hash", std::to_string(expire), "FIELDS", "1", "field"}));
    }

    // An old-format log must reset the mode, even if its value looks like HFE data.
    ASSERT_TRUE(batch.PutLogData(redis::WriteBatchLogData(kRedisHash).Encode()).ok());
    ASSERT_TRUE(batch.Put(key, legacy_value).ok());
    expected.emplace_back(redis::ArrayOfBulkStrings({"HSET", "hash", "field", legacy_value}));
  }
  ASSERT_TRUE(batch.PutLogData(redis::WriteBatchLogData(hfe.mode).Encode()).ok());
  ASSERT_TRUE(batch.Put(key, hfe.EncodeSubkeyValue("")).ok());
  expected.emplace_back(redis::ArrayOfBulkStrings({"HSET", "hash", "field", ""}));
  ASSERT_TRUE(batch.Delete(key).ok());
  expected.emplace_back(redis::ArrayOfBulkStrings({"HDEL", "hash", "field"}));

  WriteBatchExtractor extractor(slot_encoded, -1, true);
  ASSERT_TRUE(batch.Iterate(&extractor).ok());
  ASSERT_EQ(extractor.GetRESPCommands()->size(), 1);
  EXPECT_EQ(extractor.GetRESPCommands()->at("ns"), expected);
}

TEST_P(HashBatchExtractorTest, InvalidHashEncoding) {
  auto ns_key = ComposeNamespaceKey("ns", "hash", GetParam());
  auto key = InternalKey(ns_key, "field", 1, GetParam()).Encode();
  for (const auto &log : {"2 13", "2 13 2", "2 13 -1", "2 13 invalid", "2 13 1 extra"}) {
    SCOPED_TRACE(log);
    rocksdb::WriteBatch batch;
    ASSERT_TRUE(batch.PutLogData(log).ok());
    ASSERT_TRUE(batch.Put(key, std::string(8, '\0')).ok());
    WriteBatchExtractor extractor(GetParam(), -1, true);
    EXPECT_TRUE(batch.Iterate(&extractor).IsInvalidArgument());
    EXPECT_TRUE(extractor.GetRESPCommands()->empty());
  }

  rocksdb::WriteBatch batch;
  ASSERT_TRUE(batch.PutLogData(redis::WriteBatchLogData(HashSubkeyEncodingMode::kFieldExpiration).Encode()).ok());
  ASSERT_TRUE(batch.Put(key, std::string(7, '\0')).ok());
  WriteBatchExtractor extractor(GetParam(), -1, true);
  EXPECT_TRUE(batch.Iterate(&extractor).IsInvalidArgument());
  EXPECT_TRUE(extractor.GetRESPCommands()->empty());
}

INSTANTIATE_TEST_SUITE_P(SlotEncoding, HashBatchExtractorTest, ::testing::Bool());

class JsonBatchExtractorTest : public TestFixture, public ::testing::TestWithParam<std::tuple<bool, bool>> {};

TEST_P(JsonBatchExtractorTest, ReplaysExpirationAndPersistence) {
  const auto [slot_encoded, wide_metadata] = GetParam();
  const auto ns_key = ComposeNamespaceKey("ns", "key{json}", slot_encoded);
  const uint64_t expire = 4000000000123ULL;
  auto value = JsonValue::FromString(R"({"nested":[1,true,null,"hello\u0000世界"]})");
  ASSERT_TRUE(value.IsOK());
  auto json = value->Dump();
  ASSERT_TRUE(json.IsOK());
  for (auto format : {JsonStorageFormat::JSON, JsonStorageFormat::CBOR}) {
    SCOPED_TRACE(static_cast<int>(format));
    auto payload = format == JsonStorageFormat::JSON ? value->Dump() : value->DumpCBOR();
    ASSERT_TRUE(payload.IsOK());
    JsonMetadata metadata;
    metadata.flags = kRedisJson | (wide_metadata ? METADATA_64BIT_ENCODING_MASK : 0);
    metadata.format = format;
    rocksdb::WriteBatch batch;
    std::vector<std::string> expected;
    bool regular_write = true;
    for (uint64_t timestamp : {uint64_t{0}, expire, uint64_t{0}}) {
      metadata.expire = timestamp;
      std::string bytes;
      metadata.Encode(&bytes);
      bytes += *payload;
      // A regular JSON write replays as a single JSON.SET; expiration changes,
      // including PERSIST, use the generic expiration log type.
      auto log = regular_write ? redis::WriteBatchLogData(kRedisJson)
                               : redis::WriteBatchLogData(kRedisNone, {std::to_string(kRedisCmdExpire)});
      ASSERT_TRUE(batch.PutLogData(log.Encode()).ok());
      ASSERT_TRUE(batch.Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, bytes).ok());
      expected.emplace_back(redis::ArrayOfBulkStrings({"JSON.SET", "key{json}", "$", *json}));
      if (!regular_write) {
        auto stored_expire = wide_metadata ? timestamp : Metadata::ExpireMsToS(timestamp) * 1000;
        if (timestamp > 0) {
          expected.emplace_back(redis::ArrayOfBulkStrings({"PEXPIREAT", "key{json}", std::to_string(stored_expire)}));
        } else {
          expected.emplace_back(redis::ArrayOfBulkStrings({"PERSIST", "key{json}"}));
        }
      }
      regular_write = false;
    }
    for (bool to_redis : {false, true}) {
      SCOPED_TRACE(to_redis);
      WriteBatchExtractor extractor(slot_encoded, -1, to_redis);
      ASSERT_TRUE(batch.Iterate(&extractor).ok());
      ASSERT_EQ(extractor.GetRESPCommands()->size(), 1);
      EXPECT_EQ(extractor.GetRESPCommands()->at("ns"), expected);
    }
  }
}

INSTANTIATE_TEST_SUITE_P(Encodings, JsonBatchExtractorTest, ::testing::Combine(::testing::Bool(), ::testing::Bool()));

class ExpirationLogBatchExtractorTest : public TestFixture, public ::testing::TestWithParam<bool> {};

TEST_P(ExpirationLogBatchExtractorTest, IgnoresLogArgumentsWithoutAnExpireCommand) {
  const bool slot_encoded = GetParam();
  const auto ns_key = ComposeNamespaceKey("ns", "cf", slot_encoded);
  const uint64_t expire = 4000000000000ULL;

  Metadata metadata(kRedisCuckooFilter, true, true);
  metadata.expire = expire;
  std::string bytes;
  metadata.Encode(&bytes);

  // Cuckoo and bloom filter writes record string tags, and older WAL entries also carried a raw
  // user key, so the extractor must not read those arguments as a command id.
  for (const auto &log :
       {redis::WriteBatchLogData(kRedisCuckooFilter), redis::WriteBatchLogData(kRedisCuckooFilter, {"add", "cf"}),
        redis::WriteBatchLogData(kRedisBloomFilter, {"insert"})}) {
    SCOPED_TRACE(log.Encode());
    rocksdb::WriteBatch batch;
    ASSERT_TRUE(batch.PutLogData(log.Encode()).ok());
    ASSERT_TRUE(batch.Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, bytes).ok());

    WriteBatchExtractor extractor(slot_encoded, -1, true);
    ASSERT_TRUE(batch.Iterate(&extractor).ok());
    EXPECT_TRUE(extractor.GetRESPCommands()->empty());
  }
}

TEST_P(ExpirationLogBatchExtractorTest, ReplaysAnExpireLog) {
  const bool slot_encoded = GetParam();
  const auto ns_key = ComposeNamespaceKey("ns", "cf", slot_encoded);
  const uint64_t expire = 4000000000000ULL;

  Metadata metadata(kRedisCuckooFilter, true, true);
  metadata.expire = expire;
  std::string bytes;
  metadata.Encode(&bytes);

  rocksdb::WriteBatch batch;
  ASSERT_TRUE(batch.PutLogData(redis::WriteBatchLogData(kRedisNone, {std::to_string(kRedisCmdExpire)}).Encode()).ok());
  ASSERT_TRUE(batch.Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, bytes).ok());

  WriteBatchExtractor extractor(slot_encoded, -1, true);
  ASSERT_TRUE(batch.Iterate(&extractor).ok());
  ASSERT_EQ(extractor.GetRESPCommands()->size(), 1);
  EXPECT_EQ(extractor.GetRESPCommands()->at("ns"),
            std::vector<std::string>{redis::ArrayOfBulkStrings({"PEXPIREAT", "cf", std::to_string(expire)})});
}

INSTANTIATE_TEST_SUITE_P(SlotEncoding, ExpirationLogBatchExtractorTest, ::testing::Bool());
