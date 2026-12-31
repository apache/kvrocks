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

#include <algorithm>
#include <tuple>

#include "kvrocks2redis/parser.h"
#include "server/redis_reply.h"
#include "test_base.h"
#include "types/json.h"
#include "types/redis_json.h"

class RecordingWriter : public Writer {
 public:
  RecordingWriter() : Writer(nullptr) {}
  Status Write(const std::string &ns, const std::vector<std::string> &aofs) override {
    if (fail || writes++ == fail_after) return {Status::NotOK, "test writer failure"};
    auto &output = commands[ns];
    output.insert(output.end(), aofs.begin(), aofs.end());
    return Status::OK();
  }
  std::map<std::string, std::vector<std::string>> commands;
  bool fail = false;
  int fail_after = -1;
  int writes = 0;
};

class TestableParser : public Parser {
 public:
  using Parser::parseJsonKV;
  using Parser::Parser;
};

class Kvrocks2RedisParserTest : public TestFixture, public ::testing::TestWithParam<std::tuple<bool, bool>> {
 protected:
  void SetUp() override { config_.slot_id_encoded = std::get<0>(GetParam()); }

  static std::string jsonStorageValue(JsonStorageFormat format, const std::string &payload, uint64_t expire) {
    JsonMetadata metadata;
    metadata.flags = kRedisJson | (std::get<1>(GetParam()) ? METADATA_64BIT_ENCODING_MASK : 0);
    metadata.format = format;
    metadata.expire = expire;
    std::string bytes;
    metadata.Encode(&bytes);
    bytes += payload;
    return bytes;
  }

  void putJson(const std::string &ns, const std::string &key, JsonStorageFormat format, const std::string &payload,
               uint64_t expire = 0) {
    auto bytes = jsonStorageValue(format, payload, expire);
    auto ns_key = ComposeNamespaceKey(ns, key, storage_->IsSlotIdEncoded());
    ASSERT_TRUE(
        storage_->GetDB()
            ->Put(storage_->DefaultWriteOptions(), storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, bytes)
            .ok());
  }

  using Field = std::tuple<std::string, std::string, uint64_t>;
  void putHash(const std::string &ns, const std::string &key, HashSubkeyEncodingMode mode,
               const std::vector<Field> &fields, uint64_t key_expire = 0) {
    HashMetadata metadata(false, mode);
    metadata.flags = kRedisHash | (std::get<1>(GetParam()) ? METADATA_64BIT_ENCODING_MASK : 0);
    metadata.version = 42;
    metadata.expire = key_expire;
    metadata.size = fields.size();
    auto ns_key = ComposeNamespaceKey(ns, key, storage_->IsSlotIdEncoded());
    rocksdb::WriteBatch batch;
    for (const auto &[field, value, expire] : fields) {
      if (expire == 0) {
        ++metadata.persist;
      } else {
        metadata.lower = metadata.lower == 0 ? expire : std::min(metadata.lower, expire);
        metadata.upper = std::max(metadata.upper, expire);
      }
      auto subkey = InternalKey(ns_key, field, metadata.version, storage_->IsSlotIdEncoded()).Encode();
      ASSERT_TRUE(batch.Put(subkey, metadata.EncodeSubkeyValue(value, expire)).ok());
    }
    std::string bytes;
    metadata.Encode(&bytes);
    ASSERT_TRUE(batch.Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, bytes).ok());
    ASSERT_TRUE(storage_->GetDB()->Write(storage_->DefaultWriteOptions(), &batch).ok());
  }
};

TEST_P(Kvrocks2RedisParserTest, FullExportUsesPerKeyEncodingAndAbsoluteExpiration) {
  const auto hfe = HashSubkeyEncodingMode::kFieldExpiration;
  const auto legacy = HashSubkeyEncodingMode::kLegacy;
  const uint64_t field_expire = 4000000000123ULL;
  const uint64_t key_expire = 4000000060456ULL;
  const std::string binary("value\0\xff", 7);
  auto legacy_value = HashMetadata(false, hfe).EncodeSubkeyValue(binary, field_expire);
  putHash("ns", "a{hash}", legacy, {{"field", legacy_value, 0}});
  putHash("ns", "b{hash}", hfe,
          {{"a-binary", binary, 0}, {"b-empty", "", 0}, {"c-expired", "gone", 1}, {"d-live", "live", field_expire}},
          key_expire);
  putHash("ns", "c{hash}", hfe, {{"field", "expired-key", 0}}, 1);
  putHash("ns", "d{hash}", hfe, {{"field", "expired-field", 1}});
  putHash("other", "b{hash}", legacy, {{"field", legacy_value, 0}});

  // Ignore subkeys from an obsolete version, even when their payload is not valid HFE encoding.
  auto stale = InternalKey(ComposeNamespaceKey("ns", "b{hash}", storage_->IsSlotIdEncoded()), "old", 41,
                           storage_->IsSlotIdEncoded())
                   .Encode();
  ASSERT_TRUE(storage_->GetDB()->Put(storage_->DefaultWriteOptions(), stale, "stale").ok());

  for (auto default_mode : {legacy, hfe}) {
    config_.hash_encoding_mode = default_mode;
    RecordingWriter writer;
    Parser parser(storage_.get(), &writer);
    ASSERT_TRUE(parser.ParseFullDB().IsOK());
    auto stored_key_expire = std::get<1>(GetParam()) ? key_expire : Metadata::ExpireMsToS(key_expire) * 1000;
    std::vector<std::string> expected = {
        redis::ArrayOfBulkStrings({"HSET", "a{hash}", "field", legacy_value}),
        redis::ArrayOfBulkStrings({"HSET", "b{hash}", "a-binary", binary}),
        redis::ArrayOfBulkStrings({"HSET", "b{hash}", "b-empty", ""}),
        redis::ArrayOfBulkStrings({"HSET", "b{hash}", "d-live", "live"}),
        redis::ArrayOfBulkStrings({"HPEXPIREAT", "b{hash}", std::to_string(field_expire), "FIELDS", "1", "d-live"}),
        redis::ArrayOfBulkStrings({"PEXPIREAT", "b{hash}", std::to_string(stored_key_expire)})};
    ASSERT_EQ(writer.commands.size(), 2);
    EXPECT_EQ(writer.commands.at("ns"), expected);
    EXPECT_EQ(writer.commands.at("other"),
              std::vector<std::string>{redis::ArrayOfBulkStrings({"HSET", "b{hash}", "field", legacy_value})});
  }
}

TEST_P(Kvrocks2RedisParserTest, FullExportPreservesStringExpiration) {
  const bool use_64bit_encoding = std::get<1>(GetParam());
  const uint64_t key_expire = 4000000060456ULL;
  Metadata metadata(kRedisString, false, use_64bit_encoding);
  metadata.expire = key_expire;
  std::string bytes;
  metadata.Encode(&bytes);
  bytes.append("value");
  auto ns_key = ComposeNamespaceKey("ns", "key", storage_->IsSlotIdEncoded());
  auto *cf = storage_->GetCFHandle(ColumnFamilyID::Metadata);
  ASSERT_TRUE(storage_->GetDB()->Put(storage_->DefaultWriteOptions(), cf, ns_key, bytes).ok());

  RecordingWriter writer;
  Parser parser(storage_.get(), &writer);
  ASSERT_TRUE(parser.ParseFullDB().IsOK());
  auto stored_key_expire = use_64bit_encoding ? key_expire : Metadata::ExpireMsToS(key_expire) * 1000;
  std::vector<std::string> expected = {
      redis::ArrayOfBulkStrings({"SET", "key", "value"}),
      redis::ArrayOfBulkStrings({"PEXPIREAT", "key", std::to_string(stored_key_expire)})};
  ASSERT_EQ(writer.commands.size(), 1);
  EXPECT_EQ(writer.commands.at("ns"), expected);
}

TEST_P(Kvrocks2RedisParserTest, InvalidHashDataAndWriterErrorsAreNotIgnored) {
  putHash("ns", "hash", HashSubkeyEncodingMode::kFieldExpiration, {{"field", "value", 0}});
  RecordingWriter writer;
  Parser parser(storage_.get(), &writer);
  writer.fail = true;
  EXPECT_FALSE(parser.ParseFullDB().IsOK());
  writer.fail = false;

  auto ns_key = ComposeNamespaceKey("ns", "hash", storage_->IsSlotIdEncoded());
  auto key = InternalKey(ns_key, "field", 42, storage_->IsSlotIdEncoded()).Encode();
  ASSERT_TRUE(storage_->GetDB()->Put(storage_->DefaultWriteOptions(), key, std::string(7, '\0')).ok());
  EXPECT_FALSE(parser.ParseFullDB().IsOK());
  EXPECT_TRUE(writer.commands.empty());

  std::string metadata;
  auto *cf = storage_->GetCFHandle(ColumnFamilyID::Metadata);
  ASSERT_TRUE(storage_->GetDB()->Get(storage_->DefaultScanOptions(), cf, ns_key, &metadata).ok());
  metadata.resize(metadata.size() - 1);
  ASSERT_TRUE(storage_->GetDB()->Put(storage_->DefaultWriteOptions(), cf, ns_key, metadata).ok());
  EXPECT_FALSE(parser.ParseFullDB().IsOK());
  EXPECT_TRUE(writer.commands.empty());
}

TEST_P(Kvrocks2RedisParserTest, FullJsonExportPreservesValuesAndAbsoluteExpiration) {
  const uint64_t expire = 4000000000123ULL;
  const std::vector<std::string> values = {R"({"array":[1,true,null,{"text":"hello\u0000世界"}],"number":-1.25})",
                                           R"(["a",{},[]])",
                                           R"("text\u0000value")",
                                           "42",
                                           "-1.25",
                                           "true",
                                           "false",
                                           "null",
                                           "{}",
                                           "[]"};
  std::map<std::string, std::vector<std::string>> expected;
  for (auto format : {JsonStorageFormat::JSON, JsonStorageFormat::CBOR}) {
    auto ns = format == JsonStorageFormat::JSON ? "json" : "cbor";
    for (size_t i = 0; i < values.size(); ++i) {
      auto value = JsonValue::FromString(values[i]);
      ASSERT_TRUE(value.IsOK());
      auto payload = format == JsonStorageFormat::JSON ? value->Dump() : value->DumpCBOR();
      ASSERT_TRUE(payload.IsOK());
      auto key = "key{json}:" + std::to_string(i);
      putJson(ns, key, format, *payload, i == 0 ? expire : 0);
      expected[ns].emplace_back(redis::ArrayOfBulkStrings({"JSON.SET", key, "$", *value->Dump()}));
      if (i == 0) {
        auto stored_expire = std::get<1>(GetParam()) ? expire : Metadata::ExpireMsToS(expire) * 1000;
        expected[ns].emplace_back(redis::ArrayOfBulkStrings({"PEXPIREAT", key, std::to_string(stored_expire)}));
      }
    }
    putJson(ns, "expired", format, "invalid expired payload", 1);
  }

  for (auto format : {JsonStorageFormat::JSON, JsonStorageFormat::CBOR}) {
    config_.json_storage_format = format;
    RecordingWriter writer;
    Parser parser(storage_.get(), &writer);
    ASSERT_TRUE(parser.ParseFullDB().IsOK());
    EXPECT_EQ(writer.commands, expected);
  }
}

TEST_P(Kvrocks2RedisParserTest, FullJsonExportPropagatesWriterErrors) {
  putJson("ns", "json", JsonStorageFormat::JSON, R"({"a":1})", 4000000000123ULL);
  for (int fail_after : {0, 1}) {
    RecordingWriter writer;
    writer.fail_after = fail_after;
    Parser parser(storage_.get(), &writer);
    auto status = parser.ParseFullDB();
    EXPECT_FALSE(status.IsOK());
    EXPECT_NE(status.Msg().find("test writer failure"), std::string::npos);
  }
}

TEST_P(Kvrocks2RedisParserTest, FullJsonExportRejectsInvalidPayloads) {
  for (const auto &[format, payload] :
       std::vector<std::pair<JsonStorageFormat, std::string>>{{JsonStorageFormat::JSON, "{"},
                                                              {JsonStorageFormat::CBOR, std::string(1, '\x9f')},
                                                              {static_cast<JsonStorageFormat>(255), "{}"}}) {
    putJson("ns", "json", format, payload);
    RecordingWriter writer;
    Parser parser(storage_.get(), &writer);
    EXPECT_FALSE(parser.ParseFullDB().IsOK());
    EXPECT_TRUE(writer.commands.empty());
  }
}

TEST_P(Kvrocks2RedisParserTest, JsonDecodingAfterExpirationDoesNotAbortExport) {
  // The scan accepts a JSON key while it is still alive, but its TTL can elapse
  // before the payload is decoded. Decoding must not re-check the wall clock
  // and abort the export with NotFound: emitting JSON.SET + PEXPIREAT lets the
  // destination expire the key, exactly like parseSimpleKV. Calling the decode
  // stage directly makes that window deterministic.
  const uint64_t expire = 1000;  // Long past by the time decoding runs.
  const std::string payload = R"({"key":"value"})";
  const std::string key = "key{json}";
  auto ns_key = ComposeNamespaceKey("ns", key, storage_->IsSlotIdEncoded());
  auto value = jsonStorageValue(JsonStorageFormat::JSON, payload, expire);

  RecordingWriter writer;
  TestableParser parser(storage_.get(), &writer);
  auto status = parser.parseJsonKV(ns_key, value, expire);
  ASSERT_TRUE(status.IsOK()) << status.Msg();
  auto stored_expire = std::get<1>(GetParam()) ? expire : Metadata::ExpireMsToS(expire) * 1000;
  const std::vector<std::string> expected = {
      redis::ArrayOfBulkStrings({"JSON.SET", key, "$", payload}),
      redis::ArrayOfBulkStrings({"PEXPIREAT", key, std::to_string(stored_expire)})};
  EXPECT_EQ(writer.commands.at("ns"), expected);

  // The same expired key is skipped by the scan itself without aborting it, and
  // keys after it are still exported.
  putJson("ns", key, JsonStorageFormat::JSON, payload, expire);
  putJson("ns", "later{json}", JsonStorageFormat::JSON, payload);
  RecordingWriter scan_writer;
  Parser scan_parser(storage_.get(), &scan_writer);
  ASSERT_TRUE(scan_parser.ParseFullDB().IsOK());
  EXPECT_EQ(scan_writer.commands.at("ns"),
            (std::vector<std::string>{redis::ArrayOfBulkStrings({"JSON.SET", "later{json}", "$", payload})}));
}

TEST_P(Kvrocks2RedisParserTest, JsonSetWritesAreExportedForBothStorageFormats) {
  const std::vector<std::string> values = {R"({"a":[1,true,null],"b":"text"})", R"([1,{"nested":{}}])", "42"};
  for (auto format : {JsonStorageFormat::JSON, JsonStorageFormat::CBOR}) {
    config_.json_storage_format = format;
    auto ns = format == JsonStorageFormat::JSON ? "json" : "cbor";
    redis::Json json(storage_.get(), ns);
    std::vector<std::string> expected;
    for (size_t i = 0; i < values.size(); ++i) {
      auto key = "key{json}:" + std::to_string(i);
      ASSERT_TRUE(json.Set(*ctx_, key, "$", values[i]).ok());
      auto value = JsonValue::FromString(values[i]);
      ASSERT_TRUE(value.IsOK());
      auto dumped = value->Dump();
      ASSERT_TRUE(dumped.IsOK());
      expected.emplace_back(redis::ArrayOfBulkStrings({"JSON.SET", key, "$", *dumped}));
    }

    RecordingWriter writer;
    Parser parser(storage_.get(), &writer);
    ASSERT_TRUE(parser.ParseFullDB().IsOK());
    EXPECT_EQ(writer.commands.at(ns), expected);
  }
}

TEST_P(Kvrocks2RedisParserTest, FullJsonExportAllowsNestingBeyondReaderDefault) {
  const size_t depth = JsonValue::default_max_nesting_depth + 64;
  std::string document(depth, '[');
  document += "1";
  document.append(depth, ']');

  for (auto format : {JsonStorageFormat::JSON, JsonStorageFormat::CBOR}) {
    config_.json_storage_format = format;
    // The source instance persists the document under its own configured limit.
    config_.json_max_nesting_depth = static_cast<int>(depth) * 2;
    auto ns = format == JsonStorageFormat::JSON ? "json" : "cbor";
    redis::Json json(storage_.get(), ns);
    const std::string key = "deep{json}";
    ASSERT_TRUE(json.Set(*ctx_, key, "$", document).ok());

    // kvrocks2redis exports with a default Config, not the source settings.
    config_.json_max_nesting_depth = static_cast<int>(JsonValue::default_max_nesting_depth);
    RecordingWriter writer;
    Parser parser(storage_.get(), &writer);
    ASSERT_TRUE(parser.ParseFullDB().IsOK()) << static_cast<int>(format);
    EXPECT_EQ(writer.commands.at(ns),
              std::vector<std::string>{redis::ArrayOfBulkStrings({"JSON.SET", key, "$", document})});
  }
}

INSTANTIATE_TEST_SUITE_P(Encodings, Kvrocks2RedisParserTest, ::testing::Combine(::testing::Bool(), ::testing::Bool()));
