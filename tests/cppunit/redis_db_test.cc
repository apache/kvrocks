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

#include <algorithm>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "test_base.h"
#include "types/redis_string.h"

namespace {

void RunScanWithDeletedCursorTest(bool slot_id_encoded) {
  std::error_code ec;
  const std::string db_dir = slot_id_encoded ? "test_scan_deleted_cursor_slot" : "test_scan_deleted_cursor_plain";
  std::filesystem::remove_all(db_dir, ec);
  ASSERT_FALSE(ec);

  Config config;
  config.db_dir = db_dir;
  config.slot_id_encoded = slot_id_encoded;

  auto cleanup = MakeDBDirCleanup(db_dir);
  auto storage = std::make_unique<engine::Storage>(&config);
  ASSERT_TRUE(storage->Open().IsOK());

  auto ctx = std::make_unique<engine::Context>(storage.get());
  redis::String string_db(storage.get(), kDefaultNamespace);

  constexpr int kKeyCount = 20;
  std::vector<std::string> expected;
  expected.reserve(kKeyCount);
  for (int i = 0; i < kKeyCount; i++) {
    std::string key = "scan-del:" + std::to_string(100 + i);
    expected.push_back(key);
    ASSERT_TRUE(string_db.Set(*ctx, key, "val").ok());
  }
  ASSERT_TRUE(string_db.Set(*ctx, "z-untouched-key", "keep").ok());

  std::vector<std::string> scanned;
  std::string cursor;
  while (true) {
    std::vector<std::string> keys;
    std::string end_cursor;
    ASSERT_TRUE(string_db.Scan(*ctx, cursor, 3, "scan-del:", "*", &keys, &end_cursor).ok());
    for (const auto &key : keys) {
      scanned.push_back(key);
      ASSERT_TRUE(string_db.Del(*ctx, key).ok());
    }
    if (end_cursor.empty()) {
      break;
    }
    cursor = end_cursor;
  }

  std::sort(expected.begin(), expected.end());
  std::sort(scanned.begin(), scanned.end());
  EXPECT_EQ(scanned, expected);

  std::vector<std::string> remaining;
  std::string verify_cursor;
  while (true) {
    std::string next_cursor;
    ASSERT_TRUE(string_db.Scan(*ctx, verify_cursor, 100, "scan-del:", "*", &remaining, &next_cursor).ok());
    if (next_cursor.empty()) {
      break;
    }
    verify_cursor = next_cursor;
  }
  EXPECT_TRUE(remaining.empty());

  std::string untouched_val;
  ASSERT_TRUE(string_db.Get(*ctx, "z-untouched-key", &untouched_val).ok());
  EXPECT_EQ(untouched_val, "keep");
}

void RunScanDeletingOnlyCursorKeyTest(bool slot_id_encoded) {
  std::error_code ec;
  const std::string db_dir = slot_id_encoded ? "test_scan_only_cursor_slot" : "test_scan_only_cursor_plain";
  std::filesystem::remove_all(db_dir, ec);
  ASSERT_FALSE(ec);

  Config config;
  config.db_dir = db_dir;
  config.slot_id_encoded = slot_id_encoded;

  auto cleanup = MakeDBDirCleanup(db_dir);
  auto storage = std::make_unique<engine::Storage>(&config);
  ASSERT_TRUE(storage->Open().IsOK());

  auto ctx = std::make_unique<engine::Context>(storage.get());
  redis::String string_db(storage.get(), "ns_scan");
  redis::String other_ns_db(storage.get(), "ns_other");

  constexpr int kKeyCount = 15;
  std::vector<std::string> expected;
  expected.reserve(kKeyCount);
  for (int i = 0; i < kKeyCount; i++) {
    std::string key = "k-" + std::to_string(10 + i);
    expected.push_back(key);
    ASSERT_TRUE(string_db.Set(*ctx, key, "v").ok());
  }
  ASSERT_TRUE(other_ns_db.Set(*ctx, "other-key", "v").ok());

  std::vector<std::string> scanned;
  std::string cursor;
  while (true) {
    std::vector<std::string> keys;
    std::string end_cursor;
    ASSERT_TRUE(string_db.Scan(*ctx, cursor, 2, "", "*", &keys, &end_cursor).ok());
    scanned.insert(scanned.end(), keys.begin(), keys.end());
    if (end_cursor.empty()) {
      break;
    }
    ASSERT_TRUE(string_db.Del(*ctx, end_cursor).ok());
    cursor = end_cursor;
  }

  std::sort(expected.begin(), expected.end());
  std::sort(scanned.begin(), scanned.end());
  scanned.erase(std::unique(scanned.begin(), scanned.end()), scanned.end());
  EXPECT_EQ(scanned, expected);
}

}  // namespace

TEST(DatabaseScanTest, ScanAfterDeletingCursorKey) {
  RunScanWithDeletedCursorTest(false);
  RunScanWithDeletedCursorTest(true);
}

TEST(DatabaseScanTest, ScanDeletingOnlyCursorWithoutPrefix) {
  RunScanDeletingOnlyCursorKeyTest(false);
  RunScanDeletingOnlyCursorKeyTest(true);
}
