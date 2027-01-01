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

#include "cluster/redis_slot.h"
#include "storage/redis_metadata.h"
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

namespace {

std::string MakeKeyForSlot(int target_slot) {
  for (int i = 0;; i++) {
    std::string tag = "s" + std::to_string(i);
    if (GetSlotIdFromKey(tag) == target_slot) {
      return "{" + tag + "}key";
    }
  }
}

struct DeleteRangeOp {
  uint32_t cf_id;
  std::string begin;
  std::string end;
};

class DeleteRangeCollector : public rocksdb::WriteBatch::Handler {
 public:
  rocksdb::Status DeleteRangeCF(uint32_t column_family_id, const rocksdb::Slice &begin_key,
                                const rocksdb::Slice &end_key) override {
    ops_.push_back({column_family_id, begin_key.ToString(), end_key.ToString()});
    return rocksdb::Status::OK();
  }

  const std::vector<DeleteRangeOp> &Ops() const { return ops_; }

 private:
  std::vector<DeleteRangeOp> ops_;
};

}  // namespace

TEST(DatabaseSlotClearTest, ClearKeysOfSlotRanges) {
  const std::string db_dir = "test_clear_keys_of_slot_ranges";
  std::error_code ec;
  std::filesystem::remove_all(db_dir, ec);
  ASSERT_FALSE(ec);

  Config config;
  config.db_dir = db_dir;
  config.slot_id_encoded = false;

  auto cleanup = MakeDBDirCleanup(db_dir);
  auto storage = std::make_unique<engine::Storage>(&config);
  ASSERT_TRUE(storage->Open().IsOK());

  engine::Context ctx(storage.get());
  redis::String string_db(storage.get(), kDefaultNamespace);
  redis::String other_ns_db(storage.get(), "other_ns");

  // Fails when slot_id_encoded is disabled.
  EXPECT_TRUE(string_db.ClearKeysOfSlotRanges(ctx, kDefaultNamespace, {{0, 1}}).IsAborted());

  config.slot_id_encoded = true;

  // Empty input is a no-op with no WAL write.
  auto seq_before = storage->LatestSeqNumber();
  EXPECT_TRUE(string_db.ClearKeysOfSlotRanges(ctx, kDefaultNamespace, {}).ok());
  EXPECT_EQ(storage->LatestSeqNumber(), seq_before);

  const std::vector<int> slots_to_clear = {5, 7, 10, 11, 12, 19, 20, 21, kClusterSlots - 1};
  const std::vector<int> slots_to_keep = {4, 13, 18, 22, kClusterSlots - 2};
  for (int slot : slots_to_clear) {
    ASSERT_TRUE(string_db.Set(ctx, MakeKeyForSlot(slot), "v").ok());
  }
  for (int slot : slots_to_keep) {
    ASSERT_TRUE(string_db.Set(ctx, MakeKeyForSlot(slot), "v").ok());
  }
  ASSERT_TRUE(other_ns_db.Set(ctx, MakeKeyForSlot(5), "v").ok());

  // Invalid slot range is rejected without modifying storage.
  EXPECT_TRUE(string_db.ClearKeysOfSlotRanges(ctx, kDefaultNamespace, {{5, 7}, {10, 8}}).IsInvalidArgument());
  EXPECT_TRUE(string_db.ClearKeysOfSlotRanges(ctx, kDefaultNamespace, {{0, kClusterSlots}}).IsInvalidArgument());
  EXPECT_TRUE(string_db.ClearKeysOfSlotRanges(ctx, kDefaultNamespace, {{-1, 0}}).IsInvalidArgument());
  std::string val;
  EXPECT_TRUE(string_db.Get(ctx, MakeKeyForSlot(5), &val).ok());

  // Unsorted, overlapping, contained, adjacent, and disjoint ranges are merged and written in one WriteBatch.
  seq_before = storage->LatestSeqNumber();
  auto s = string_db.ClearKeysOfSlotRanges(
      ctx, kDefaultNamespace, {{8, 12}, {5, 7}, {9, 10}, {20, 21}, {19, 20}, {kClusterSlots - 1, kClusterSlots - 1}});
  ASSERT_TRUE(s.ok()) << s.ToString();

  ASSERT_TRUE(storage->WALHasNewData(seq_before + 1));
  std::unique_ptr<rocksdb::TransactionLogIterator> iter;
  ASSERT_TRUE(storage->GetWALIter(seq_before + 1, &iter).IsOK());

  int batch_count = 0;
  DeleteRangeCollector collector;
  while (iter->Valid()) {
    auto batch = iter->GetBatch();
    ASSERT_TRUE(batch.writeBatchPtr->Iterate(&collector).ok());
    batch_count++;
    iter->Next();
  }
  ASSERT_EQ(batch_count, 1);

  const std::vector<SlotRange> expected_merged = {{5, 12}, {19, 21}, {kClusterSlots - 1, kClusterSlots - 1}};
  ASSERT_EQ(collector.Ops().size(), expected_merged.size());
  for (size_t i = 0; i < expected_merged.size(); i++) {
    EXPECT_EQ(collector.Ops()[i].cf_id, static_cast<uint32_t>(ColumnFamilyID::Metadata));
    EXPECT_EQ(collector.Ops()[i].begin, ComposeSlotKeyPrefix(kDefaultNamespace, expected_merged[i].start));
    EXPECT_EQ(collector.Ops()[i].end, ComposeSlotKeyPrefix(kDefaultNamespace, expected_merged[i].end + 1));
  }

  for (int slot : slots_to_clear) {
    EXPECT_TRUE(string_db.Get(ctx, MakeKeyForSlot(slot), &val).IsNotFound()) << "slot " << slot;
  }
  for (int slot : slots_to_keep) {
    EXPECT_TRUE(string_db.Get(ctx, MakeKeyForSlot(slot), &val).ok()) << "slot " << slot;
  }
  EXPECT_TRUE(other_ns_db.Get(ctx, MakeKeyForSlot(5), &val).ok());
}
