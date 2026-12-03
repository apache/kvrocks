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

#include <common/rocksdb_crc32c.h>
#include <config/config.h>
#include <gtest/gtest.h>
#include <status.h>
#include <storage/storage.h>
#include <unistd.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "test_base.h"
#include "time_util.h"

namespace {

class TrackingEnv;

class TrackingDirectory : public rocksdb::Directory {
 public:
  TrackingDirectory(std::unique_ptr<rocksdb::Directory> target, TrackingEnv *env, std::string path)
      : target_(std::move(target)), env_(env), path_(std::move(path)) {}

  rocksdb::Status Fsync() override;
  rocksdb::Status Close() override { return target_->Close(); }
  size_t GetUniqueId(char *id, size_t max_size) const override { return target_->GetUniqueId(id, max_size); }

 private:
  std::unique_ptr<rocksdb::Directory> target_;
  TrackingEnv *env_;
  std::string path_;
};

class TrackingEnv : public rocksdb::EnvWrapper {
 public:
  TrackingEnv() : EnvWrapper(rocksdb::Env::Default()) {}

  rocksdb::Status SyncFile(const std::string &fname, const rocksdb::EnvOptions &options, bool use_fsync) override {
    Record("sync_file:" + fname);
    return target()->SyncFile(fname, options, use_fsync);
  }

  rocksdb::Status FileExists(const std::string &fname) override {
    bool fail = false;
    {
      std::lock_guard<std::mutex> lock(mu_);
      auto it = std::find(file_exists_to_fail_.begin(), file_exists_to_fail_.end(), fname);
      if (it != file_exists_to_fail_.end()) {
        file_exists_to_fail_.erase(it);
        fail = true;
      }
    }
    if (fail) return rocksdb::Status::IOError("injected FileExists failure");
    return target()->FileExists(fname);
  }

  rocksdb::Status RenameFile(const std::string &src, const std::string &dst) override {
    bool fail = false;
    {
      std::lock_guard<std::mutex> lock(mu_);
      auto it = std::find(renames_to_fail_.begin(), renames_to_fail_.end(), std::make_pair(src, dst));
      if (it != renames_to_fail_.end()) {
        renames_to_fail_.erase(it);
        fail = true;
      }
    }
    Record("rename:" + src + "->" + dst);
    if (fail) return rocksdb::Status::IOError("injected RenameFile failure");
    return target()->RenameFile(src, dst);
  }

  rocksdb::Status NewDirectory(const std::string &name, std::unique_ptr<rocksdb::Directory> *result) override {
    auto s = target()->NewDirectory(name, result);
    if (s.ok()) {
      *result = std::make_unique<TrackingDirectory>(std::move(*result), this, name);
    }
    return s;
  }

  void Record(const std::string &event) {
    std::lock_guard<std::mutex> lock(mu_);
    events_.push_back(event);
  }

  std::vector<std::string> Events() {
    std::lock_guard<std::mutex> lock(mu_);
    return events_;
  }

  void ClearEvents() {
    std::lock_guard<std::mutex> lock(mu_);
    events_.clear();
  }

  void FailFileExists(const std::string &path) {
    std::lock_guard<std::mutex> lock(mu_);
    file_exists_to_fail_.push_back(path);
  }

  void FailRename(const std::string &src, const std::string &target) {
    std::lock_guard<std::mutex> lock(mu_);
    renames_to_fail_.emplace_back(src, target);
  }

 private:
  std::mutex mu_;
  std::vector<std::string> events_;
  std::vector<std::string> file_exists_to_fail_;
  std::vector<std::pair<std::string, std::string>> renames_to_fail_;
};

rocksdb::Status TrackingDirectory::Fsync() {
  env_->Record("fsync_dir:" + path_);
  return target_->Fsync();
}

}  // namespace

TEST(Storage, CreateBackup) {
  std::error_code ec;

  Config config;
  config.db_dir = "test_backup_dir";
  config.slot_id_encoded = false;

  std::filesystem::remove_all(config.db_dir, ec);
  ASSERT_TRUE(!ec);

  auto cleanup = MakeDBDirCleanup(config.db_dir);
  auto storage = std::make_unique<engine::Storage>(&config);
  auto s = storage->Open();
  ASSERT_TRUE(s.IsOK());

  auto ctx = engine::Context(storage.get());

  constexpr int cnt = 10;
  for (int i = 0; i < cnt; i++) {
    rocksdb::WriteBatch batch;
    batch.Put("k", "v");
    ASSERT_TRUE(storage->Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }
  uint64_t sequence_number = 0;
  s = storage->CreateBackup(&sequence_number);
  ASSERT_TRUE(s.IsOK());
  ASSERT_EQ(cnt, sequence_number);
  // check if backup success without caring about the sequence number
  s = storage->CreateBackup();
  ASSERT_TRUE(s.IsOK());
}

TEST(Storage, ReadOnlyTransactions) {
  std::error_code ec;

  Config config;
  config.db_dir = "test_backup_dir";
  config.slot_id_encoded = false;

  std::filesystem::remove_all(config.db_dir, ec);
  ASSERT_TRUE(!ec);

  // Populate a DB with some test data so opening the read-only snapshot succeeds
  {
    auto storage = std::make_unique<engine::Storage>(&config);
    auto s = storage->Open();
    ASSERT_TRUE(s.IsOK());

    auto ctx = engine::Context(storage.get());
    rocksdb::WriteBatch batch;
    batch.Put("k", "v");
    ASSERT_TRUE(storage->Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  // Now load that DB in in read-only mode and try to write to it
  {
    auto storage = std::make_unique<engine::Storage>(&config);
    auto s = storage->Open(DBOpenMode::kDBOpenModeForReadOnly);
    std::cout << s.Msg() << std::endl;
    ASSERT_TRUE(s.IsOK());

    auto ctx = engine::Context(storage.get());

    // An empty write batch should not cause any error, even if the storage is opened in
    // read-only mode
    rocksdb::WriteBatch readonly_batch;
    ASSERT_TRUE(storage->Write(ctx, rocksdb::WriteOptions(), &readonly_batch).ok());

    rocksdb::WriteBatch read_write_batch;
    read_write_batch.Put("k", "v");
    ASSERT_FALSE(storage->Write(ctx, rocksdb::WriteOptions(), &read_write_batch).ok());
  }

  std::filesystem::remove_all(config.db_dir, ec);
  ASSERT_TRUE(!ec);
}

TEST(Storage, RocksDBDictionaryCompressionOptions) {
  const char *path = "test_storage_options.conf";
  unlink(path);

  std::ofstream output_file(path, std::ios::out);
  output_file << "rocksdb.compression_max_dict_bytes 16384\n";
  output_file << "rocksdb.compression_zstd_max_train_bytes 262144\n";
  output_file.close();

  Config config;
  ASSERT_TRUE(config.Load(CLIOptions(path)).IsOK());
  config.db_dir = "test_storage_options_dir";

  auto storage = std::make_unique<engine::Storage>(&config);
  auto s = storage->Open();
  ASSERT_TRUE(s.IsOK());

  const auto options = storage->GetDB()->GetOptions();
  EXPECT_EQ(options.compression_opts.max_dict_bytes, 16384U);
  EXPECT_EQ(options.compression_opts.zstd_max_train_bytes, 262144U);

  unlink(path);
}

TEST(Storage, ReplDataManagerRejectsUnsafeFilenames) {
  Config config;
  config.db_dir = "test_repl_file_validation_dir/db";
  config.checkpoint_dir = "test_repl_file_validation_dir/checkpoint";
  config.slot_id_encoded = false;

  std::error_code ec;
  std::filesystem::remove_all("test_repl_file_validation_dir", ec);
  ASSERT_FALSE(ec);

  engine::Storage storage(&config);
  auto base_dir = std::string("test_repl_file_validation_dir/sync_checkpoint");

  auto valid_file = engine::Storage::ReplDataManager::NewTmpFile(&storage, base_dir, "meta/1");
  ASSERT_TRUE(valid_file);
  ASSERT_TRUE(valid_file->Close().ok());
  ASSERT_TRUE(engine::Storage::ReplDataManager::SwapTmpFile(&storage, base_dir, "meta/1").IsOK());
  EXPECT_TRUE(std::filesystem::exists("test_repl_file_validation_dir/sync_checkpoint/meta/1"));

  const std::vector<std::string> unsafe_files = {
      "../escape", "a/../../escape", "/tmp/escape", "a//b",      "a/",
      ".",         "a/..",           "a\\b",        "C:/escape", std::string("bad\0name", 8),
  };
  for (const auto &file : unsafe_files) {
    EXPECT_FALSE(engine::Storage::ReplDataManager::ValidateReplFileName(file).IsOK()) << file;
    EXPECT_FALSE(engine::Storage::ReplDataManager::NewTmpFile(&storage, base_dir, file)) << file;
    EXPECT_FALSE(engine::Storage::ReplDataManager::SwapTmpFile(&storage, base_dir, file).IsOK()) << file;
    EXPECT_FALSE(engine::Storage::ReplDataManager::FileExists(&storage, base_dir, file, 0)) << file;
    uint64_t file_size = 0;
    EXPECT_LT(engine::Storage::ReplDataManager::OpenDataFile(&storage, file, &file_size), 0) << file;
  }

  EXPECT_FALSE(std::filesystem::exists("test_repl_file_validation_dir/escape.tmp"));
  EXPECT_FALSE(std::filesystem::exists("test_repl_file_validation_dir/escape"));

  std::filesystem::remove_all("test_repl_file_validation_dir", ec);
  ASSERT_FALSE(ec);
}

TEST(Storage, GetFullReplDataInfoRejectsEmptyCheckpoint) {
  std::error_code ec;

  const std::string test_dir = "test_empty_checkpoint";
  Config config;
  config.db_dir = test_dir + "/db";
  config.checkpoint_dir = test_dir + "/checkpoint";
  config.slot_id_encoded = false;

  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directory(test_dir, ec);
  ASSERT_FALSE(ec);

  auto cleanup = MakeDBDirCleanup(test_dir);
  auto storage = std::make_unique<engine::Storage>(&config);
  auto s = storage->Open();
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  auto ctx = engine::Context(storage.get());
  rocksdb::WriteBatch batch;
  batch.Put("k", "v");
  ASSERT_TRUE(storage->Write(ctx, rocksdb::WriteOptions(), &batch).ok());

  std::string files;
  s = engine::Storage::ReplDataManager::GetFullReplDataInfo(storage.get(), &files);
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  std::filesystem::remove_all(config.checkpoint_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directory(config.checkpoint_dir, ec);
  ASSERT_FALSE(ec);

  files.clear();
  s = engine::Storage::ReplDataManager::GetFullReplDataInfo(storage.get(), &files);
  EXPECT_FALSE(s.IsOK());
  EXPECT_TRUE(files.empty());
}

TEST(Storage, TryPurgeCheckpoint) {
  std::error_code ec;

  const std::string test_dir = "test_purge_checkpoint";
  Config config;
  config.db_dir = test_dir + "/db";
  config.checkpoint_dir = test_dir + "/checkpoint";
  config.slot_id_encoded = false;

  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directory(test_dir, ec);
  ASSERT_FALSE(ec);

  auto cleanup = MakeDBDirCleanup(test_dir);
  auto storage = std::make_unique<engine::Storage>(&config);
  auto s = storage->Open();
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  auto ctx = engine::Context(storage.get());
  rocksdb::WriteBatch batch;
  batch.Put("k", "v");
  ASSERT_TRUE(storage->Write(ctx, rocksdb::WriteOptions(), &batch).ok());

  std::string files;
  s = engine::Storage::ReplDataManager::GetFullReplDataInfo(storage.get(), &files);
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  storage->SetCheckpointAccessTimeSecs(storage->GetCheckpointAccessTimeSecs() - 60);

  s = storage->TryPurgeCheckpoint(/*fetch_file_threads=*/1);
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  EXPECT_TRUE(storage->ExistCheckpoint());

  s = storage->TryPurgeCheckpoint(/*fetch_file_threads=*/0);
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  EXPECT_FALSE(storage->ExistCheckpoint());
  EXPECT_FALSE(std::filesystem::exists(config.checkpoint_dir + ".trash"));
  EXPECT_EQ(storage->GetCheckpointCreateTimeSecs(), 0);
  EXPECT_EQ(storage->GetCheckpointAccessTimeSecs(), 0);

  files.clear();
  s = engine::Storage::ReplDataManager::GetFullReplDataInfo(storage.get(), &files);
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  EXPECT_TRUE(storage->ExistCheckpoint());
}

TEST(Storage, TryPurgeCheckpointRespectsConfiguredAliveTime) {
  std::error_code ec;

  const std::string test_dir = "test_purge_checkpoint_alive_time";
  Config config;
  config.db_dir = test_dir + "/db";
  config.checkpoint_dir = test_dir + "/checkpoint";
  config.slot_id_encoded = false;
  config.checkpoint_alive_time_secs = 1;
  config.checkpoint_idle_time_secs = 10000;

  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directory(test_dir, ec);
  ASSERT_FALSE(ec);

  auto cleanup = MakeDBDirCleanup(test_dir);
  auto storage = std::make_unique<engine::Storage>(&config);
  auto s = storage->Open();
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  auto ctx = engine::Context(storage.get());
  rocksdb::WriteBatch batch;
  batch.Put("k", "v");
  ASSERT_TRUE(storage->Write(ctx, rocksdb::WriteOptions(), &batch).ok());

  std::string files;
  s = engine::Storage::ReplDataManager::GetFullReplDataInfo(storage.get(), &files);
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  // The configured idle time is far away, so the checkpoint should not be purged
  // even though no replica is fetching its files.
  s = storage->TryPurgeCheckpoint(/*fetch_file_threads=*/0);
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  EXPECT_TRUE(storage->ExistCheckpoint());

  // Simulate that the checkpoint was created long before the configured alive time,
  // it should be purged even if replicas are still fetching its files.
  storage->SetCheckpointCreateTimeSecs(util::GetTimeStamp<std::chrono::seconds>() - 10);

  s = storage->TryPurgeCheckpoint(/*fetch_file_threads=*/1);
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  EXPECT_FALSE(storage->ExistCheckpoint());
  EXPECT_EQ(storage->GetCheckpointCreateTimeSecs(), 0);
  EXPECT_EQ(storage->GetCheckpointAccessTimeSecs(), 0);
}

TEST(Storage, ReplDataManagerFileExistsCRC) {
  std::error_code ec;
  const std::string test_dir = "test_repl_crc_check";

  Config config;
  config.db_dir = test_dir + "/db";
  config.checkpoint_dir = test_dir + "/checkpoint";
  config.slot_id_encoded = false;

  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directories(test_dir + "/sync", ec);
  ASSERT_FALSE(ec);

  auto cleanup = MakeDBDirCleanup(test_dir);
  auto storage = std::make_unique<engine::Storage>(&config);
  auto s = storage->Open();
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  auto write_file_and_get_crc = [&](const std::string &file_name, size_t file_size) -> uint32_t {
    std::string path = test_dir + "/sync/" + file_name;
    std::string content(file_size, '\0');
    for (size_t i = 0; i < file_size; i++) {
      content[i] = static_cast<char>(i & 0xFF);
    }
    std::ofstream ofs(path, std::ios::binary);
    ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
    ofs.close();

    uint32_t crc = 0;
    crc = rocksdb::crc32c::Extend(crc, content.data(), content.size());
    return crc;
  };

  // Small file (<= 4096 bytes, single chunk)
  {
    std::string file_name = "small_file";
    uint32_t crc = write_file_and_get_crc(file_name, 1024);
    EXPECT_TRUE(engine::Storage::ReplDataManager::FileExists(storage.get(), test_dir + "/sync", file_name, crc));
  }

  // Large file (> 4096 bytes, multiple chunks) — this is the case the bug affected
  {
    std::string file_name = "large_file";
    uint32_t crc = write_file_and_get_crc(file_name, 16384);
    EXPECT_TRUE(engine::Storage::ReplDataManager::FileExists(storage.get(), test_dir + "/sync", file_name, crc));
  }

  // File size exactly at chunk boundary
  {
    std::string file_name = "boundary_file";
    uint32_t crc = write_file_and_get_crc(file_name, 4096);
    EXPECT_TRUE(engine::Storage::ReplDataManager::FileExists(storage.get(), test_dir + "/sync", file_name, crc));
  }

  // File size just past chunk boundary
  {
    std::string file_name = "just_over_file";
    uint32_t crc = write_file_and_get_crc(file_name, 4097);
    EXPECT_TRUE(engine::Storage::ReplDataManager::FileExists(storage.get(), test_dir + "/sync", file_name, crc));
  }

  // Wrong CRC should return false
  {
    std::string file_name = "large_file";
    uint32_t wrong_crc = 0xDEADBEEF;
    EXPECT_FALSE(engine::Storage::ReplDataManager::FileExists(storage.get(), test_dir + "/sync", file_name, wrong_crc));
  }

  // CRC of 0 should skip verification and return true
  {
    std::string file_name = "large_file";
    EXPECT_TRUE(engine::Storage::ReplDataManager::FileExists(storage.get(), test_dir + "/sync", file_name, 0));
  }
}

TEST(Storage, ReplDataManagerSyncsBeforeRename) {
  std::error_code ec;
  const std::string test_dir = "test_repl_file_sync";
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  Config config;
  config.db_dir = test_dir + "/db";
  config.slot_id_encoded = false;

  TrackingEnv env;
  engine::Storage storage(&config, &env);
  const auto dir = test_dir + "/sync_checkpoint";
  auto file = engine::Storage::ReplDataManager::NewTmpFile(&storage, dir, "000001.sst");
  ASSERT_TRUE(file);
  ASSERT_TRUE(file->Append(rocksdb::Slice("checkpoint data")).ok());

  env.ClearEvents();
  auto s = engine::Storage::ReplDataManager::SwapTmpFile(&storage, dir, "000001.sst");
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  const auto events = env.Events();
  ASSERT_EQ(3, events.size());
  EXPECT_EQ("sync_file:" + dir + "/000001.sst.tmp", events[0]);
  EXPECT_EQ("rename:" + dir + "/000001.sst.tmp->" + dir + "/000001.sst", events[1]);
  EXPECT_EQ("fsync_dir:" + dir, events[2]);
  EXPECT_TRUE(std::filesystem::exists(dir + "/000001.sst"));
}

TEST(Storage, OpenRecoversInterruptedCheckpointSwap) {
  std::error_code ec;
  const std::string test_dir = "test_recover_checkpoint_swap";
  const auto db_dir = test_dir + "/db";
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directories(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  Config config;
  config.db_dir = db_dir;
  config.slot_id_encoded = false;

  {
    engine::Storage storage(&config);
    auto s = storage.Open();
    ASSERT_TRUE(s.IsOK()) << s.Msg();
    auto ctx = engine::Context(&storage);
    rocksdb::WriteBatch batch;
    batch.Put("key", "old");
    ASSERT_TRUE(storage.Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  std::filesystem::rename(db_dir, db_dir + ".tmp", ec);
  ASSERT_FALSE(ec);

  {
    engine::Storage storage(&config);
    auto s = storage.Open();
    ASSERT_TRUE(s.IsOK()) << s.Msg();
    std::string value;
    ASSERT_TRUE(storage.GetDB()->Get(rocksdb::ReadOptions(), "key", &value).ok());
    EXPECT_EQ("old", value);
    EXPECT_FALSE(std::filesystem::exists(db_dir + ".tmp"));
  }
}

TEST(Storage, OpenPreservesOldDatabaseAfterCheckpointSwap) {
  std::error_code ec;
  const std::string test_dir = "test_cleanup_checkpoint_swap";
  const auto db_dir = test_dir + "/db";
  const auto checkpoint_dir = test_dir + "/sync_checkpoint";
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directories(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  Config config;
  config.db_dir = db_dir;
  config.sync_checkpoint_dir = checkpoint_dir;
  config.backup_dir = test_dir + "/backup";
  config.checkpoint_dir = test_dir + "/checkpoint";
  config.slot_id_encoded = false;

  {
    engine::Storage storage(&config);
    auto s = storage.Open();
    ASSERT_TRUE(s.IsOK()) << s.Msg();
    auto ctx = engine::Context(&storage);
    rocksdb::WriteBatch batch;
    batch.Put("key", "old");
    ASSERT_TRUE(storage.Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  Config checkpoint_config;
  checkpoint_config.db_dir = checkpoint_dir;
  checkpoint_config.slot_id_encoded = false;
  {
    engine::Storage checkpoint_storage(&checkpoint_config);
    auto s = checkpoint_storage.Open();
    ASSERT_TRUE(s.IsOK()) << s.Msg();
    auto ctx = engine::Context(&checkpoint_storage);
    rocksdb::WriteBatch batch;
    batch.Put("key", "new");
    ASSERT_TRUE(checkpoint_storage.Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  std::filesystem::rename(db_dir, db_dir + ".tmp", ec);
  ASSERT_FALSE(ec);
  std::filesystem::rename(checkpoint_dir, db_dir, ec);
  ASSERT_FALSE(ec);

  {
    engine::Storage storage(&config);
    auto s = storage.Open();
    ASSERT_TRUE(s.IsOK()) << s.Msg();
    std::string value;
    ASSERT_TRUE(storage.GetDB()->Get(rocksdb::ReadOptions(), "key", &value).ok());
    EXPECT_EQ("new", value);
    EXPECT_TRUE(std::filesystem::exists(db_dir + ".tmp"));
  }
}

TEST(Storage, OpenRejectsFileExistsErrors) {
  std::error_code ec;
  const std::string test_dir = "test_recover_checkpoint_file_exists_error";
  const auto db_dir = test_dir + "/db";
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directories(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  Config config;
  config.db_dir = db_dir;
  config.slot_id_encoded = false;

  {
    engine::Storage storage(&config);
    auto s = storage.Open();
    ASSERT_TRUE(s.IsOK()) << s.Msg();
    auto ctx = engine::Context(&storage);
    rocksdb::WriteBatch batch;
    batch.Put("key", "old");
    ASSERT_TRUE(storage.Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  std::filesystem::rename(db_dir, db_dir + ".tmp", ec);
  ASSERT_FALSE(ec);

  TrackingEnv env;
  engine::Storage storage(&config, &env);
  env.FailFileExists(db_dir);
  auto s = storage.Open();
  ASSERT_FALSE(s.IsOK());
  EXPECT_FALSE(std::filesystem::exists(db_dir));
  EXPECT_TRUE(std::filesystem::exists(db_dir + ".tmp"));

  s = storage.Open();
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  std::string value;
  ASSERT_TRUE(storage.GetDB()->Get(rocksdb::ReadOptions(), "key", &value).ok());
  EXPECT_EQ("old", value);
  EXPECT_FALSE(std::filesystem::exists(db_dir + ".tmp"));

  storage.CloseDB();
  env.FailFileExists(db_dir + ".tmp");
  s = storage.Open();
  ASSERT_FALSE(s.IsOK());
  EXPECT_TRUE(std::filesystem::exists(db_dir));

  s = storage.Open();
  ASSERT_TRUE(s.IsOK()) << s.Msg();
}

TEST(Storage, RestoreFromCheckpointKeepsOldDatabaseWhenRollbackFails) {
  std::error_code ec;
  const std::string test_dir = "test_restore_checkpoint_rollback_failure";
  const auto db_dir = test_dir + "/db";
  const auto checkpoint_dir = test_dir + "/sync_checkpoint";
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directories(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  Config config;
  config.db_dir = db_dir;
  config.sync_checkpoint_dir = checkpoint_dir;
  config.backup_dir = test_dir + "/backup";
  config.checkpoint_dir = test_dir + "/checkpoint";
  config.slot_id_encoded = false;

  TrackingEnv env;
  engine::Storage storage(&config, &env);
  auto s = storage.Open();
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  {
    auto ctx = engine::Context(&storage);
    rocksdb::WriteBatch batch;
    batch.Put("key", "old");
    ASSERT_TRUE(storage.Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  Config checkpoint_config;
  checkpoint_config.db_dir = checkpoint_dir;
  checkpoint_config.slot_id_encoded = false;
  {
    engine::Storage checkpoint_storage(&checkpoint_config, &env);
    auto checkpoint_s = checkpoint_storage.Open();
    ASSERT_TRUE(checkpoint_s.IsOK()) << checkpoint_s.Msg();
    auto ctx = engine::Context(&checkpoint_storage);
    rocksdb::WriteBatch batch;
    batch.Put("key", "new");
    ASSERT_TRUE(checkpoint_storage.Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  storage.CloseDB();
  env.FailRename(checkpoint_dir, db_dir);
  env.FailRename(db_dir + ".tmp", db_dir);
  s = storage.RestoreFromCheckpoint();
  ASSERT_FALSE(s.IsOK());
  EXPECT_FALSE(std::filesystem::exists(db_dir));
  EXPECT_TRUE(std::filesystem::exists(db_dir + ".tmp"));
  EXPECT_TRUE(std::filesystem::exists(checkpoint_dir));

  engine::Storage recovered_storage(&config, &env);
  auto recovered_s = recovered_storage.Open();
  ASSERT_TRUE(recovered_s.IsOK()) << recovered_s.Msg();
  std::string value;
  ASSERT_TRUE(recovered_storage.GetDB()->Get(rocksdb::ReadOptions(), "key", &value).ok());
  EXPECT_EQ("old", value);
  EXPECT_FALSE(std::filesystem::exists(db_dir + ".tmp"));
}

TEST(Storage, RestoreFromCheckpointSyncsDirectorySwaps) {
  std::error_code ec;
  const std::string test_dir = "test_restore_checkpoint_sync";
  const auto db_dir = test_dir + "/db";
  const auto checkpoint_dir = test_dir + "/sync_checkpoint";
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directories(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  Config config;
  config.db_dir = db_dir;
  config.sync_checkpoint_dir = checkpoint_dir;
  config.backup_dir = test_dir + "/backup";
  config.checkpoint_dir = test_dir + "/checkpoint";
  config.slot_id_encoded = false;

  TrackingEnv env;
  engine::Storage storage(&config, &env);
  auto s = storage.Open();
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  {
    auto ctx = engine::Context(&storage);
    rocksdb::WriteBatch batch;
    batch.Put("key", "old");
    ASSERT_TRUE(storage.Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  Config checkpoint_config;
  checkpoint_config.db_dir = checkpoint_dir;
  checkpoint_config.slot_id_encoded = false;
  {
    engine::Storage checkpoint_storage(&checkpoint_config, &env);
    auto checkpoint_s = checkpoint_storage.Open();
    ASSERT_TRUE(checkpoint_s.IsOK()) << checkpoint_s.Msg();
    auto ctx = engine::Context(&checkpoint_storage);
    rocksdb::WriteBatch batch;
    batch.Put("key", "new");
    ASSERT_TRUE(checkpoint_storage.Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  storage.CloseDB();
  env.ClearEvents();
  s = storage.RestoreFromCheckpoint();
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  const auto events = env.Events();
  const auto first_rename = std::find(events.begin(), events.end(), "rename:" + db_dir + "->" + db_dir + ".tmp");
  ASSERT_NE(events.end(), first_rename);
  const auto first_sync = std::find(first_rename + 1, events.end(), "fsync_dir:" + test_dir);
  ASSERT_NE(events.end(), first_sync);
  const auto second_rename = std::find(first_sync + 1, events.end(), "rename:" + checkpoint_dir + "->" + db_dir);
  ASSERT_NE(events.end(), second_rename);
  const auto second_sync = std::find(second_rename + 1, events.end(), "fsync_dir:" + test_dir);
  ASSERT_NE(events.end(), second_sync);

  std::string value;
  ASSERT_TRUE(storage.GetDB()->Get(rocksdb::ReadOptions(), "key", &value).ok());
  EXPECT_EQ("new", value);
  EXPECT_FALSE(std::filesystem::exists(db_dir + ".tmp/CURRENT"));
}
