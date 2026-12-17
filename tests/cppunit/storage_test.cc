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
#include <rocksdb/env.h>
#include <rocksdb/utilities/checkpoint.h>
#include <status.h>
#include <storage/storage.h>
#include <unistd.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "test_base.h"
#include "time_util.h"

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

namespace {

class RecordingSyncEnv : public rocksdb::EnvWrapper {
 public:
  explicit RecordingSyncEnv(rocksdb::Env *base) : rocksdb::EnvWrapper(base) {}

  rocksdb::Status NewWritableFile(const std::string &fname, std::unique_ptr<rocksdb::WritableFile> *result,
                                  const rocksdb::EnvOptions &options) override {
    std::unique_ptr<rocksdb::WritableFile> inner;
    auto s = target()->NewWritableFile(fname, &inner, options);
    if (!s.ok()) return s;
    *result = std::make_unique<RecordingWritableFile>(std::move(inner), fname, this);
    return s;
  }

  rocksdb::Status NewDirectory(const std::string &name, std::unique_ptr<rocksdb::Directory> *result) override {
    std::unique_ptr<rocksdb::Directory> inner;
    auto s = target()->NewDirectory(name, &inner);
    if (!s.ok()) return s;
    *result = std::make_unique<RecordingDirectory>(std::move(inner), name, this);
    return s;
  }

  rocksdb::Status RenameFile(const std::string &src, const std::string &dst) override {
    events_.push_back("rename:" + src + "->" + dst);
    if (fail_next_rename_ && src == fail_rename_src_ && dst == fail_rename_dst_) {
      fail_next_rename_ = false;
      return rocksdb::Status::IOError("injected rename failure");
    }
    return target()->RenameFile(src, dst);
  }

  rocksdb::Status LockFile(const std::string &fname, rocksdb::FileLock **lock) override {
    events_.push_back("lock:" + fname);
    return target()->LockFile(fname, lock);
  }

  rocksdb::Status DeleteFile(const std::string &fname) override {
    events_.push_back("delete:" + fname);
    return target()->DeleteFile(fname);
  }

  const std::vector<std::string> &Events() const { return events_; }
  void ClearEvents() { events_.clear(); }
  void SetFailNextFileFsync(bool fail) { fail_next_file_fsync_ = fail; }
  void SetFailNextDirFsync(const std::string &dir) {
    fail_next_dir_fsync_ = true;
    fail_dir_fsync_target_ = dir;
  }
  void SetFailNextRename(const std::string &src, const std::string &dst) {
    fail_next_rename_ = true;
    fail_rename_src_ = src;
    fail_rename_dst_ = dst;
  }

 private:
  class RecordingWritableFile : public rocksdb::WritableFileWrapper {
   public:
    RecordingWritableFile(std::unique_ptr<rocksdb::WritableFile> inner, std::string fname, RecordingSyncEnv *env)
        : rocksdb::WritableFileWrapper(inner.get()), inner_(std::move(inner)), fname_(std::move(fname)), env_(env) {}

    rocksdb::Status Fsync() override {
      env_->events_.push_back("file_fsync:" + fname_);
      if (env_->fail_next_file_fsync_) {
        env_->fail_next_file_fsync_ = false;
        return rocksdb::Status::IOError("injected fsync failure");
      }
      return rocksdb::WritableFileWrapper::Fsync();
    }

    rocksdb::Status Close() override {
      env_->events_.push_back("file_close:" + fname_);
      return rocksdb::WritableFileWrapper::Close();
    }

   private:
    std::unique_ptr<rocksdb::WritableFile> inner_;
    std::string fname_;
    RecordingSyncEnv *env_;
  };

  class RecordingDirectory : public rocksdb::DirectoryWrapper {
   public:
    RecordingDirectory(std::unique_ptr<rocksdb::Directory> inner, std::string name, RecordingSyncEnv *env)
        : rocksdb::DirectoryWrapper(inner.get()), inner_(std::move(inner)), name_(std::move(name)), env_(env) {}

    rocksdb::Status Fsync() override {
      env_->events_.push_back("dir_fsync:" + name_);
      if (env_->fail_next_dir_fsync_ &&
          (env_->fail_dir_fsync_target_.empty() || env_->fail_dir_fsync_target_ == name_)) {
        env_->fail_next_dir_fsync_ = false;
        env_->fail_dir_fsync_target_.clear();
        return rocksdb::Status::IOError("injected dir fsync failure");
      }
      return rocksdb::DirectoryWrapper::Fsync();
    }

   private:
    std::unique_ptr<rocksdb::Directory> inner_;
    std::string name_;
    RecordingSyncEnv *env_;
  };

  std::vector<std::string> events_;
  bool fail_next_file_fsync_ = false;
  bool fail_next_dir_fsync_ = false;
  std::string fail_dir_fsync_target_;
  bool fail_next_rename_ = false;
  std::string fail_rename_src_;
  std::string fail_rename_dst_;
};

int FindEventIndexAfter(const std::vector<std::string> &events, const std::string &target, size_t start_idx) {
  for (size_t i = start_idx; i < events.size(); ++i) {
    if (events[i] == target) return static_cast<int>(i);
  }
  return -1;
}

int FindEventIndex(const std::vector<std::string> &events, const std::string &target) {
  return FindEventIndexAfter(events, target, 0);
}

int FindEventPrefixIndexAfter(const std::vector<std::string> &events, const std::string &prefix, size_t start_idx) {
  for (size_t i = start_idx; i < events.size(); ++i) {
    if (events[i].compare(0, prefix.size(), prefix) == 0) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

}  // namespace

TEST(Storage, ReplDataManagerCommitTmpFileFsyncsBeforeSwap) {
  const std::string test_dir = "test_repl_commit_fsync";
  std::error_code ec;
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  Config config;
  config.db_dir = test_dir + "/db";
  config.sync_checkpoint_dir = test_dir + "/sync_checkpoint";
  config.slot_id_encoded = false;

  RecordingSyncEnv sync_env(rocksdb::Env::Default());
  engine::Storage storage(&config, &sync_env);

  const std::string base_dir = config.sync_checkpoint_dir;
  auto wf = engine::Storage::ReplDataManager::NewTmpFile(&storage, base_dir, "000010.sst");
  ASSERT_TRUE(wf);
  ASSERT_TRUE(wf->Append("sst-payload").ok());

  ASSERT_TRUE(engine::Storage::ReplDataManager::CommitTmpFile(&storage, base_dir, "000010.sst", std::move(wf)).IsOK());
  EXPECT_TRUE(std::filesystem::exists(base_dir + "/000010.sst"));
  EXPECT_FALSE(std::filesystem::exists(base_dir + "/000010.sst.tmp"));

  const std::string tmp_path = base_dir + "/000010.sst.tmp";
  const std::string final_path = base_dir + "/000010.sst";
  int fsync_idx = FindEventIndex(sync_env.Events(), "file_fsync:" + tmp_path);
  int close_idx = FindEventIndex(sync_env.Events(), "file_close:" + tmp_path);
  int rename_idx = FindEventIndex(sync_env.Events(), "rename:" + tmp_path + "->" + final_path);
  int dir_fsync_idx = FindEventIndex(sync_env.Events(), "dir_fsync:" + base_dir);
  ASSERT_GE(fsync_idx, 0);
  ASSERT_GE(close_idx, 0);
  ASSERT_GE(rename_idx, 0);
  ASSERT_GE(dir_fsync_idx, 0);
  EXPECT_LT(fsync_idx, close_idx);
  EXPECT_LT(close_idx, rename_idx);
  EXPECT_LT(rename_idx, dir_fsync_idx);

  // Verify fsync failure aborts before renaming tmp file.
  sync_env.ClearEvents();
  auto failing_wf = engine::Storage::ReplDataManager::NewTmpFile(&storage, base_dir, "000011.sst");
  ASSERT_TRUE(failing_wf);
  ASSERT_TRUE(failing_wf->Append("bad-payload").ok());
  sync_env.SetFailNextFileFsync(true);
  EXPECT_FALSE(
      engine::Storage::ReplDataManager::CommitTmpFile(&storage, base_dir, "000011.sst", std::move(failing_wf)).IsOK());
  EXPECT_FALSE(std::filesystem::exists(base_dir + "/000011.sst"));
  EXPECT_LT(FindEventIndex(sync_env.Events(), "rename:" + base_dir + "/000011.sst.tmp->" + base_dir + "/000011.sst"),
            0);
}

TEST(Storage, RestoreFromCheckpointFsyncsDirectories) {
  const std::string test_dir = "test_restore_checkpoint_fsync";
  std::error_code ec;
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directory(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  const std::string master_db_dir = test_dir + "/master_db";
  const std::string raw_checkpoint_dir = test_dir + "/raw_checkpoint";

  // Build a real master DB with flushed SST data and export a checkpoint.
  {
    Config master_cfg;
    CLIOptions master_opts;
    master_opts.cli_options.emplace_back("dir", test_dir + "/master");
    ASSERT_TRUE(master_cfg.Load(master_opts).IsOK());
    master_cfg.db_dir = master_db_dir;
    master_cfg.checkpoint_dir = test_dir + "/master_cp";
    master_cfg.slot_id_encoded = false;
    auto master_storage = std::make_unique<engine::Storage>(&master_cfg);
    ASSERT_TRUE(master_storage->Open().IsOK());

    auto ctx = engine::Context(master_storage.get());
    auto *meta_cf = master_storage->GetCFHandle(ColumnFamilyID::Metadata);
    rocksdb::WriteBatch batch;
    batch.Put(meta_cf, "checkpoint-key", "checkpoint-val");
    ASSERT_TRUE(master_storage->Write(ctx, rocksdb::WriteOptions(), &batch).ok());
    ASSERT_TRUE(master_storage->FlushMemTable(meta_cf, rocksdb::FlushOptions()).ok());

    rocksdb::Checkpoint *cp_ptr = nullptr;
    ASSERT_TRUE(rocksdb::Checkpoint::Create(master_storage->GetDB(), &cp_ptr).ok());
    std::unique_ptr<rocksdb::Checkpoint> cp(cp_ptr);
    ASSERT_TRUE(cp->CreateCheckpoint(raw_checkpoint_dir).ok());
  }

  Config replica_cfg;
  CLIOptions replica_opts;
  replica_opts.cli_options.emplace_back("dir", test_dir + "/replica");
  ASSERT_TRUE(replica_cfg.Load(replica_opts).IsOK());
  std::filesystem::create_directory(test_dir + "/sync", ec);
  ASSERT_FALSE(ec);
  replica_cfg.db_dir = test_dir + "/replica/db";
  replica_cfg.checkpoint_dir = test_dir + "/replica_cp";
  replica_cfg.sync_checkpoint_dir = test_dir + "/sync/checkpoint";
  replica_cfg.backup_dir = test_dir + "/backup";
  replica_cfg.slot_id_encoded = false;

  RecordingSyncEnv sync_env(rocksdb::Env::Default());
  auto replica_storage = std::make_unique<engine::Storage>(&replica_cfg, &sync_env);
  ASSERT_TRUE(replica_storage->Open().IsOK());

  // Copy raw checkpoint files through NewTmpFile + CommitTmpFile, mimicking full sync.
  for (const auto &entry : std::filesystem::directory_iterator(raw_checkpoint_dir)) {
    if (!entry.is_regular_file()) continue;
    const std::string filename = entry.path().filename().string();
    std::ifstream ifs(entry.path(), std::ios::binary);
    std::string contents((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    auto wf =
        engine::Storage::ReplDataManager::NewTmpFile(replica_storage.get(), replica_cfg.sync_checkpoint_dir, filename);
    ASSERT_TRUE(wf);
    ASSERT_TRUE(wf->Append(contents).ok());
    ASSERT_TRUE(engine::Storage::ReplDataManager::CommitTmpFile(replica_storage.get(), replica_cfg.sync_checkpoint_dir,
                                                                filename, std::move(wf))
                    .IsOK());
  }

  replica_storage->CloseDB();
  sync_env.ClearEvents();
  ASSERT_TRUE(replica_storage->RestoreFromCheckpoint().IsOK());

  int rename_idx =
      FindEventIndex(sync_env.Events(), "rename:" + replica_cfg.sync_checkpoint_dir + "->" + replica_cfg.db_dir);
  ASSERT_GE(rename_idx, 0);
  size_t after_rename = static_cast<size_t>(rename_idx + 1);
  int db_dir_fsync_idx = FindEventIndexAfter(sync_env.Events(), "dir_fsync:" + replica_cfg.db_dir, after_rename);
  int db_parent_dir_fsync_idx =
      FindEventIndexAfter(sync_env.Events(), "dir_fsync:" + test_dir + "/replica", after_rename);
  int cp_parent_dir_fsync_idx = FindEventIndexAfter(sync_env.Events(), "dir_fsync:" + test_dir + "/sync", after_rename);
  int open_lock_idx = FindEventIndexAfter(sync_env.Events(), "lock:" + replica_cfg.db_dir + "/LOCK", after_rename);
  int tmp_delete_idx =
      FindEventPrefixIndexAfter(sync_env.Events(), "delete:" + replica_cfg.db_dir + ".tmp/", after_rename);
  ASSERT_GE(db_dir_fsync_idx, 0);
  ASSERT_GE(db_parent_dir_fsync_idx, 0);
  ASSERT_GE(cp_parent_dir_fsync_idx, 0);
  ASSERT_GE(open_lock_idx, 0);
  ASSERT_GE(tmp_delete_idx, 0);
  EXPECT_LT(rename_idx, db_dir_fsync_idx);
  EXPECT_LT(rename_idx, db_parent_dir_fsync_idx);
  EXPECT_LT(rename_idx, cp_parent_dir_fsync_idx);
  EXPECT_LT(db_dir_fsync_idx, open_lock_idx);
  EXPECT_LT(db_parent_dir_fsync_idx, open_lock_idx);
  EXPECT_LT(cp_parent_dir_fsync_idx, open_lock_idx);
  EXPECT_LT(db_dir_fsync_idx, tmp_delete_idx);
  EXPECT_LT(db_parent_dir_fsync_idx, tmp_delete_idx);
  EXPECT_LT(cp_parent_dir_fsync_idx, tmp_delete_idx);

  auto ctx = engine::Context(replica_storage.get());
  auto *replica_meta_cf = replica_storage->GetCFHandle(ColumnFamilyID::Metadata);
  std::string got;
  ASSERT_TRUE(replica_storage->Get(ctx, ctx.GetReadOptions(), replica_meta_cf, "checkpoint-key", &got).ok());
  EXPECT_EQ(got, "checkpoint-val");
}

TEST(Storage, MkdirRecursivelyRetriesParentFsyncAfterFailure) {
  const std::string test_dir = "test_mkdir_retry_fsync";
  std::error_code ec;
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directory(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  Config config;
  CLIOptions opts;
  opts.cli_options.emplace_back("dir", test_dir + "/data");
  ASSERT_TRUE(config.Load(opts).IsOK());
  config.backup_sync_dir = test_dir + "/backup_for_sync";
  config.slot_id_encoded = false;

  RecordingSyncEnv sync_env(rocksdb::Env::Default());
  engine::Storage storage(&config, &sync_env);

  sync_env.SetFailNextDirFsync(config.backup_sync_dir);
  auto wf = engine::Storage::ReplDataManager::NewTmpFile(&storage, config.backup_sync_dir, "meta/1");
  EXPECT_FALSE(wf);
  EXPECT_TRUE(std::filesystem::exists(config.backup_sync_dir + "/meta"));

  sync_env.ClearEvents();
  wf = engine::Storage::ReplDataManager::NewTmpFile(&storage, config.backup_sync_dir, "meta/1");
  ASSERT_TRUE(wf);
  EXPECT_GE(FindEventIndex(sync_env.Events(), "dir_fsync:" + config.backup_sync_dir), 0);
  ASSERT_TRUE(wf->Close().ok());
}

TEST(Storage, RestoreFromCheckpointRollsBackAndFsyncsOnDirFsyncFailure) {
  const std::string test_dir = "test_restore_checkpoint_rollback";
  std::error_code ec;
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directory(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  const std::string raw_checkpoint_dir = test_dir + "/raw_checkpoint";
  {
    Config master_cfg;
    CLIOptions master_opts;
    master_opts.cli_options.emplace_back("dir", test_dir + "/master");
    ASSERT_TRUE(master_cfg.Load(master_opts).IsOK());
    master_cfg.db_dir = test_dir + "/master_db";
    master_cfg.slot_id_encoded = false;
    auto master_storage = std::make_unique<engine::Storage>(&master_cfg);
    ASSERT_TRUE(master_storage->Open().IsOK());

    rocksdb::Checkpoint *cp_ptr = nullptr;
    ASSERT_TRUE(rocksdb::Checkpoint::Create(master_storage->GetDB(), &cp_ptr).ok());
    std::unique_ptr<rocksdb::Checkpoint> cp(cp_ptr);
    ASSERT_TRUE(cp->CreateCheckpoint(raw_checkpoint_dir).ok());
  }

  Config replica_cfg;
  CLIOptions replica_opts;
  replica_opts.cli_options.emplace_back("dir", test_dir + "/replica");
  ASSERT_TRUE(replica_cfg.Load(replica_opts).IsOK());
  replica_cfg.db_dir = test_dir + "/replica/db";
  replica_cfg.sync_checkpoint_dir = test_dir + "/sync_checkpoint";
  replica_cfg.slot_id_encoded = false;

  RecordingSyncEnv sync_env(rocksdb::Env::Default());
  auto replica_storage = std::make_unique<engine::Storage>(&replica_cfg, &sync_env);
  ASSERT_TRUE(replica_storage->Open().IsOK());

  {
    auto ctx = engine::Context(replica_storage.get());
    auto *meta_cf = replica_storage->GetCFHandle(ColumnFamilyID::Metadata);
    rocksdb::WriteBatch batch;
    batch.Put(meta_cf, "old-key", "old-val");
    ASSERT_TRUE(replica_storage->Write(ctx, rocksdb::WriteOptions(), &batch).ok());
  }

  for (const auto &entry : std::filesystem::directory_iterator(raw_checkpoint_dir)) {
    if (!entry.is_regular_file()) continue;
    const std::string filename = entry.path().filename().string();
    std::ifstream ifs(entry.path(), std::ios::binary);
    std::string contents((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    auto wf =
        engine::Storage::ReplDataManager::NewTmpFile(replica_storage.get(), replica_cfg.sync_checkpoint_dir, filename);
    ASSERT_TRUE(wf);
    ASSERT_TRUE(wf->Append(contents).ok());
    ASSERT_TRUE(engine::Storage::ReplDataManager::CommitTmpFile(replica_storage.get(), replica_cfg.sync_checkpoint_dir,
                                                                filename, std::move(wf))
                    .IsOK());
  }

  replica_storage->CloseDB();
  sync_env.ClearEvents();
  sync_env.SetFailNextDirFsync(replica_cfg.db_dir);
  EXPECT_FALSE(replica_storage->RestoreFromCheckpoint().IsOK());

  int rollback_rename_idx =
      FindEventIndex(sync_env.Events(), "rename:" + replica_cfg.db_dir + ".tmp->" + replica_cfg.db_dir);
  ASSERT_GE(rollback_rename_idx, 0);
  size_t after_rollback_rename = static_cast<size_t>(rollback_rename_idx + 1);
  int rollback_db_fsync_idx =
      FindEventIndexAfter(sync_env.Events(), "dir_fsync:" + replica_cfg.db_dir, after_rollback_rename);
  int rollback_parent_fsync_idx =
      FindEventIndexAfter(sync_env.Events(), "dir_fsync:" + test_dir + "/replica", after_rollback_rename);
  int reopen_lock_idx =
      FindEventIndexAfter(sync_env.Events(), "lock:" + replica_cfg.db_dir + "/LOCK", after_rollback_rename);
  ASSERT_GE(rollback_db_fsync_idx, 0);
  ASSERT_GE(rollback_parent_fsync_idx, 0);
  ASSERT_GE(reopen_lock_idx, 0);
  EXPECT_LT(rollback_rename_idx, rollback_db_fsync_idx);
  EXPECT_LT(rollback_rename_idx, rollback_parent_fsync_idx);
  EXPECT_LT(rollback_db_fsync_idx, reopen_lock_idx);
  EXPECT_LT(rollback_parent_fsync_idx, reopen_lock_idx);

  ASSERT_NE(replica_storage->GetDB(), nullptr);
  auto ctx = engine::Context(replica_storage.get());
  auto *replica_meta_cf = replica_storage->GetCFHandle(ColumnFamilyID::Metadata);
  std::string got;
  ASSERT_TRUE(replica_storage->Get(ctx, ctx.GetReadOptions(), replica_meta_cf, "old-key", &got).ok());
  EXPECT_EQ(got, "old-val");
}

TEST(Storage, RestoreFromCheckpointPreservesTmpAndKeepsClosedOnRollbackRenameFailure) {
  const std::string test_dir = "test_restore_checkpoint_rollback_fail";
  std::error_code ec;
  std::filesystem::remove_all(test_dir, ec);
  ASSERT_FALSE(ec);
  std::filesystem::create_directory(test_dir, ec);
  ASSERT_FALSE(ec);
  auto cleanup = MakeDBDirCleanup(test_dir);

  const std::string raw_checkpoint_dir = test_dir + "/raw_checkpoint";
  {
    Config master_cfg;
    CLIOptions master_opts;
    master_opts.cli_options.emplace_back("dir", test_dir + "/master");
    ASSERT_TRUE(master_cfg.Load(master_opts).IsOK());
    master_cfg.db_dir = test_dir + "/master_db";
    master_cfg.slot_id_encoded = false;
    auto master_storage = std::make_unique<engine::Storage>(&master_cfg);
    ASSERT_TRUE(master_storage->Open().IsOK());

    rocksdb::Checkpoint *cp_ptr = nullptr;
    ASSERT_TRUE(rocksdb::Checkpoint::Create(master_storage->GetDB(), &cp_ptr).ok());
    std::unique_ptr<rocksdb::Checkpoint> cp(cp_ptr);
    ASSERT_TRUE(cp->CreateCheckpoint(raw_checkpoint_dir).ok());
  }

  Config replica_cfg;
  CLIOptions replica_opts;
  replica_opts.cli_options.emplace_back("dir", test_dir + "/replica");
  ASSERT_TRUE(replica_cfg.Load(replica_opts).IsOK());
  replica_cfg.db_dir = test_dir + "/replica/db";
  replica_cfg.sync_checkpoint_dir = test_dir + "/sync_checkpoint";
  replica_cfg.slot_id_encoded = false;

  RecordingSyncEnv sync_env(rocksdb::Env::Default());
  auto replica_storage = std::make_unique<engine::Storage>(&replica_cfg, &sync_env);
  ASSERT_TRUE(replica_storage->Open().IsOK());

  for (const auto &entry : std::filesystem::directory_iterator(raw_checkpoint_dir)) {
    if (!entry.is_regular_file()) continue;
    const std::string filename = entry.path().filename().string();
    std::ifstream ifs(entry.path(), std::ios::binary);
    std::string contents((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    auto wf =
        engine::Storage::ReplDataManager::NewTmpFile(replica_storage.get(), replica_cfg.sync_checkpoint_dir, filename);
    ASSERT_TRUE(wf);
    ASSERT_TRUE(wf->Append(contents).ok());
    ASSERT_TRUE(engine::Storage::ReplDataManager::CommitTmpFile(replica_storage.get(), replica_cfg.sync_checkpoint_dir,
                                                                filename, std::move(wf))
                    .IsOK());
  }

  replica_storage->CloseDB();
  sync_env.ClearEvents();
  sync_env.SetFailNextDirFsync(replica_cfg.db_dir);
  sync_env.SetFailNextRename(replica_cfg.db_dir + ".tmp", replica_cfg.db_dir);
  EXPECT_FALSE(replica_storage->RestoreFromCheckpoint().IsOK());

  EXPECT_EQ(replica_storage->GetDB(), nullptr);
  EXPECT_TRUE(std::filesystem::exists(replica_cfg.db_dir + ".tmp"));
  EXPECT_FALSE(std::filesystem::exists(replica_cfg.db_dir));
}
