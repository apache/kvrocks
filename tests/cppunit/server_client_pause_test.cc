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

#include <event2/buffer.h>
#include <event2/bufferevent.h>
#include <gtest/gtest.h>

#include <chrono>
#include <deque>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "commands/commander.h"
#include "common/time_util.h"
#include "server/redis_connection.h"
#include "server/server.h"
#include "server/worker.h"
#include "test_base.h"
#include "types/redis_string.h"

class ServerClientPauseTest : public TestBase {
 protected:
  void SetUp() override {
    server_ = std::make_unique<Server>(storage_.get(), storage_->GetConfig());
    server_->Stop();
    server_->Join();

    // Create a Worker (port=0 means no TCP listening happens)
    worker_ = std::make_unique<Worker>(server_.get(), storage_->GetConfig());

    // Create a bufferevent pair so we can construct a Connection without a real socket
    base_ = event_base_new();
    ASSERT_NE(base_, nullptr);
    int rc = bufferevent_pair_new(base_, 0, bev_pair_);
    ASSERT_EQ(rc, 0);

    // Connection takes ownership of bev_pair_[0] by default; disable that so
    // we can free the pair ourselves in TearDown.
    conn_ = std::make_unique<redis::Connection>(bev_pair_[0], worker_.get());
    conn_->NeedNotFreeBufferEvent();
  }

  void TearDown() override {
    conn_.reset();
    bufferevent_free(bev_pair_[0]);
    bufferevent_free(bev_pair_[1]);
    event_base_free(base_);
    worker_.reset();
    server_.reset();
  }

  // Returns true if the command is allowed through (not suspended by CLIENT PAUSE).
  bool commandPassesThrough(const std::string &cmd_name, uint64_t cmd_flags) {
    bool suspended = server_->PauseConnIfNeeded(conn_.get(), cmd_name, cmd_flags);
    if (suspended) {
      // clean up: resume and remove from paused list so the test stays isolated
      server_->RemovePausedConn(conn_.get());
      conn_->Unpause();
    }
    return !suspended;
  }

  std::unique_ptr<Server> server_;
  std::unique_ptr<Worker> worker_;
  event_base *base_ = nullptr;
  bufferevent *bev_pair_[2] = {nullptr, nullptr};
  std::unique_ptr<redis::Connection> conn_;
};

// ---------------------------------------------------------------------------
// Group 1: PauseConns / UnpauseConns state management
// ---------------------------------------------------------------------------

TEST_F(ServerClientPauseTest, SetPauseAllMode) {
  uint64_t future_ms = util::GetTimeStampMS() + 60000;
  server_->PauseConns(future_ms, PauseMode::kAll);

  // Write command should be suspended (not pass through).
  EXPECT_FALSE(commandPassesThrough("set", redis::kCmdWrite));
  server_->UnpauseConns();
}

TEST_F(ServerClientPauseTest, UnpauseClearsState) {
  uint64_t future_ms = util::GetTimeStampMS() + 60000;
  server_->PauseConns(future_ms, PauseMode::kAll);
  server_->UnpauseConns();

  // After unpause, commands should pass through immediately.
  EXPECT_TRUE(commandPassesThrough("set", redis::kCmdWrite));
  EXPECT_TRUE(commandPassesThrough("get", redis::kCmdReadOnly));
}

TEST_F(ServerClientPauseTest, SetPauseOverwrite) {
  uint64_t future_ms1 = util::GetTimeStampMS() + 60000;
  server_->PauseConns(future_ms1, PauseMode::kAll);

  // Overwrite with a new pause – command should still be suspended.
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kAll);
  EXPECT_FALSE(commandPassesThrough("set", redis::kCmdWrite));
  server_->UnpauseConns();
}

// ---------------------------------------------------------------------------
// Group 2: PauseConnIfNeeded exemption rules
// ---------------------------------------------------------------------------

TEST_F(ServerClientPauseTest, NotPausedWhenEndTimeIsZero) {
  // No pause set – any command should pass through immediately.
  EXPECT_TRUE(commandPassesThrough("set", redis::kCmdWrite));
  EXPECT_TRUE(commandPassesThrough("get", redis::kCmdReadOnly));
}

TEST_F(ServerClientPauseTest, ClientCommandIsExempt) {
  // "client" subcommands (PAUSE/UNPAUSE) are exempt from pausing to avoid deadlock.
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kAll);
  EXPECT_TRUE(commandPassesThrough("client", 0));
  server_->UnpauseConns();
}

TEST_F(ServerClientPauseTest, ReadCommandNotBlockedInWriteMode) {
  // WRITE mode: read-only commands must not be suspended.
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_TRUE(commandPassesThrough("get", redis::kCmdReadOnly));
  server_->UnpauseConns();
}

TEST_F(ServerClientPauseTest, WriteCommandBlockedInWriteMode) {
  // WRITE mode: write commands should be suspended.
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_FALSE(commandPassesThrough("set", redis::kCmdWrite));
  server_->UnpauseConns();
}

TEST_F(ServerClientPauseTest, SpecialCommandsBlockedInWriteMode) {
  // WRITE mode: publish/mpublish/pfcount/wait are also suspended.
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  for (const auto &cmd : {"publish", "mpublish", "pfcount", "wait"}) {
    EXPECT_FALSE(commandPassesThrough(cmd, 0 /* no write flag, but special */))
        << "Command '" << cmd << "' should be suspended in WRITE mode";
  }
  server_->UnpauseConns();
}

TEST_F(ServerClientPauseTest, AllCommandsBlockedInAllMode) {
  // ALL mode: even read-only commands are suspended.
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kAll);
  EXPECT_FALSE(commandPassesThrough("get", redis::kCmdReadOnly));
  EXPECT_FALSE(commandPassesThrough("set", redis::kCmdWrite));
  server_->UnpauseConns();
}

// ---------------------------------------------------------------------------
// Group 3: CommandClient::Parse tests
// ---------------------------------------------------------------------------

// Helper: look up the "client" command from the global table and invoke Parse.
static Status ParseClientCommand(const std::vector<std::string> &args) {
  auto *cmd_table = redis::CommandTable::Get();
  auto it = cmd_table->find("client");
  if (it == cmd_table->end()) {
    return {Status::NotOK, "client command not found in table"};
  }
  auto cmd = it->second->factory();
  cmd->SetArgs(args);
  return cmd->Parse(args);
}

TEST_F(ServerClientPauseTest, ParsePauseBasic) {
  auto s = ParseClientCommand({"client", "pause", "1000"});
  EXPECT_TRUE(s.IsOK()) << s.Msg();
}

TEST_F(ServerClientPauseTest, ParsePauseWithAllMode) {
  auto s = ParseClientCommand({"client", "pause", "1000", "ALL"});
  EXPECT_TRUE(s.IsOK()) << s.Msg();
}

TEST_F(ServerClientPauseTest, ParsePauseWithWriteMode) {
  auto s = ParseClientCommand({"client", "pause", "1000", "WRITE"});
  EXPECT_TRUE(s.IsOK()) << s.Msg();
}

TEST_F(ServerClientPauseTest, ParsePauseInvalidMode) {
  auto s = ParseClientCommand({"client", "pause", "1000", "READ"});
  EXPECT_EQ(s.GetCode(), Status::RedisParseErr) << "Expected RedisParseErr for unsupported mode READ";
}

TEST_F(ServerClientPauseTest, ParsePauseMissingTimeout) {
  auto s = ParseClientCommand({"client", "pause"});
  EXPECT_EQ(s.GetCode(), Status::RedisParseErr) << "Expected RedisParseErr when timeout is missing";
}

TEST_F(ServerClientPauseTest, ParsePauseNonIntegerTimeout) {
  auto s = ParseClientCommand({"client", "pause", "abc"});
  EXPECT_EQ(s.GetCode(), Status::RedisParseErr) << "Expected RedisParseErr for non-integer timeout";
}

TEST_F(ServerClientPauseTest, ParsePauseTooManyArgs) {
  auto s = ParseClientCommand({"client", "pause", "1000", "ALL", "EXTRA"});
  EXPECT_EQ(s.GetCode(), Status::RedisParseErr) << "Expected RedisParseErr for too many arguments";
}

TEST_F(ServerClientPauseTest, ParseUnpauseBasic) {
  auto s = ParseClientCommand({"client", "unpause"});
  EXPECT_TRUE(s.IsOK()) << s.Msg();
}

TEST_F(ServerClientPauseTest, ParseUnpauseTooManyArgs) {
  auto s = ParseClientCommand({"client", "unpause", "extra"});
  EXPECT_EQ(s.GetCode(), Status::RedisParseErr) << "Expected RedisParseErr for extra argument to unpause";
}

namespace {
std::string ReadPeerWireReplies(event_base *base, bufferevent *peer_bev) {
  bufferevent_enable(peer_bev, EV_READ);
  event_base_loop(base, EVLOOP_NONBLOCK);
  evbuffer *in_buf = bufferevent_get_input(peer_bev);
  const size_t in_len = evbuffer_get_length(in_buf);
  std::string out(in_len, '\0');
  if (in_len > 0) {
    bufferevent_read(peer_bev, out.data(), in_len);
  }
  return out;
}

void EnqueueMultiCommands(redis::Connection *conn, event_base *base, bufferevent *peer_bev,
                          const std::vector<redis::CommandTokens> &cmds) {
  conn->ResetMultiExec();
  conn->BecomeAdmin();
  conn->SetNamespace(kDefaultNamespace);
  bufferevent_enable(peer_bev, EV_READ);
  (void)ReadPeerWireReplies(base, peer_bev);

  std::deque<redis::CommandTokens> to_process = {{"MULTI"}};
  for (const auto &cmd : cmds) {
    to_process.push_back(cmd);
  }
  (void)conn->ExecuteCommands(&to_process);
  ASSERT_TRUE(to_process.empty());

  std::string expected = "+OK\r\n";
  for (size_t i = 0; i < cmds.size(); ++i) {
    expected += "+QUEUED\r\n";
  }
  ASSERT_EQ(ReadPeerWireReplies(base, peer_bev), expected);
}
}  // namespace

TEST_F(ServerClientPauseTest, ReadOnlyAndUnqueuedExecPassInWriteMode) {
  redis::CommandTable::Reset();
  constexpr uint64_t exec_flags = redis::kCmdExclusive | redis::kCmdBypassMulti | redis::kCmdSlow;

  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_TRUE(commandPassesThrough("exec", exec_flags));
  server_->UnpauseConns();

  EnqueueMultiCommands(conn_.get(), base_, bev_pair_[1],
                       {
                           {"GET", "k1"},
                           {"SCRIPT", "EXISTS", "0123456789abcdef0123456789abcdef01234567"},
                           {"FUNCTION", "LIST"},
                           {"HLEN", "h1"},
                           {"EVAL_RO", "return 1", "0"},
                           {"CLIENT", "GETNAME"},
                       });
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_TRUE(commandPassesThrough("exec", exec_flags));

  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kAll);
  EXPECT_FALSE(commandPassesThrough("exec", exec_flags));
  server_->UnpauseConns();

  // Discarding a write transaction clears the queued write flag on the same connection.
  EnqueueMultiCommands(conn_.get(), base_, bev_pair_[1], {{"SET", "k1", "v1"}});
  std::deque<redis::CommandTokens> discard_and_requeue = {{"DISCARD"}, {"MULTI"}, {"GET", "k1"}};
  (void)conn_->ExecuteCommands(&discard_and_requeue);
  ASSERT_TRUE(discard_and_requeue.empty());
  ASSERT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "+OK\r\n+OK\r\n+QUEUED\r\n");
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_TRUE(commandPassesThrough("exec", exec_flags));

  conn_->ResetMultiExec();
  server_->UnpauseConns();
}

TEST_F(ServerClientPauseTest, WriteAndDynamicMultiExecBlockedInWriteMode) {
  redis::CommandTable::Reset();
  constexpr uint64_t exec_flags = redis::kCmdExclusive | redis::kCmdBypassMulti | redis::kCmdSlow;

  auto *cmd_table = redis::CommandTable::Get();
  auto *cfg = storage_->GetConfig();
  const uint64_t fn_flush_flags = (*cmd_table)["function"]->GenerateFlags({"FUNCTION", "FLUSH"}, *cfg);
  const uint64_t fn_list_flags = (*cmd_table)["function"]->GenerateFlags({"FUNCTION", "LIST"}, *cfg);
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_FALSE(commandPassesThrough("function", fn_flush_flags));
  EXPECT_TRUE(commandPassesThrough("function", fn_list_flags));
  server_->UnpauseConns();

  const std::vector<redis::CommandTokens> blocked_cases = {
      {"SET", "k1", "v1"},       {"SCRIPT", "LOAD", "return 1"}, {"FUNCTION", "FLUSH"},        {"HLEN", "h1", "REPAIR"},
      {"EVAL", "return 1", "0"}, {"PUBLISH", "ch", "msg"},       {"MPUBLISH", "ch", "a", "b"}, {"PFCOUNT", "hll"},
  };
  for (const auto &tokens : blocked_cases) {
    server_->UnpauseConns();
    EnqueueMultiCommands(conn_.get(), base_, bev_pair_[1], {tokens, {"GET", "k0"}});
    server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
    EXPECT_FALSE(commandPassesThrough("exec", exec_flags)) << tokens.front();
    EXPECT_FALSE(commandPassesThrough("EXEC", exec_flags)) << tokens.front();
  }

  server_->UnpauseConns();
  (*cmd_table)["mypublish"] = (*cmd_table)["publish"];
  cmd_table->erase("publish");
  EnqueueMultiCommands(conn_.get(), base_, bev_pair_[1], {{"MYPUBLISH", "ch", "msg"}});
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_FALSE(commandPassesThrough("exec", exec_flags));
  redis::CommandTable::Reset();

  const auto orig_encoding = cfg->hash_encoding_mode;
  const auto orig_len_mode = cfg->hash_length_mode;
  cfg->hash_encoding_mode = HashSubkeyEncodingMode::kFieldExpiration;
  cfg->hash_length_mode = HashLengthMode::kAccurate;
  server_->UnpauseConns();
  EnqueueMultiCommands(conn_.get(), base_, bev_pair_[1], {{"HLEN", "h1"}});
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_FALSE(commandPassesThrough("exec", exec_flags));

  cfg->hash_length_mode = HashLengthMode::kApproximate;
  server_->UnpauseConns();
  EnqueueMultiCommands(conn_.get(), base_, bev_pair_[1], {{"HLEN", "h1"}});
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_TRUE(commandPassesThrough("exec", exec_flags));

  cfg->hash_encoding_mode = orig_encoding;
  cfg->hash_length_mode = orig_len_mode;

  // A write command suspended during MULTI enqueue is queued once after UNPAUSE and marks the transaction as write.
  server_->UnpauseConns();
  EnqueueMultiCommands(conn_.get(), base_, bev_pair_[1], {{"GET", "k0"}});
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  std::deque<redis::CommandTokens> deferred_set = {{"SET", "k_def", "v1"}};
  (void)conn_->ExecuteCommands(&deferred_set);
  EXPECT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "");
  EXPECT_TRUE(conn_->IsPaused());
  EXPECT_TRUE(conn_->IsFlagEnabled(redis::Connection::kMultiExec));
  EXPECT_FALSE(conn_->IsMultiError());
  EXPECT_EQ(conn_->GetMultiExecCommands()->size(), 1U);
  ASSERT_EQ(deferred_set.size(), 1U);

  server_->RemovePausedConn(conn_.get());
  server_->UnpauseConns();
  conn_->Unpause();
  (void)conn_->ExecuteCommands(&deferred_set);
  EXPECT_TRUE(deferred_set.empty());
  EXPECT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "+QUEUED\r\n");
  EXPECT_EQ(conn_->GetMultiExecCommands()->size(), 2U);
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  EXPECT_FALSE(commandPassesThrough("exec", exec_flags));
  conn_->ResetMultiExec();

  // In-flight EXEC connections finish atomically without mid-transaction suspension.
  conn_->SetInExec();
  EXPECT_TRUE(commandPassesThrough("set", redis::kCmdWrite));
  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kAll);
  EXPECT_TRUE(commandPassesThrough("get", redis::kCmdReadOnly));
  conn_->ResetMultiExec();
  EXPECT_FALSE(commandPassesThrough("set", redis::kCmdWrite));
  server_->UnpauseConns();
}

TEST_F(ServerClientPauseTest, ExecAbortHonorsWritePauseOnlyWhenWriteWasQueued) {
  redis::CommandTable::Reset();
  bufferevent_enable(bev_pair_[1], EV_READ);

  // Case A: a write command was queued before an enqueue error occurred -> EXEC waits for UNPAUSE,
  // preserves multi_error_, returns -EXECABORT, and clears multi_has_write_cmd_.
  conn_->ResetMultiExec();
  conn_->BecomeAdmin();
  conn_->SetNamespace(kDefaultNamespace);
  (void)ReadPeerWireReplies(base_, bev_pair_[1]);

  std::deque<redis::CommandTokens> bad_write_tx = {{"MULTI"}, {"SET", "abort_k", "v1"}, {"SET", "abort_k"}};
  (void)conn_->ExecuteCommands(&bad_write_tx);
  ASSERT_TRUE(bad_write_tx.empty());
  ASSERT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "+OK\r\n+QUEUED\r\n-ERR wrong number of arguments\r\n");
  EXPECT_TRUE(conn_->IsFlagEnabled(redis::Connection::kMultiExec));
  EXPECT_TRUE(conn_->IsMultiError());
  EXPECT_TRUE(conn_->HasMultiWriteCmd());
  EXPECT_EQ(conn_->GetMultiExecCommands()->size(), 1U);

  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  std::deque<redis::CommandTokens> exec_cmds = {{"EXEC"}};
  (void)conn_->ExecuteCommands(&exec_cmds);
  EXPECT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "");
  EXPECT_TRUE(conn_->IsPaused());
  EXPECT_TRUE(conn_->IsFlagEnabled(redis::Connection::kMultiExec));
  EXPECT_TRUE(conn_->IsMultiError());
  EXPECT_TRUE(conn_->HasMultiWriteCmd());
  ASSERT_EQ(exec_cmds.size(), 1U);

  server_->RemovePausedConn(conn_.get());
  server_->UnpauseConns();
  conn_->Unpause();
  (void)conn_->ExecuteCommands(&exec_cmds);
  EXPECT_TRUE(exec_cmds.empty());
  EXPECT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "-EXECABORT Transaction discarded\r\n");
  EXPECT_FALSE(conn_->IsFlagEnabled(redis::Connection::kMultiExec));
  EXPECT_FALSE(conn_->IsMultiError());
  EXPECT_FALSE(conn_->HasMultiWriteCmd());
  EXPECT_TRUE(conn_->GetMultiExecCommands()->empty());

  redis::String string_db(storage_.get(), kDefaultNamespace);
  engine::Context ctx(storage_.get());
  std::string val;
  EXPECT_TRUE(string_db.Get(ctx, "abort_k", &val).IsNotFound());

  // Case B: only read commands were queued and a malformed write command failed arity before enqueue ->
  // HasMultiWriteCmd() stays false and EXEC returns -EXECABORT immediately during WRITE pause.
  std::deque<redis::CommandTokens> bad_read_tx = {{"MULTI"}, {"GET", "abort_k"}, {"SET", "abort_k"}};
  (void)conn_->ExecuteCommands(&bad_read_tx);
  ASSERT_TRUE(bad_read_tx.empty());
  ASSERT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "+OK\r\n+QUEUED\r\n-ERR wrong number of arguments\r\n");
  EXPECT_TRUE(conn_->IsMultiError());
  EXPECT_FALSE(conn_->HasMultiWriteCmd());

  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
  exec_cmds = {{"EXEC"}};
  (void)conn_->ExecuteCommands(&exec_cmds);
  EXPECT_FALSE(conn_->IsPaused());
  EXPECT_TRUE(exec_cmds.empty());
  EXPECT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "-EXECABORT Transaction discarded\r\n");
  EXPECT_FALSE(conn_->IsFlagEnabled(redis::Connection::kMultiExec));
  EXPECT_FALSE(conn_->IsMultiError());
  EXPECT_FALSE(conn_->HasMultiWriteCmd());
  server_->UnpauseConns();
}

namespace {
// Runs `cmd` while holding the conflicting work guard so it blocks at work-guard acquisition,
// triggers a WRITE pause before releasing the guard, and verifies after join() via empty-namespace
// initialization that execution crossed the pre-lock check and hit the post-lock pause re-check.
template <typename PrepareFn>
void RunCommandWaitingOnWorkGuardUntilPostLockPaused(Server *server, redis::Connection *conn, event_base *base,
                                                     bufferevent *peer_bev, const redis::CommandTokens &cmd,
                                                     bool hold_shared_guard_on_main, PrepareFn &&prepare_attempt,
                                                     std::deque<redis::CommandTokens> *paused_out) {
  bufferevent_enable(peer_bev, EV_READ);
  bool reached_post_lock = false;
  for (int attempt = 0; attempt < 20 && !reached_post_lock; ++attempt) {
    server->UnpauseConns();
    prepare_attempt();
    (void)ReadPeerWireReplies(base, peer_bev);
    conn->SetNamespace("");
    conn->BecomeUser();

    *paused_out = {cmd};
    std::shared_lock<std::shared_mutex> shared_guard;
    std::unique_lock<std::shared_mutex> excl_guard;
    if (hold_shared_guard_on_main) {
      shared_guard = server->WorkConcurrencyGuard();
    } else {
      excl_guard = server->WorkExclusivityGuard();
    }

    std::promise<void> started_promise;
    auto started_future = started_promise.get_future();
    std::thread worker([&] {
      started_promise.set_value();
      (void)conn->ExecuteCommands(paused_out);
    });

    started_future.wait();
    std::this_thread::sleep_for(std::chrono::milliseconds(15 + attempt * 5));

    server->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kWrite);
    if (hold_shared_guard_on_main) {
      shared_guard.unlock();
    } else {
      excl_guard.unlock();
    }
    worker.join();

    ASSERT_EQ(ReadPeerWireReplies(base, peer_bev), "");
    ASSERT_TRUE(conn->IsPaused());
    ASSERT_EQ(paused_out->size(), 1U);
    ASSERT_EQ(paused_out->front(), cmd);

    if (conn->IsAdmin() && conn->GetNamespace() == kDefaultNamespace) {
      reached_post_lock = true;
    } else {
      server->RemovePausedConn(conn);
      server->UnpauseConns();
      conn->Unpause();
      conn->ResetMultiExec();
    }
  }
  ASSERT_TRUE(reached_post_lock) << cmd.front() << " never reached post-lock pause re-check across retries";
}
}  // namespace

TEST_F(ServerClientPauseTest, ExecWaitingOnExclusivityHonorsConcurrentWritePause) {
  redis::CommandTable::Reset();
  ASSERT_TRUE(storage_->GetConfig()->requirepass.empty());

  std::deque<redis::CommandTokens> to_process;
  RunCommandWaitingOnWorkGuardUntilPostLockPaused(
      server_.get(), conn_.get(), base_, bev_pair_[1], {"EXEC"}, /*hold_shared_guard_on_main=*/true,
      [&] { EnqueueMultiCommands(conn_.get(), base_, bev_pair_[1], {{"SET", "race_pause_k", "v1"}}); }, &to_process);
  EXPECT_TRUE(conn_->IsFlagEnabled(redis::Connection::kMultiExec));

  redis::String string_db(storage_.get(), kDefaultNamespace);
  engine::Context pre_ctx(storage_.get());
  std::string got_val;
  EXPECT_TRUE(string_db.Get(pre_ctx, "race_pause_k", &got_val).IsNotFound());

  server_->RemovePausedConn(conn_.get());
  server_->UnpauseConns();
  conn_->Unpause();
  (void)conn_->ExecuteCommands(&to_process);
  EXPECT_TRUE(to_process.empty());
  EXPECT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "*1\r\n+OK\r\n");

  engine::Context post_ctx(storage_.get());
  ASSERT_TRUE(string_db.Get(post_ctx, "race_pause_k", &got_val).ok());
  EXPECT_EQ(got_val, "v1");
}

TEST_F(ServerClientPauseTest, ExclusiveWriteWaitingOnWorkGuardHonorsConcurrentWritePause) {
  redis::CommandTable::Reset();
  ASSERT_TRUE(storage_->GetConfig()->requirepass.empty());

  redis::String string_db(storage_.get(), kDefaultNamespace);
  {
    engine::Context seed_ctx(storage_.get());
    ASSERT_TRUE(string_db.Set(seed_ctx, "flush_guard_k", "keep").ok());
  }

  std::deque<redis::CommandTokens> flush_cmds;
  RunCommandWaitingOnWorkGuardUntilPostLockPaused(
      server_.get(), conn_.get(), base_, bev_pair_[1], {"FLUSHDB"}, /*hold_shared_guard_on_main=*/true,
      [&] { conn_->ResetMultiExec(); }, &flush_cmds);

  {
    engine::Context check_ctx(storage_.get());
    std::string val;
    ASSERT_TRUE(string_db.Get(check_ctx, "flush_guard_k", &val).ok());
    EXPECT_EQ(val, "keep");
  }
  server_->RemovePausedConn(conn_.get());
  server_->UnpauseConns();
  conn_->Unpause();
  (void)conn_->ExecuteCommands(&flush_cmds);
  EXPECT_TRUE(flush_cmds.empty());
  EXPECT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "+OK\r\n");
  {
    engine::Context post_ctx(storage_.get());
    std::string val;
    EXPECT_TRUE(string_db.Get(post_ctx, "flush_guard_k", &val).IsNotFound());
  }
}

TEST_F(ServerClientPauseTest, SharedWriteWaitingOnWorkGuardHonorsConcurrentWritePause) {
  redis::CommandTable::Reset();
  ASSERT_TRUE(storage_->GetConfig()->requirepass.empty());

  std::deque<redis::CommandTokens> set_cmds;
  RunCommandWaitingOnWorkGuardUntilPostLockPaused(
      server_.get(), conn_.get(), base_, bev_pair_[1], {"SET", "shared_guard_k", "v2"},
      /*hold_shared_guard_on_main=*/false, [&] { conn_->ResetMultiExec(); }, &set_cmds);

  redis::String string_db(storage_.get(), kDefaultNamespace);
  {
    engine::Context pre_ctx(storage_.get());
    std::string val;
    EXPECT_TRUE(string_db.Get(pre_ctx, "shared_guard_k", &val).IsNotFound());
  }
  server_->RemovePausedConn(conn_.get());
  server_->UnpauseConns();
  conn_->Unpause();
  (void)conn_->ExecuteCommands(&set_cmds);
  EXPECT_TRUE(set_cmds.empty());
  EXPECT_EQ(ReadPeerWireReplies(base_, bev_pair_[1]), "+OK\r\n");
  {
    engine::Context post_ctx(storage_.get());
    std::string val;
    ASSERT_TRUE(string_db.Get(post_ctx, "shared_guard_k", &val).ok());
    EXPECT_EQ(val, "v2");
  }
}
