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

#include "server/worker.h"

#include <event2/bufferevent.h>
#include <event2/util.h>
#include <gtest/gtest.h>
#include <sys/socket.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <variant>
#include <vector>

#include "commands/commander.h"
#include "common/time_util.h"
#include "server/redis_connection.h"
#include "server/server.h"
#include "test_base.h"

class WorkerTest : public TestBase {
 protected:
  void SetUp() override {
    config_.port = 0;
    config_.workers = 1;
    server_ = std::make_unique<Server>(storage_.get(), storage_->GetConfig());
    server_->Stop();
    server_->Join();

    worker_ = std::make_unique<Worker>(server_.get(), storage_->GetConfig());
    base_ = event_base_new();
    ASSERT_NE(base_, nullptr);
  }

  void TearDown() override {
    server_->UnpauseConns();
    worker_.reset();
    for (auto *bev : peer_bevs_) {
      bufferevent_free(bev);
    }
    peer_bevs_.clear();
    if (base_ != nullptr) {
      event_base_free(base_);
      base_ = nullptr;
    }
    for (int fd : peer_fds_) {
      evutil_closesocket(fd);
    }
    peer_fds_.clear();
    server_.reset();
  }

  redis::Connection *addSocketConnection() {
    evutil_socket_t fds[2] = {-1, -1};
    EXPECT_EQ(evutil_socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
    evutil_make_socket_nonblocking(fds[0]);
    evutil_make_socket_nonblocking(fds[1]);
    peer_fds_.push_back(fds[1]);

    bufferevent *bev = bufferevent_socket_new(base_, fds[0], BEV_OPT_CLOSE_ON_FREE);
    EXPECT_NE(bev, nullptr);
    auto *conn = new redis::Connection(bev, worker_.get());
    EXPECT_TRUE(worker_->AddConnection(conn).IsOK());
    return conn;
  }

  redis::Connection *addPairConnection() {
    bufferevent *pair[2] = {nullptr, nullptr};
    EXPECT_EQ(bufferevent_pair_new(base_, 0, pair), 0);
    peer_bevs_.push_back(pair[1]);

    auto *conn = new redis::Connection(pair[0], worker_.get());
    EXPECT_TRUE(worker_->AddConnection(conn).IsOK());
    return conn;
  }

  int64_t getClientInfoStat(const std::string &name) const {
    for (const auto &entry : server_->GetClientsInfo()) {
      if (entry.name == name) {
        return std::get<int64_t>(entry.val);
      }
    }
    ADD_FAILURE() << "Client info entry not found: " << name;
    return -1;
  }

  std::unique_ptr<Server> server_;
  std::unique_ptr<Worker> worker_;
  event_base *base_ = nullptr;
  std::vector<int> peer_fds_;
  std::vector<bufferevent *> peer_bevs_;
};

TEST_F(WorkerTest, FreeConnectionByIDCleansUpWatchedKeys) {
  auto *conn = addSocketConnection();
  int fd = conn->GetFD();
  uint64_t id = conn->GetID();

  server_->WatchKey(conn, {"watched_key"});
  worker_->FreeConnectionByID(fd, id);

  EXPECT_TRUE(worker_->GetConnections().empty());
  EXPECT_EQ(getClientInfoStat("connected_clients"), 0);
  server_->UpdateWatchedKeysManually({"watched_key"});
}

TEST_F(WorkerTest, FreeConnectionByIDCleansUpWaitConnection) {
  auto *conn = addSocketConnection();
  int fd = conn->GetFD();
  uint64_t id = conn->GetID();

  server_->BlockOnWait(conn, 100, 1);
  ASSERT_EQ(server_->LargestTargetSeqToWakeup(100), 100U);
  ASSERT_EQ(getClientInfoStat("blocked_clients"), 1);

  worker_->FreeConnectionByID(fd, id);

  EXPECT_TRUE(worker_->GetConnections().empty());
  EXPECT_EQ(server_->LargestTargetSeqToWakeup(100), 0U);
  EXPECT_EQ(getClientInfoStat("blocked_clients"), 0);
  server_->WakeupWaitConnections(100);
}

TEST_F(WorkerTest, FreeConnectionByIDCleansUpPausedConnection) {
  auto *conn = addPairConnection();
  int fd = conn->GetFD();
  uint64_t id = conn->GetID();

  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kAll);
  ASSERT_TRUE(server_->PauseConnIfNeeded(conn, "set", redis::kCmdWrite));
  ASSERT_TRUE(conn->IsPaused());

  worker_->FreeConnectionByID(fd, id);
  EXPECT_TRUE(worker_->GetConnections().empty());

  // Reuse the same (fd, id) without registering conn2 in paused_conns_; a stale
  // paused_conns_ entry from conn would spuriously unpause conn2 on UnpauseConns.
  auto *conn2 = addPairConnection();
  ASSERT_EQ(conn2->GetFD(), fd);
  conn2->SetID(id);
  conn2->Pause();

  server_->UnpauseConns();
  EXPECT_TRUE(conn2->IsPaused());

  worker_->FreeConnection(conn2);
}

TEST_F(WorkerTest, FreeConnectionByIDCleansUpMonitorConnection) {
  auto *conn = addSocketConnection();
  int fd = conn->GetFD();
  uint64_t id = conn->GetID();

  server_->WatchKey(conn, {"monitor_watched_key"});
  worker_->BecomeMonitorConn(conn);
  ASSERT_EQ(getClientInfoStat("connected_clients"), 1);
  ASSERT_EQ(getClientInfoStat("monitor_clients"), 1);

  worker_->FreeConnectionByID(fd, id);

  EXPECT_EQ(getClientInfoStat("connected_clients"), 0);
  EXPECT_EQ(getClientInfoStat("monitor_clients"), 0);
  server_->UpdateWatchedKeysManually({"monitor_watched_key"});
}

TEST_F(WorkerTest, FreeConnectionByIDIgnoresMismatchedID) {
  auto *conn = addSocketConnection();
  int fd = conn->GetFD();
  uint64_t id = conn->GetID();

  worker_->FreeConnectionByID(fd, id + 1);
  EXPECT_EQ(worker_->GetConnections().count(fd), 1U);

  worker_->FreeConnectionByID(fd, id);
  EXPECT_TRUE(worker_->GetConnections().empty());
}

TEST_F(WorkerTest, KickoutIdleClientsSkipsPausedAndCleansUpIdle) {
  auto *paused_conn = addSocketConnection();
  auto *idle_conn = addSocketConnection();
  int paused_fd = paused_conn->GetFD();
  int idle_fd = idle_conn->GetFD();
  uint64_t paused_id = paused_conn->GetID();

  server_->WatchKey(idle_conn, {"idle_watched_key"});
  server_->BlockOnWait(idle_conn, 100, 1);

  server_->PauseConns(util::GetTimeStampMS() + 60000, PauseMode::kAll);
  ASSERT_TRUE(server_->PauseConnIfNeeded(paused_conn, "set", redis::kCmdWrite));
  ASSERT_TRUE(paused_conn->IsPaused());

  while (idle_conn->GetIdleTime() < 2 || paused_conn->GetIdleTime() < 2) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }

  worker_->KickoutIdleClients(2);

  auto conns = worker_->GetConnections();
  EXPECT_EQ(conns.count(idle_fd), 0U);
  ASSERT_EQ(conns.count(paused_fd), 1U);
  EXPECT_TRUE(paused_conn->IsPaused());
  EXPECT_EQ(server_->LargestTargetSeqToWakeup(100), 0U);
  server_->UpdateWatchedKeysManually({"idle_watched_key"});

  server_->UnpauseConns();
  EXPECT_FALSE(paused_conn->IsPaused());

  worker_->KickoutIdleClients(2);
  EXPECT_EQ(worker_->GetConnections().count(paused_fd), 1U);

  worker_->FreeConnectionByID(paused_fd, paused_id);
  EXPECT_TRUE(worker_->GetConnections().empty());
}
