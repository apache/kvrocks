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

#include "server/client_admission.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <thread>
#include <vector>

namespace {

ClientAdmission::Limits MakeLimits(int max_clients, int max_reserved, bool has_priority_subnets = true) {
  ClientAdmission::Limits limits;
  limits.max_clients = max_clients;
  limits.max_reserved = max_reserved;
  limits.has_priority_subnets = has_priority_subnets;
  return limits;
}

}  // namespace

TEST(ClientAdmission, CapsNormalAndTotalClients) {
  ClientAdmission admission;
  auto limits = MakeLimits(5, 2);
  for (int i = 0; i < 3; i++) EXPECT_TRUE(admission.Admit(false, true, limits));
  EXPECT_FALSE(admission.Admit(false, true, limits));
  EXPECT_TRUE(admission.Admit(true, true, limits));
  EXPECT_TRUE(admission.Admit(true, true, limits));
  EXPECT_FALSE(admission.Admit(true, true, limits));
  EXPECT_EQ(admission.Total(), 5);
  EXPECT_EQ(admission.Priority(), 2);

  admission.Release(false);
  EXPECT_TRUE(admission.Admit(false, true, limits));
  admission.Release(true);
  EXPECT_FALSE(admission.Admit(false, true, limits));
  EXPECT_EQ(admission.Total(), 4);
  EXPECT_EQ(admission.Priority(), 1);
}

TEST(ClientAdmission, NoNormalCapWithoutReservedOrSubnets) {
  ClientAdmission no_subnets;
  for (int i = 0; i < 5; i++) EXPECT_TRUE(no_subnets.Admit(false, true, MakeLimits(5, 2, false)));
  EXPECT_FALSE(no_subnets.Admit(false, true, MakeLimits(5, 2, false)));

  ClientAdmission no_reserved;
  for (int i = 0; i < 5; i++) EXPECT_TRUE(no_reserved.Admit(false, true, MakeLimits(5, 0)));
  EXPECT_FALSE(no_reserved.Admit(false, true, MakeLimits(5, 0)));
}

TEST(ClientAdmission, ReservedAtLeastMaxClientsRefusesNormalClients) {
  ClientAdmission admission;
  auto limits = MakeLimits(5, 5);
  EXPECT_FALSE(admission.Admit(false, true, limits));
  EXPECT_TRUE(admission.Admit(true, true, limits));
  EXPECT_EQ(admission.Total(), 1);
}

TEST(ClientAdmission, MigrationIsCheckedAgainstTotalOnly) {
  ClientAdmission admission;
  for (int i = 0; i < 3; i++) EXPECT_TRUE(admission.Admit(false, true, MakeLimits(5, 2)));
  // maxclients-reserved raised: new normal clients are refused, migrated ones aren't.
  auto limits = MakeLimits(5, 4);
  EXPECT_FALSE(admission.Admit(false, true, limits));
  admission.Release(false);
  EXPECT_TRUE(admission.Admit(false, false, limits));
  EXPECT_TRUE(admission.Admit(false, false, limits));
  EXPECT_TRUE(admission.Admit(false, false, limits));
  EXPECT_FALSE(admission.Admit(false, false, limits));
  EXPECT_EQ(admission.Total(), 5);
}

// All threads admit at once and never release: whatever the interleaving, at most
// max_clients - max_reserved normal clients and max_clients clients in total get in.
TEST(ClientAdmission, ConcurrentAdmissionsNeverOvercommit) {
  constexpr int kThreads = 8;
  constexpr int kAttemptsPerThread = 200;
  constexpr int kMaxClients = 12;
  constexpr int kMaxReserved = 8;
  auto limits = MakeLimits(kMaxClients, kMaxReserved);

  for (int round = 0; round < 200; round++) {
    ClientAdmission admission;
    std::atomic<int> admitted_normal{0};
    std::atomic<int> admitted_priority{0};
    std::atomic<bool> go{false};
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; t++) {
      threads.emplace_back([&, t] {
        while (!go.load()) std::this_thread::yield();
        for (int i = 0; i < kAttemptsPerThread; i++) {
          bool is_priority = (t + i) % 2 == 0;
          if (admission.Admit(is_priority, true, limits)) (is_priority ? admitted_priority : admitted_normal)++;
        }
      });
    }
    go = true;
    for (auto &thread : threads) thread.join();

    EXPECT_LE(admitted_normal.load(), kMaxClients - kMaxReserved);
    EXPECT_EQ(admitted_normal.load() + admitted_priority.load(), kMaxClients);
    EXPECT_EQ(admission.Total(), kMaxClients);
    EXPECT_EQ(admission.Priority(), admitted_priority.load());
  }
}

// Threads keep admitting and releasing a mix of normal and priority clients. The
// test-side counters are raised after a successful Admit() and lowered before
// Release(), so they never exceed the real counts; their peaks must stay within the caps.
TEST(ClientAdmission, ConcurrentChurnStaysWithinLimits) {
  constexpr int kThreads = 8;
  constexpr int kIterations = 20000;
  constexpr int kMaxClients = 12;
  constexpr int kMaxReserved = 8;
  auto limits = MakeLimits(kMaxClients, kMaxReserved);

  ClientAdmission admission;
  std::atomic<int> held_normal{0};
  std::atomic<int> held_total{0};
  std::atomic<int> peak_normal{0};
  std::atomic<int> peak_total{0};
  auto update_peak = [](std::atomic<int> &peak, int value) {
    int prev = peak.load();
    while (value > prev && !peak.compare_exchange_weak(prev, value)) {
    }
  };

  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; t++) {
    threads.emplace_back([&, t] {
      std::vector<bool> held;
      for (int i = 0; i < kIterations; i++) {
        bool is_priority = (t * 7 + i) % 3 == 0;
        if ((i % 4 == 3 || held.size() >= 3) && !held.empty()) {
          bool was_priority = held.back();
          held.pop_back();
          if (!was_priority) held_normal--;
          held_total--;
          admission.Release(was_priority);
        } else if (admission.Admit(is_priority, true, limits)) {
          held.push_back(is_priority);
          if (!is_priority) update_peak(peak_normal, ++held_normal);
          update_peak(peak_total, ++held_total);
        }
      }
      for (bool was_priority : held) {
        if (!was_priority) held_normal--;
        held_total--;
        admission.Release(was_priority);
      }
    });
  }
  for (auto &thread : threads) thread.join();

  EXPECT_LE(peak_normal.load(), kMaxClients - kMaxReserved);
  EXPECT_LE(peak_total.load(), kMaxClients);
  EXPECT_EQ(admission.Total(), 0);
  EXPECT_EQ(admission.Priority(), 0);
}
