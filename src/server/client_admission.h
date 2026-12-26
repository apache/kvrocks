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

#pragma once

#include <atomic>
#include <mutex>

// Counts connected clients and decides whether a new or migrated client may be
// admitted. The check and the count change happen under one mutex, so concurrent
// admissions on several workers can never push the normal or total count past its
// limit. The counts are atomics so that readers (INFO) don't take the mutex.
class ClientAdmission {
 public:
  struct Limits {
    int max_clients = 0;
    int max_reserved = 0;
    bool has_priority_subnets = false;
  };

  // Counts the client and returns true if the limits allow it, same as Valkey:
  // 1. Total clients can never exceed max_clients.
  // 2. If max_reserved > 0 and priority subnets are set, new normal clients are
  //    capped at max(0, max_clients - max_reserved).
  // 3. Priority clients can use connections up to max_clients.
  // A migration between workers (is_new_connection false) is checked against the
  // total only, so already-admitted clients aren't closed when the cap shrinks.
  bool Admit(bool is_priority, bool is_new_connection, const Limits &limits);
  void Release(bool is_priority);

  int Total() const { return total_.load(std::memory_order_relaxed); }
  int Priority() const { return priority_.load(std::memory_order_relaxed); }

 private:
  std::mutex mu_;
  // Only written under mu_.
  std::atomic<int> total_{0};
  std::atomic<int> priority_{0};
};
