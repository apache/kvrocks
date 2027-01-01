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

#include "client_admission.h"

#include <algorithm>

bool ClientAdmission::Admit(bool is_priority, bool is_new_connection, const Limits &limits) {
  std::lock_guard<std::mutex> guard(mu_);
  int total = total_.load(std::memory_order_relaxed);
  if (total >= limits.max_clients) return false;
  if (is_new_connection && !is_priority && limits.max_reserved > 0 && limits.has_priority_subnets) {
    int normal_limit = std::max(0, limits.max_clients - limits.max_reserved);
    int normal = total - priority_.load(std::memory_order_relaxed);
    if (normal >= normal_limit) return false;
  }
  total_.store(total + 1, std::memory_order_relaxed);
  if (is_priority) priority_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

void ClientAdmission::Release(bool is_priority) {
  std::lock_guard<std::mutex> guard(mu_);
  total_.fetch_sub(1, std::memory_order_relaxed);
  if (is_priority) priority_.fetch_sub(1, std::memory_order_relaxed);
}
