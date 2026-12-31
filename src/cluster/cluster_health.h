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

#include <cstdint>
#include <string>
#include <string_view>

// A snapshot of the node health reported by CLUSTERX HEALTH. It's collected
// without taking the works concurrency lock or accessing RocksDB.
struct ClusterHealth {
  int workers_total = 0;
  int workers_stalled = 0;
  int64_t max_worker_heartbeat_lag_ms = 0;
  int64_t oldest_inflight_cmd_ms = 0;
  int64_t cluster_current_epoch = 0;
  bool loading = false;
  bool rocksdb_write_stopped = false;
  uint64_t rocksdb_delayed_write_rate = 0;

  int WorkersHealthy() const { return workers_total - workers_stalled; }

  // "stalled" if no worker is healthy, "degraded" if any worker is stalled or
  // RocksDB writes are stopped or delayed, otherwise "ok".
  std::string_view Status() const;

  // Formats the health as "field:value\r\n" lines, the same as CLUSTER INFO.
  std::string ToString() const;
};
