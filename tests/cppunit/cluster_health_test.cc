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

#include "cluster/cluster_health.h"

#include <gtest/gtest.h>

TEST(ClusterHealth, Status) {
  ClusterHealth health;
  health.workers_total = 4;
  EXPECT_EQ(health.Status(), "ok");

  health.workers_stalled = 1;
  EXPECT_EQ(health.WorkersHealthy(), 3);
  EXPECT_EQ(health.Status(), "degraded");

  health.workers_stalled = 4;
  EXPECT_EQ(health.WorkersHealthy(), 0);
  EXPECT_EQ(health.Status(), "stalled");

  // Stalled takes precedence over RocksDB write stalls
  health.rocksdb_write_stopped = true;
  EXPECT_EQ(health.Status(), "stalled");

  health.workers_stalled = 0;
  EXPECT_EQ(health.Status(), "degraded");

  health.rocksdb_write_stopped = false;
  health.rocksdb_delayed_write_rate = 16 * 1024 * 1024;
  EXPECT_EQ(health.Status(), "degraded");

  health.rocksdb_delayed_write_rate = 0;
  EXPECT_EQ(health.Status(), "ok");

  // Neither loading nor a long running command affects the status
  health.loading = true;
  health.oldest_inflight_cmd_ms = 60000;
  EXPECT_EQ(health.Status(), "ok");

  health.workers_total = 0;
  EXPECT_EQ(health.Status(), "stalled");
}

TEST(ClusterHealth, ToString) {
  ClusterHealth health;
  health.workers_total = 8;
  health.workers_stalled = 1;
  health.max_worker_heartbeat_lag_ms = 1500;
  health.oldest_inflight_cmd_ms = 1499;
  health.cluster_current_epoch = 42;
  health.loading = true;
  health.rocksdb_write_stopped = false;
  health.rocksdb_delayed_write_rate = 1024;

  EXPECT_EQ(health.ToString(),
            "status:degraded\r\n"
            "workers_total:8\r\n"
            "workers_healthy:7\r\n"
            "workers_stalled:1\r\n"
            "max_worker_heartbeat_lag_ms:1500\r\n"
            "oldest_inflight_cmd_ms:1499\r\n"
            "cluster_current_epoch:42\r\n"
            "loading:1\r\n"
            "rocksdb_write_stopped:0\r\n"
            "rocksdb_delayed_write_rate:1024\r\n");
}
