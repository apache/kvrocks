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

#include "cluster_health.h"

#include <fmt/format.h>

std::string_view ClusterHealth::Status() const {
  if (WorkersHealthy() <= 0) return "stalled";
  if (workers_stalled > 0 || rocksdb_write_stopped || rocksdb_delayed_write_rate > 0) return "degraded";
  return "ok";
}

std::string ClusterHealth::ToString() const {
  return fmt::format(
      "status:{}\r\n"
      "workers_total:{}\r\n"
      "workers_healthy:{}\r\n"
      "workers_stalled:{}\r\n"
      "max_worker_heartbeat_lag_ms:{}\r\n"
      "oldest_inflight_cmd_ms:{}\r\n"
      "cluster_current_epoch:{}\r\n"
      "loading:{}\r\n"
      "rocksdb_write_stopped:{}\r\n"
      "rocksdb_delayed_write_rate:{}\r\n",
      Status(), workers_total, WorkersHealthy(), workers_stalled, max_worker_heartbeat_lag_ms, oldest_inflight_cmd_ms,
      cluster_current_epoch, loading ? 1 : 0, rocksdb_write_stopped ? 1 : 0, rocksdb_delayed_write_rate);
}
