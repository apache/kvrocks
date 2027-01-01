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

#include "cluster/cluster.h"

#include <fmt/core.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <vector>

#include "cluster/cluster_defs.h"
#include "cluster/slot_migrate.h"
#include "commands/commander.h"
#include "server/server.h"
#include "storage/redis_metadata.h"
#include "test_base.h"
#include "types/redis_string.h"

class ClusterTest : public TestBase {
 protected:
  explicit ClusterTest() = default;
  ~ClusterTest() override = default;
};

TEST_F(ClusterTest, CluseterSetNodes) {
  Status s;

  auto config = storage_->GetConfig();
  // don't start workers
  config->workers = 0;
  Server server(storage_.get(), config);
  // we don't need the server resource, so just stop it once it's started
  server.Stop();
  server.Join();

  Cluster cluster(&server, {"127.0.0.1"}, 3002);

  const std::string invalid_fields =
      "07c37dfeb235213a872192d90877d0cd55635b91 127.0.0.1 30004 "
      "slave";
  s = cluster.SetClusterNodes(invalid_fields, 1, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Invalid cluster nodes info");

  const std::string invalid_node_id =
      "07c37dfeb235213a872192d90877d0cd55635b9 127.0.0.1 30004 "
      "slave 07c37dfeb235213a872192d90877d0cd55635b92";
  s = cluster.SetClusterNodes(invalid_node_id, 1, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Invalid cluster node id");

  const std::string invalid_port =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 unknown "
      "master 07c37dfeb235213a872192d90877d0cd55635b91 5461-10922";
  s = cluster.SetClusterNodes(invalid_port, 1, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Invalid cluster node port");

  const std::string slave_has_no_master =
      "07c37dfeb235213a872192d90877d0cd55635b91 127.0.0.1 30004 "
      "slave -";
  s = cluster.SetClusterNodes(slave_has_no_master, 1, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Invalid cluster node id");

  const std::string master_has_master =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master 07c37dfeb235213a872192d90877d0cd55635b91 5461-10922";
  s = cluster.SetClusterNodes(master_has_master, 1, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Invalid cluster node id");

  const std::string invalid_slot_range =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 5461-0";
  s = cluster.SetClusterNodes(invalid_slot_range, 1, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Slot is out of range");

  const std::string invalid_slot_id =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 54610";
  s = cluster.SetClusterNodes(invalid_slot_id, 1, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Slot is out of range");

  const std::string overlapped_slot_id =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 0-126\n"
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa2 127.0.0.1 30003 "
      "master - 0-16383";
  s = cluster.SetClusterNodes(overlapped_slot_id, 1, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Slot distribution is overlapped");

  const std::string right_nodes =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 0 123-456 789 831 8192-16381 16382 16383";
  s = cluster.SetClusterNodes(right_nodes, 1, false);
  ASSERT_TRUE(s.IsOK());
  ASSERT_TRUE(cluster.GetVersion() == 1);
}

TEST_F(ClusterTest, ClusterSetNodesWithRedisStyleAddress) {
  Status s;

  auto config = storage_->GetConfig();
  // don't start workers
  config->workers = 0;
  Server server(storage_.get(), config);
  // we don't need the server resource, so just stop it once it's started
  server.Stop();
  server.Join();

  Cluster cluster(&server, {"127.0.0.1"}, 3002);

  // master with bus port
  const std::string master_with_bus =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1:30002@40002 "
      "master - 0-16383";
  s = cluster.SetClusterNodes(master_with_bus, 1, false);
  ASSERT_TRUE(s.IsOK());

  // master without bus port
  const std::string master_without_bus =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1:30002 "
      "master - 0-16383";
  s = cluster.SetClusterNodes(master_without_bus, 2, false);
  ASSERT_TRUE(s.IsOK());

  // slave with bus port
  const std::string slave_with_bus =
      "07c37dfeb235213a872192d90877d0cd55635b91 127.0.0.1:30004@40004 "
      "slave 67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1\n"
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1:30002@40002 "
      "master - 0-16383";
  s = cluster.SetClusterNodes(slave_with_bus, 3, false);
  ASSERT_TRUE(s.IsOK());

  // bracketed IPv6 host
  const std::string ipv6_master =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 [::1]:30002 "
      "master - 0-16383";
  s = cluster.SetClusterNodes(ipv6_master, 4, false);
  ASSERT_TRUE(s.IsOK());

  // malformed combined address
  const std::string invalid_combined_address =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1:unknown@40002 "
      "master - 0-16383";
  s = cluster.SetClusterNodes(invalid_combined_address, 5, false);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "Invalid cluster node port");

  // an old-layout line with an IPv6 host must not be mistaken for the
  // combined form (the host contains ':' but fields[2] is the port)
  const std::string ipv6_host_old_format =
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 ::1 30002 "
      "master - 0-16383";
  s = cluster.SetClusterNodes(ipv6_host_old_format, 6, false);
  ASSERT_TRUE(s.IsOK());
}

TEST_F(ClusterTest, CluseterGetNodes) {
  const std::string nodes =
      "07c37dfeb235213a872192d90877d0cd55635b91 127.0.0.1 30004 "
      "slave e7d1eecce10fd6bb5eb35b9f99a514335d9ba9ca\n"
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 5461-10922";
  auto config = storage_->GetConfig();
  // don't start workers
  config->workers = 0;
  Server server(storage_.get(), config);
  // we don't need the server resource, so just stop it once it's started
  server.Stop();
  server.Join();

  Cluster cluster(&server, {"127.0.0.1"}, 30002);
  Status s = cluster.SetClusterNodes(nodes, 1, false);
  ASSERT_TRUE(s.IsOK());

  std::string output_nodes;
  s = cluster.GetClusterNodes(&output_nodes);
  ASSERT_TRUE(s.IsOK());

  std::vector<std::string> vnodes = util::Split(output_nodes, "\n");

  for (const auto &vnode : vnodes) {
    std::vector<std::string> node_fields = util::Split(vnode, " ");

    if (node_fields[0] == "07c37dfeb235213a872192d90877d0cd55635b91") {
      ASSERT_TRUE(node_fields.size() == 8);
      ASSERT_TRUE(node_fields[1] == "127.0.0.1:30004@40004");
      ASSERT_TRUE(node_fields[2] == "slave");
      ASSERT_TRUE(node_fields[3] == "e7d1eecce10fd6bb5eb35b9f99a514335d9ba9ca");
      ASSERT_TRUE(node_fields[6] == "1");
      ASSERT_TRUE(node_fields[7] == "connected");
    } else {
      ASSERT_TRUE(node_fields.size() == 9);
      ASSERT_TRUE(node_fields[1] == "127.0.0.1:30002@40002");
      ASSERT_TRUE(node_fields[2] == "myself,master");
      ASSERT_TRUE(node_fields[3] == "-");
      ASSERT_TRUE(node_fields[6] == "1");
      ASSERT_TRUE(node_fields[7] == "connected");
      ASSERT_TRUE(node_fields[8] == "5461-10922");
    }
  }
}

TEST_F(ClusterTest, CluseterGetSlotInfo) {
  const std::string nodes =
      "07c37dfeb235213a872192d90877d0cd55635b91 127.0.0.1 30004 "
      "slave 67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1\n"
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 5461-10922";

  auto config = storage_->GetConfig();
  // don't start workers
  config->workers = 0;
  Server server(storage_.get(), config);
  // we don't need the server resource, so just stop it once it's started
  server.Stop();
  server.Join();

  Cluster cluster(&server, {"127.0.0.1"}, 30002);
  Status s = cluster.SetClusterNodes(nodes, 1, false);
  ASSERT_TRUE(s.IsOK());

  std::vector<SlotInfo> slots_infos;
  s = cluster.GetSlotsInfo(&slots_infos);
  ASSERT_TRUE(s.IsOK());
  ASSERT_TRUE(slots_infos.size() == 1);
  SlotInfo info = slots_infos[0];
  ASSERT_TRUE(info.start == 5461);
  ASSERT_TRUE(info.end == 10922);
  ASSERT_TRUE(info.nodes.size() == 2);
  ASSERT_TRUE(info.nodes[0].port == 30002);
  ASSERT_TRUE(info.nodes[1].id == "07c37dfeb235213a872192d90877d0cd55635b91");
}

TEST_F(ClusterTest, TestDumpAndLoadClusterNodesInfo) {
  int64_t version = 2;
  const std::string nodes =
      "07c37dfeb235213a872192d90877d0cd55635b91 127.0.0.1 30004 "
      "slave 67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1\n"
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 5461-10922\n"
      "17ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30003 master - 10923-16383";

  auto config = storage_->GetConfig();
  // don't start workers
  config->workers = 0;
  Server server(storage_.get(), config);
  // we don't need the server resource, so just stop it once it's started
  server.Stop();
  server.Join();

  Cluster cluster(&server, {"127.0.0.1"}, 30002);
  Status s = cluster.SetClusterNodes(nodes, version, false);
  ASSERT_TRUE(s.IsOK());

  std::string nodes_filename = "nodes.conf";
  s = cluster.DumpClusterNodes(nodes_filename);
  ASSERT_TRUE(s.IsOK());
  Cluster new_cluster(nullptr, {"127.0.0.1"}, 30002);
  s = new_cluster.LoadClusterNodes(nodes_filename);
  ASSERT_TRUE(s.IsOK());
  ASSERT_EQ(version, new_cluster.GetVersion());
  std::vector<SlotInfo> slots_infos;
  s = new_cluster.GetSlotsInfo(&slots_infos);
  ASSERT_TRUE(s.IsOK());
  ASSERT_EQ(2, slots_infos.size());
  SlotInfo slot0_info = slots_infos[0];
  ASSERT_EQ(5461, slot0_info.start);
  ASSERT_EQ(10922, slot0_info.end);
  ASSERT_EQ(2, slot0_info.nodes.size());
  ASSERT_EQ(30002, slot0_info.nodes[0].port);
  ASSERT_EQ("07c37dfeb235213a872192d90877d0cd55635b91", slot0_info.nodes[1].id);
  SlotInfo slot1_info = slots_infos[1];
  ASSERT_EQ(10923, slot1_info.start);
  ASSERT_EQ(16383, slot1_info.end);
  ASSERT_EQ(1, slot1_info.nodes.size());
  ASSERT_EQ(30003, slot1_info.nodes[0].port);
  ASSERT_EQ("17ed2db8d677e59ec4a4cefb06858cf2a1a89fa1", slot1_info.nodes[0].id);

  unlink(nodes_filename.c_str());
}

TEST_F(ClusterTest, ClusterParseSlotRanges) {
  Status s;

  auto config = storage_->GetConfig();
  // don't start workers
  config->workers = 0;
  Server server(storage_.get(), config);
  // we don't need the server resource, so just stop it once it's started
  server.Stop();
  server.Join();

  Cluster cluster(&server, {"127.0.0.1"}, 3002);
  const std::string node_id = "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1";
  int64_t version = 1;

  const std::string right_nodes = node_id +
                                  " 127.0.0.1 30002 "
                                  "master - 0 123-456 789 831 8192-16381 16382 16383";
  s = cluster.SetClusterNodes(right_nodes, version, false);
  ASSERT_TRUE(s.IsOK());
  ASSERT_TRUE(cluster.GetVersion() == version);
  version++;

  std::vector<SlotRange> slots;

  const std::string t_single_slot = "1234";
  s = redis::CommandTable::ParseSlotRanges(t_single_slot, slots);
  ASSERT_TRUE(s.IsOK());
  s = cluster.SetSlotRanges(slots, node_id, version);
  ASSERT_TRUE(s.IsOK());
  version++;
  slots.clear();

  const std::string t_single_ranges = "1234-1236";
  s = redis::CommandTable::ParseSlotRanges(t_single_ranges, slots);
  ASSERT_TRUE(s.IsOK());
  s = cluster.SetSlotRanges(slots, node_id, version);
  ASSERT_TRUE(s.IsOK());
  version++;
  slots.clear();

  const std::string t_mixed_slot = "10229  16301 4710 3557-8559 ";
  s = redis::CommandTable::ParseSlotRanges(t_mixed_slot, slots);
  ASSERT_TRUE(s.IsOK());
  s = cluster.SetSlotRanges(slots, node_id, version);
  ASSERT_TRUE(s.IsOK());
  version++;
  slots.clear();

  std::string empty_slots;
  s = redis::CommandTable::ParseSlotRanges(empty_slots, slots);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == "No slots to parse.");
  slots.clear();

  std::string space_slots = "    ";
  s = redis::CommandTable::ParseSlotRanges(space_slots, slots);
  ASSERT_FALSE(s.IsOK());
  ASSERT_TRUE(s.Msg() == fmt::format("Invalid slots: `{}`. No slots to parse. "
                                     "Please use spaces to separate slots.",
                                     space_slots));

  std::vector<std::string> error_slots;
  std::string invalid_single_slot = "830849ad";
  std::string unbound_single_slot = "1683093429";
  std::string front_slot_ranges = "-1234-3456";
  std::string back_slot_ranges = "1234-3456-";
  std::string f_single_slot = "-6351";
  std::string overmuch_slot_ranges = "12-34-56";
  std::string f_cond_slot_ranges = "3456-1234";

  error_slots.emplace_back(invalid_single_slot);
  error_slots.emplace_back(unbound_single_slot);
  error_slots.emplace_back(front_slot_ranges);
  error_slots.emplace_back(back_slot_ranges);
  error_slots.emplace_back(f_single_slot);
  error_slots.emplace_back(overmuch_slot_ranges);
  error_slots.emplace_back(f_cond_slot_ranges);

  slots.clear();
  for (int i = 0; i < 2; i++) {
    if (i == 1) {
      for (auto &slot_str : error_slots) {
        slot_str = t_mixed_slot + slot_str;
      }
    }

    s = redis::CommandTable::ParseSlotRanges(error_slots[0], slots);
    ASSERT_FALSE(s.IsOK());
    ASSERT_TRUE(s.Msg() == "Invalid slot id: encounter non-integer characters");
    slots.clear();

    s = redis::CommandTable::ParseSlotRanges(error_slots[1], slots);
    ASSERT_FALSE(s.IsOK());
    ASSERT_TRUE(s.Msg() == "Invalid slot id: out of numeric range");
    slots.clear();

    s = redis::CommandTable::ParseSlotRanges(error_slots[2], slots);
    ASSERT_FALSE(s.IsOK());
    ASSERT_TRUE(s.Msg() == fmt::format("Invalid slot range: `{}`. The character '-' can't appear "
                                       "in the first or last position.",
                                       front_slot_ranges));
    slots.clear();

    s = redis::CommandTable::ParseSlotRanges(error_slots[3], slots);
    ASSERT_FALSE(s.IsOK());
    ASSERT_TRUE(s.Msg() ==
                fmt::format("Invalid slot range: `{}`. The character '-' can't appear in the first or last position.",
                            back_slot_ranges));
    slots.clear();

    s = redis::CommandTable::ParseSlotRanges(error_slots[4], slots);
    ASSERT_FALSE(s.IsOK());
    ASSERT_TRUE(s.Msg() ==
                fmt::format("Invalid slot range: `{}`. The character '-' can't appear in the first or last position.",
                            f_single_slot));
    slots.clear();

    s = redis::CommandTable::ParseSlotRanges(error_slots[5], slots);
    ASSERT_FALSE(s.IsOK());
    ASSERT_TRUE(s.Msg() == fmt::format("Invalid slot range: `{}`. The slot range should be of the form `int1-int2`.",
                                       overmuch_slot_ranges));
    slots.clear();

    s = redis::CommandTable::ParseSlotRanges(error_slots[6], slots);
    ASSERT_FALSE(s.IsOK());
    ASSERT_TRUE(
        s.Msg() ==
        fmt::format(
            "Invalid slot range: `{}`. The slot range `int1-int2` needs to satisfy the condition (int1 <= int2).",
            f_cond_slot_ranges));
    slots.clear();
  }
}

TEST_F(ClusterTest, ClusterSetNodesWithFailFlag) {
  auto config = storage_->GetConfig();
  config->workers = 0;
  Server server(storage_.get(), config);
  server.Stop();
  server.Join();

  Cluster cluster(&server, {"127.0.0.1"}, 30002);

  // "slave,fail" must be accepted as a valid role (same 5-field format as plain "slave")
  const std::string nodes_fail_slave =
      "07c37dfeb235213a872192d90877d0cd55635b91 127.0.0.1 30004 "
      "slave,fail e7d1eecce10fd6bb5eb35b9f99a514335d9ba9ca\n"
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 5461-10922";
  Status s = cluster.SetClusterNodes(nodes_fail_slave, 1, false);
  ASSERT_TRUE(s.IsOK());
  ASSERT_EQ(1, cluster.GetVersion());

  // CLUSTER NODES output must expose the "fail" flag for the failed slave
  std::string output_nodes;
  s = cluster.GetClusterNodes(&output_nodes);
  ASSERT_TRUE(s.IsOK());

  bool found_slave = false;
  for (const auto &vnode : util::Split(output_nodes, "\n")) {
    std::vector<std::string> f = util::Split(vnode, " ");
    if (f[0] == "07c37dfeb235213a872192d90877d0cd55635b91") {
      found_slave = true;
      ASSERT_EQ(8u, f.size());
      ASSERT_EQ("slave,fail", f[2]);
      ASSERT_EQ("e7d1eecce10fd6bb5eb35b9f99a514335d9ba9ca", f[3]);
      ASSERT_EQ("disconnected", f[7]);
    }
  }
  ASSERT_TRUE(found_slave);
}

TEST_F(ClusterTest, ClusterGetNodesOnlineSlaveHasNoFailFlag) {
  auto config = storage_->GetConfig();
  config->workers = 0;
  Server server(storage_.get(), config);
  server.Stop();
  server.Join();

  // Plain "slave" (no fail flag) must not produce a "fail" flag in CLUSTER NODES output
  const std::string nodes =
      "07c37dfeb235213a872192d90877d0cd55635b91 127.0.0.1 30004 "
      "slave e7d1eecce10fd6bb5eb35b9f99a514335d9ba9ca\n"
      "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1 127.0.0.1 30002 "
      "master - 5461-10922";

  Cluster cluster(&server, {"127.0.0.1"}, 30002);
  Status s = cluster.SetClusterNodes(nodes, 1, false);
  ASSERT_TRUE(s.IsOK());

  std::string output_nodes;
  s = cluster.GetClusterNodes(&output_nodes);
  ASSERT_TRUE(s.IsOK());

  bool found_slave = false;
  for (const auto &vnode : util::Split(output_nodes, "\n")) {
    std::vector<std::string> f = util::Split(vnode, " ");
    if (f[0] == "07c37dfeb235213a872192d90877d0cd55635b91") {
      found_slave = true;
      ASSERT_EQ(8u, f.size());
      ASSERT_EQ("slave", f[2]);
    }
  }
  ASSERT_TRUE(found_slave);
}

TEST_F(ClusterTest, GetReplicas) {
  auto config = storage_->GetConfig();
  // don't start workers
  config->workers = 0;
  Server server(storage_.get(), config);
  // we don't need the server resource, so just stop it once it's started
  server.Stop();
  server.Join();

  const std::string nodes =
      "7dbee3d628f04cc5d763b36e92b10533e627a1d0 127.0.0.1 6480 slave 159dde1194ebf5bfc5a293dff839c3d1476f2a49\n"
      "159dde1194ebf5bfc5a293dff839c3d1476f2a49 127.0.0.1 6479 master - 8192-16383\n"
      "bb2e5b3c5282086df51eff6b3e35519aede96fa6 127.0.0.1 6379 master - 0-8191";

  Cluster cluster(&server, {"127.0.0.1"}, 6379);
  Status s = cluster.SetClusterNodes(nodes, 2, false);
  ASSERT_TRUE(s.IsOK());

  auto with_replica = cluster.GetReplicas("159dde1194ebf5bfc5a293dff839c3d1476f2a49");
  ASSERT_TRUE(s.IsOK());

  std::vector<std::string> replicas = util::Split(with_replica.GetValue(), "\n");
  for (const auto &replica : replicas) {
    std::vector<std::string> replica_fields = util::Split(replica, " ");

    ASSERT_TRUE(replica_fields.size() == 8);
    ASSERT_TRUE(replica_fields[0] == "7dbee3d628f04cc5d763b36e92b10533e627a1d0");
    ASSERT_TRUE(replica_fields[1] == "127.0.0.1:6480@16480");
    ASSERT_TRUE(replica_fields[2] == "slave");
    ASSERT_TRUE(replica_fields[3] == "159dde1194ebf5bfc5a293dff839c3d1476f2a49");
    ASSERT_TRUE(replica_fields[7] == "connected");
  }

  auto without_replica = cluster.GetReplicas("bb2e5b3c5282086df51eff6b3e35519aede96fa6");
  ASSERT_TRUE(without_replica.IsOK());
  ASSERT_EQ(without_replica.GetValue(), "");

  auto replica_node = cluster.GetReplicas("7dbee3d628f04cc5d763b36e92b10533e627a1d0");
  ASSERT_FALSE(replica_node.IsOK());
  ASSERT_EQ(replica_node.Msg(), "The node isn't a master");

  auto unknown_node = cluster.GetReplicas("1234567890");
  ASSERT_FALSE(unknown_node.IsOK());
  ASSERT_EQ(unknown_node.Msg(), "Invalid cluster node id");
}

namespace {

std::string MakeKeyForClusterSlot(int target_slot) {
  for (int i = 0;; i++) {
    std::string tag = "c" + std::to_string(i);
    if (GetSlotIdFromKey(tag) == target_slot) {
      return "{" + tag + "}key";
    }
  }
}

struct ClusterDeleteRangeOp {
  uint32_t cf_id;
  std::string begin;
  std::string end;
};

class ClusterDeleteRangeCollector : public rocksdb::WriteBatch::Handler {
 public:
  rocksdb::Status DeleteRangeCF(uint32_t column_family_id, const rocksdb::Slice &begin_key,
                                const rocksdb::Slice &end_key) override {
    ops_.push_back({column_family_id, begin_key.ToString(), end_key.ToString()});
    return rocksdb::Status::OK();
  }

  const std::vector<ClusterDeleteRangeOp> &Ops() const { return ops_; }

 private:
  std::vector<ClusterDeleteRangeOp> ops_;
};

}  // namespace

TEST_F(ClusterTest, SetSlotRangesClearsMigratedSlotsAtomically) {
  auto config = storage_->GetConfig();
  config->workers = 0;
  config->slot_id_encoded = true;

  Server server(storage_.get(), config);
  server.Stop();
  server.Join();
  server.slot_migrator = std::make_unique<SlotMigrator>(&server);

  const std::string node1_id = "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1";
  const std::string node2_id = "17ed2db8d677e59ec4a4cefb06858cf2a1a89fa2";
  const std::string nodes = node1_id + " 127.0.0.1 30002 master - 0-16383\n" + node2_id + " 127.0.0.1 30003 master -";

  Cluster cluster(&server, {"127.0.0.1"}, 30002);
  ASSERT_TRUE(cluster.SetClusterNodes(nodes, 1, false).IsOK());

  redis::String string_db(storage_.get(), kDefaultNamespace);
  const std::vector<int> all_slots = {10, 11, 12, 13, 15, 16, 20};
  for (int slot : all_slots) {
    ASSERT_TRUE(string_db.Set(*ctx_, MakeKeyForClusterSlot(slot), "val").ok());
  }

  ASSERT_TRUE(cluster.SetSlotRangeMigrated({10, 12}, "127.0.0.1:30003").IsOK());
  ASSERT_TRUE(cluster.SetSlotRangeMigrated({15, 16}, "127.0.0.1:30003").IsOK());

  // Reassigning migrated slots to myself_ must not clear data or migrated records.
  auto seq_before_self = storage_->LatestSeqNumber();
  Status s = cluster.SetSlotRanges({{10, 12}}, node1_id, 2);
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  EXPECT_EQ(cluster.GetVersion(), 2);
  EXPECT_EQ(storage_->LatestSeqNumber(), seq_before_self);

  std::string val;
  for (int slot : all_slots) {
    EXPECT_TRUE(string_db.Get(*ctx_, MakeKeyForClusterSlot(slot), &val).ok()) << "slot " << slot;
  }

  // Force the second DeleteRange in the WriteBatch to fail; neither storage nor topology may change.
  config->rocks_db.write_options.write_batch_max_bytes = 50;
  auto seq_before_fail = storage_->LatestSeqNumber();
  s = cluster.SetSlotRanges({{10, 16}}, node2_id, 3);
  ASSERT_FALSE(s.IsOK());
  EXPECT_EQ(cluster.GetVersion(), 2);
  EXPECT_EQ(storage_->LatestSeqNumber(), seq_before_fail);

  std::vector<SlotInfo> slot_infos;
  ASSERT_TRUE(cluster.GetSlotsInfo(&slot_infos).IsOK());
  ASSERT_EQ(slot_infos.size(), 1u);
  EXPECT_EQ(slot_infos[0].start, 0);
  EXPECT_EQ(slot_infos[0].end, kClusterSlots - 1);
  EXPECT_EQ(slot_infos[0].nodes[0].id, node1_id);

  for (int slot : all_slots) {
    EXPECT_TRUE(string_db.Get(*ctx_, MakeKeyForClusterSlot(slot), &val).ok()) << "slot " << slot;
  }

  // Restore limit and retry with unsorted overlapping ranges; all migrated slots clear in one WriteBatch.
  config->rocks_db.write_options.write_batch_max_bytes = 0;
  auto seq_before = storage_->LatestSeqNumber();
  s = cluster.SetSlotRanges({{15, 16}, {10, 14}, {11, 12}}, node2_id, 3);
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  EXPECT_EQ(cluster.GetVersion(), 3);

  ASSERT_TRUE(cluster.GetSlotsInfo(&slot_infos).IsOK());
  ASSERT_EQ(slot_infos.size(), 3u);
  EXPECT_EQ(slot_infos[1].start, 10);
  EXPECT_EQ(slot_infos[1].end, 16);
  EXPECT_EQ(slot_infos[1].nodes[0].id, node2_id);

  ASSERT_TRUE(storage_->WALHasNewData(seq_before + 1));
  std::unique_ptr<rocksdb::TransactionLogIterator> iter;
  ASSERT_TRUE(storage_->GetWALIter(seq_before + 1, &iter).IsOK());

  int batch_count = 0;
  ClusterDeleteRangeCollector collector;
  while (iter->Valid()) {
    auto batch = iter->GetBatch();
    ASSERT_TRUE(batch.writeBatchPtr->Iterate(&collector).ok());
    batch_count++;
    iter->Next();
  }
  ASSERT_EQ(batch_count, 1);

  const std::vector<SlotRange> expected_ranges = {{10, 12}, {15, 16}};
  ASSERT_EQ(collector.Ops().size(), expected_ranges.size());
  for (size_t i = 0; i < expected_ranges.size(); i++) {
    EXPECT_EQ(collector.Ops()[i].cf_id, static_cast<uint32_t>(ColumnFamilyID::Metadata));
    EXPECT_EQ(collector.Ops()[i].begin, ComposeSlotKeyPrefix(kDefaultNamespace, expected_ranges[i].start));
    EXPECT_EQ(collector.Ops()[i].end, ComposeSlotKeyPrefix(kDefaultNamespace, expected_ranges[i].end + 1));
  }

  for (int slot : {10, 11, 12, 15, 16}) {
    EXPECT_TRUE(string_db.Get(*ctx_, MakeKeyForClusterSlot(slot), &val).IsNotFound()) << "slot " << slot;
  }
  for (int slot : {13, 20}) {
    EXPECT_TRUE(string_db.Get(*ctx_, MakeKeyForClusterSlot(slot), &val).ok()) << "slot " << slot;
  }
}

TEST_F(ClusterTest, SetClusterNodesClearsMigratedSlotsAtomically) {
  auto config = storage_->GetConfig();
  config->workers = 0;
  config->slot_id_encoded = true;

  Server server(storage_.get(), config);
  server.Stop();
  server.Join();
  server.slot_migrator = std::make_unique<SlotMigrator>(&server);

  const std::string node1_id = "67ed2db8d677e59ec4a4cefb06858cf2a1a89fa1";
  const std::string node2_id = "17ed2db8d677e59ec4a4cefb06858cf2a1a89fa2";
  const std::string init_nodes =
      node1_id + " 127.0.0.1 30002 master - 0-16383\n" + node2_id + " 127.0.0.1 30003 master -";

  Cluster cluster(&server, {"127.0.0.1"}, 30002);
  ASSERT_TRUE(cluster.SetClusterNodes(init_nodes, 1, false).IsOK());

  redis::String string_db(storage_.get(), kDefaultNamespace);
  for (int slot : {10, 11, 12, 14, 15, 18}) {
    ASSERT_TRUE(string_db.Set(*ctx_, MakeKeyForClusterSlot(slot), "val").ok());
  }

  ASSERT_TRUE(cluster.SetSlotRangeMigrated({10, 11}, "127.0.0.1:30003").IsOK());
  ASSERT_TRUE(cluster.SetSlotRangeMigrated({14, 15}, "127.0.0.1:30003").IsOK());
  ASSERT_TRUE(cluster.SetSlotRangeMigrated({18, 18}, "127.0.0.1:30003").IsOK());

  // Reassign slots 10-15 to node2 while keeping slot 18 on node1.
  const std::string updated_nodes =
      node1_id + " 127.0.0.1 30002 master - 0-9 16-16383\n" + node2_id + " 127.0.0.1 30003 master - 10-15";

  // Force the combined batch to fail; reassigned migrated entries must be kept for retry
  // while slot 18 (still owned by node1) is cleared from migrated_slots_.
  config->rocks_db.write_options.write_batch_max_bytes = 50;
  auto seq_before_fail = storage_->LatestSeqNumber();
  Status s = cluster.SetClusterNodes(updated_nodes, 2, false);
  ASSERT_TRUE(s.IsOK()) << s.Msg();
  EXPECT_EQ(cluster.GetVersion(), 2);
  EXPECT_EQ(storage_->LatestSeqNumber(), seq_before_fail);

  std::string val;
  for (int slot : {10, 11, 12, 14, 15, 18}) {
    EXPECT_TRUE(string_db.Get(*ctx_, MakeKeyForClusterSlot(slot), &val).ok()) << "slot " << slot;
  }

  const auto *get_attr = redis::CommandTable::Get()->at("get");
  EXPECT_TRUE(cluster.CanExecByMySelf(get_attr, {"get", MakeKeyForClusterSlot(18)}, nullptr).IsOK());

  // Restore limit and retry with a higher version; preserved migrated slots clear in one WriteBatch.
  config->rocks_db.write_options.write_batch_max_bytes = 0;
  auto seq_before = storage_->LatestSeqNumber();
  s = cluster.SetClusterNodes(updated_nodes, 3, false);
  ASSERT_TRUE(s.IsOK()) << s.Msg();

  ASSERT_TRUE(storage_->WALHasNewData(seq_before + 1));
  std::unique_ptr<rocksdb::TransactionLogIterator> iter;
  ASSERT_TRUE(storage_->GetWALIter(seq_before + 1, &iter).IsOK());

  int batch_count = 0;
  ClusterDeleteRangeCollector collector;
  while (iter->Valid()) {
    auto batch = iter->GetBatch();
    ASSERT_TRUE(batch.writeBatchPtr->Iterate(&collector).ok());
    batch_count++;
    iter->Next();
  }
  ASSERT_EQ(batch_count, 1);

  const std::vector<SlotRange> expected_ranges = {{10, 11}, {14, 15}};
  ASSERT_EQ(collector.Ops().size(), expected_ranges.size());
  for (size_t i = 0; i < expected_ranges.size(); i++) {
    EXPECT_EQ(collector.Ops()[i].cf_id, static_cast<uint32_t>(ColumnFamilyID::Metadata));
    EXPECT_EQ(collector.Ops()[i].begin, ComposeSlotKeyPrefix(kDefaultNamespace, expected_ranges[i].start));
    EXPECT_EQ(collector.Ops()[i].end, ComposeSlotKeyPrefix(kDefaultNamespace, expected_ranges[i].end + 1));
  }

  for (int slot : {10, 11, 14, 15}) {
    EXPECT_TRUE(string_db.Get(*ctx_, MakeKeyForClusterSlot(slot), &val).IsNotFound()) << "slot " << slot;
  }
  for (int slot : {12, 18}) {
    EXPECT_TRUE(string_db.Get(*ctx_, MakeKeyForClusterSlot(slot), &val).ok()) << "slot " << slot;
  }

  // Subsequent update does not write another clear batch once migrated_slots_ is cleared.
  auto seq_after_retry = storage_->LatestSeqNumber();
  ASSERT_TRUE(cluster.SetClusterNodes(updated_nodes, 4, false).IsOK());
  EXPECT_EQ(storage_->LatestSeqNumber(), seq_after_retry);
}
