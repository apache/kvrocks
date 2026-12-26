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

// The test cases are ported from Valkey 9.2.0 src/unit/test_anet_subnet.cpp.

#include "common/net_util.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>

#include <cstring>

namespace {

std::vector<util::Subnet> MustParse(std::initializer_list<const char *> tokens) {
  std::vector<util::Subnet> subnets;
  for (const auto *token : tokens) {
    auto subnet = util::ParseSubnet(token);
    EXPECT_TRUE(subnet) << token << ": " << subnet.Msg();
    if (subnet) subnets.emplace_back(*subnet);
  }
  return subnets;
}

util::Subnet MustParseOne(const char *token) {
  auto subnet = util::ParseSubnet(token);
  EXPECT_TRUE(subnet) << token << ": " << subnet.Msg();
  return subnet ? *subnet : util::Subnet{};
}

std::vector<util::Subnet> MustParseList(const char *str) {
  auto subnets = util::ParseSubnetList(str);
  EXPECT_TRUE(subnets) << str << ": " << subnets.Msg();
  return subnets ? *subnets : std::vector<util::Subnet>{};
}

}  // namespace

TEST(NetUtil, ParseSubnetIpv4) {
  auto subnet = MustParseOne("192.168.1.0/24");
  EXPECT_EQ(subnet.family, AF_INET);
  EXPECT_EQ(subnet.prefix_len, 24);
  in_addr expected_ip{};
  inet_pton(AF_INET, "192.168.1.0", &expected_ip);
  EXPECT_EQ(subnet.ipv4.s_addr, expected_ip.s_addr);

  subnet = MustParseOne("10.0.0.0/8");
  EXPECT_EQ(subnet.family, AF_INET);
  EXPECT_EQ(subnet.prefix_len, 8);

  subnet = MustParseOne("192.168.1.5/32");
  EXPECT_EQ(subnet.family, AF_INET);
  EXPECT_EQ(subnet.prefix_len, 32);

  subnet = MustParseOne("0.0.0.0/0");
  EXPECT_EQ(subnet.family, AF_INET);
  EXPECT_EQ(subnet.prefix_len, 0);

  // A bare IPv4 address means /32
  subnet = MustParseOne("192.168.1.1");
  EXPECT_EQ(subnet.family, AF_INET);
  EXPECT_EQ(subnet.prefix_len, 32);
  inet_pton(AF_INET, "192.168.1.1", &expected_ip);
  EXPECT_EQ(subnet.ipv4.s_addr, expected_ip.s_addr);

  for (const auto *invalid : {"1.2.3.4/999", "invalid/24", "1.2.3.4.5/24", "/24", "192.168.1.0/", "192.168.1.0/-1",
                              "192.168.1.0/33", "1.2.3.4/24a", ""}) {
    EXPECT_FALSE(util::ParseSubnet(invalid)) << invalid;
  }
}

TEST(NetUtil, ParseSubnetIpv6) {
  auto subnet = MustParseOne("2001:db8::/32");
  EXPECT_EQ(subnet.family, AF_INET6);
  EXPECT_EQ(subnet.prefix_len, 32);
  in6_addr expected_ip{};
  inet_pton(AF_INET6, "2001:db8::", &expected_ip);
  EXPECT_EQ(memcmp(&subnet.ipv6, &expected_ip, sizeof(in6_addr)), 0);

  subnet = MustParseOne("::1/128");
  EXPECT_EQ(subnet.family, AF_INET6);
  EXPECT_EQ(subnet.prefix_len, 128);

  subnet = MustParseOne("::/0");
  EXPECT_EQ(subnet.family, AF_INET6);
  EXPECT_EQ(subnet.prefix_len, 0);

  // A bare IPv6 address means /128
  subnet = MustParseOne("2001:db8::1");
  EXPECT_EQ(subnet.family, AF_INET6);
  EXPECT_EQ(subnet.prefix_len, 128);
  inet_pton(AF_INET6, "2001:db8::1", &expected_ip);
  EXPECT_EQ(memcmp(&subnet.ipv6, &expected_ip, sizeof(in6_addr)), 0);

  for (const auto *invalid : {"2001:db8::/129", "invalid/64", "2001:db8::/-1"}) {
    EXPECT_FALSE(util::ParseSubnet(invalid)) << invalid;
  }
}

TEST(NetUtil, MatchIpSubnetIpv4) {
  auto subnets = MustParse({"192.168.1.0/24", "10.0.0.0/8", "172.16.0.0/12"});

  EXPECT_TRUE(util::MatchIpSubnet("192.168.1.5", subnets));
  EXPECT_TRUE(util::MatchIpSubnet("10.254.0.1", subnets));
  EXPECT_TRUE(util::MatchIpSubnet("172.16.10.20", subnets));
  EXPECT_TRUE(util::MatchIpSubnet("172.31.255.254", subnets));

  EXPECT_FALSE(util::MatchIpSubnet("192.168.2.5", subnets));
  EXPECT_FALSE(util::MatchIpSubnet("11.0.0.1", subnets));
  EXPECT_FALSE(util::MatchIpSubnet("172.32.0.1", subnets));
  EXPECT_FALSE(util::MatchIpSubnet("invalid-ip", subnets));
}

TEST(NetUtil, MatchIpSubnetIpv6) {
  auto subnets = MustParse({"2001:db8::/32", "::1/128", "fe80::/10"});

  EXPECT_TRUE(util::MatchIpSubnet("2001:db8:abcd::1", subnets));
  EXPECT_TRUE(util::MatchIpSubnet("::1", subnets));
  EXPECT_TRUE(util::MatchIpSubnet("fe80::1ff:fe23:4567:890a", subnets));

  EXPECT_FALSE(util::MatchIpSubnet("2001:db9::1", subnets));
  EXPECT_FALSE(util::MatchIpSubnet("::2", subnets));
  EXPECT_FALSE(util::MatchIpSubnet("fec0::1", subnets));
  EXPECT_FALSE(util::MatchIpSubnet("invalid-ip", subnets));
}

TEST(NetUtil, MatchIpSubnetEdgeCases) {
  auto any_v4 = MustParse({"0.0.0.0/0"});
  auto any_v6 = MustParse({"::/0"});

  EXPECT_TRUE(util::MatchIpSubnet("192.168.1.1", any_v4));
  EXPECT_TRUE(util::MatchIpSubnet("8.8.8.8", any_v4));
  EXPECT_FALSE(util::MatchIpSubnet("::1", any_v4));

  EXPECT_TRUE(util::MatchIpSubnet("2001:db8::1", any_v6));
  EXPECT_TRUE(util::MatchIpSubnet("::1", any_v6));
  EXPECT_FALSE(util::MatchIpSubnet("192.168.1.1", any_v6));

  // An empty address (e.g. a unix socket peer) never matches
  auto both = MustParse({"0.0.0.0/0", "::/0"});
  EXPECT_FALSE(util::MatchIpSubnet("", both));
  EXPECT_FALSE(util::MatchIpSubnet("192.168.1.1", {}));
  EXPECT_FALSE(util::MatchIpSubnet("", {}));
}

TEST(NetUtil, Ipv4MappedIpv6DualStack) {
  auto subnets = MustParse({"192.168.1.0/24"});
  EXPECT_TRUE(util::MatchIpSubnet("::ffff:192.168.1.5", subnets));
  EXPECT_FALSE(util::MatchIpSubnet("::ffff:192.168.2.5", subnets));

  // An IPv4-mapped IPv6 subnet is normalized to IPv4
  auto subnet = MustParseOne("::ffff:10.0.0.0/104");
  EXPECT_EQ(subnet.family, AF_INET);
  EXPECT_EQ(subnet.prefix_len, 8);
  std::vector<util::Subnet> mapped{subnet};
  EXPECT_TRUE(util::MatchIpSubnet("10.0.0.5", mapped));
  EXPECT_TRUE(util::MatchIpSubnet("::ffff:10.0.0.5", mapped));
  EXPECT_FALSE(util::MatchIpSubnet("11.0.0.5", mapped));
}

TEST(NetUtil, ParseSubnetList) {
  auto subnets = MustParseList("192.168.1.0/24, 10.0.0.0/8");
  ASSERT_EQ(subnets.size(), 2);
  EXPECT_TRUE(util::MatchIpSubnet("192.168.1.100", subnets));
  EXPECT_TRUE(util::MatchIpSubnet("10.1.2.3", subnets));
  EXPECT_FALSE(util::MatchIpSubnet("172.16.1.1", subnets));

  EXPECT_FALSE(util::ParseSubnetList("192.168.1.0/24, invalid-ip"));

  // Space-, tab- and comma-separated lists; empty tokens are ignored
  subnets = MustParseList(" 192.168.1.0/24 \t10.0.0.0/8,,::1 ,");
  EXPECT_EQ(subnets.size(), 3);
  EXPECT_TRUE(util::MatchIpSubnet("::1", subnets));

  for (const auto *empty : {"", " ", ",", " ,\t, "}) {
    EXPECT_TRUE(MustParseList(empty).empty()) << empty;
  }
}
