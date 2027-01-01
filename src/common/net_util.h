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

// The subnet parsing and matching helpers are modified from Valkey 9.2.0
// (anetParseSubnet/anetMatchIpSubnet in src/anet.c and parseSubnetList in
// src/networking.c), which is licensed under the BSD-3-Clause license.
// See licenses/LICENSE-valkey.txt for the license text.

#pragma once

#include <netinet/in.h>

#include <string_view>
#include <vector>

#include "status.h"

namespace util {

// An IPv4 or IPv6 subnet in CIDR notation. IPv4-mapped IPv6 subnets are
// normalized to IPv4 when parsed.
struct Subnet {
  int family = AF_INET;  // AF_INET or AF_INET6
  in_addr ipv4{};
  in6_addr ipv6{};
  int prefix_len = 0;
};

// Parses a subnet in CIDR notation (e.g. "192.168.1.0/24") or a bare IP
// address, which is treated as /32 (IPv4) or /128 (IPv6).
StatusOr<Subnet> ParseSubnet(std::string_view token);

// Parses a list of subnets separated by spaces, tabs or commas. Empty tokens
// are ignored, so an empty or blank string yields an empty list.
StatusOr<std::vector<Subnet>> ParseSubnetList(std::string_view str);

// Returns true if the IP address matches any of the subnets. An empty or
// unparsable address (e.g. a unix socket peer) never matches.
bool MatchIpSubnet(std::string_view ip, const std::vector<Subnet> &subnets);

}  // namespace util
