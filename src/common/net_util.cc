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

// Modified from Valkey 9.2.0 (BSD-3-Clause), see net_util.h.

#include "net_util.h"

#include <arpa/inet.h>
#include <fmt/format.h>

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>

namespace util {

namespace {

// Copies the embedded IPv4 address out of an IPv4-mapped IPv6 address.
in_addr V4MappedToV4(const in6_addr &addr) {
  in_addr v4{};
  memcpy(&v4.s_addr, &addr.s6_addr[12], sizeof(v4.s_addr));
  return v4;
}

}  // namespace

StatusOr<Subnet> ParseSubnet(std::string_view token) {
  auto slash = token.find('/');
  size_t ip_len = slash == std::string_view::npos ? token.size() : slash;
  if (ip_len == 0 || ip_len >= INET6_ADDRSTRLEN) {
    return {Status::NotOK, fmt::format("Invalid IP address length in subnet token: {}", token)};
  }

  std::string ip_part(token.substr(0, ip_len));
  int family = ip_part.find(':') != std::string::npos ? AF_INET6 : AF_INET;
  long max_prefix = family == AF_INET ? 32 : 128;
  long prefix = max_prefix;

  if (slash != std::string_view::npos) {
    std::string prefix_str(token.substr(slash + 1));
    char *end = nullptr;
    errno = 0;
    prefix = strtol(prefix_str.c_str(), &end, 10);
    if (end == prefix_str.c_str() || *end != '\0' || errno != 0 || prefix < 0 || prefix > max_prefix) {
      return {Status::NotOK, fmt::format("Invalid prefix length in subnet token: {}", token)};
    }
  }

  Subnet subnet;
  if (family == AF_INET) {
    if (inet_pton(AF_INET, ip_part.c_str(), &subnet.ipv4) != 1) {
      return {Status::NotOK, fmt::format("Invalid IPv4 address: {}", ip_part)};
    }
  } else {
    if (inet_pton(AF_INET6, ip_part.c_str(), &subnet.ipv6) != 1) {
      return {Status::NotOK, fmt::format("Invalid IPv6 address: {}", ip_part)};
    }
    if (IN6_IS_ADDR_V4MAPPED(&subnet.ipv6)) {
      family = AF_INET;
      subnet.ipv4 = V4MappedToV4(subnet.ipv6);
      subnet.ipv6 = {};
      prefix = prefix > 96 ? prefix - 96 : 0;
    }
  }

  subnet.family = family;
  subnet.prefix_len = static_cast<int>(prefix);
  return subnet;
}

StatusOr<std::vector<Subnet>> ParseSubnetList(std::string_view str) {
  constexpr std::string_view delimiters = " \t,";

  std::vector<Subnet> subnets;
  size_t pos = 0;
  while (pos < str.size()) {
    auto start = str.find_first_not_of(delimiters, pos);
    if (start == std::string_view::npos) break;
    auto end = str.find_first_of(delimiters, start);
    if (end == std::string_view::npos) end = str.size();

    subnets.emplace_back(GET_OR_RET(ParseSubnet(str.substr(start, end - start))));
    pos = end;
  }
  return subnets;
}

bool MatchIpSubnet(std::string_view ip, const std::vector<Subnet> &subnets) {
  if (ip.empty() || subnets.empty() || ip.size() >= INET6_ADDRSTRLEN) return false;

  std::string ip_str(ip);
  int family = AF_INET;
  in_addr ipv4{};
  in6_addr ipv6{};
  if (ip_str.find(':') != std::string::npos) {
    family = AF_INET6;
    if (inet_pton(AF_INET6, ip_str.c_str(), &ipv6) != 1) return false;
    if (IN6_IS_ADDR_V4MAPPED(&ipv6)) {
      family = AF_INET;
      ipv4 = V4MappedToV4(ipv6);
    }
  } else {
    if (inet_pton(AF_INET, ip_str.c_str(), &ipv4) != 1) return false;
  }

  for (const auto &subnet : subnets) {
    if (subnet.family != family) continue;

    if (family == AF_INET) {
      uint32_t subnet_val = ntohl(subnet.ipv4.s_addr);
      uint32_t ip_val = ntohl(ipv4.s_addr);
      uint32_t mask = subnet.prefix_len == 0 ? 0 : (0xFFFFFFFFU << (32 - subnet.prefix_len));
      if ((ip_val & mask) == (subnet_val & mask)) return true;
    } else {
      int bytes = subnet.prefix_len / 8;
      int bits = subnet.prefix_len % 8;
      if (memcmp(ipv6.s6_addr, subnet.ipv6.s6_addr, bytes) != 0) continue;
      if (bits > 0) {
        auto mask = static_cast<uint8_t>(0xFF << (8 - bits));
        if ((ipv6.s6_addr[bytes] & mask) != (subnet.ipv6.s6_addr[bytes] & mask)) continue;
      }
      return true;
    }
  }
  return false;
}

}  // namespace util
