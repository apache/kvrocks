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

#include "types/sample_helper.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <random>
#include <set>
#include <vector>

// Scan the integers in [0, total), and record how many of them were scanned and made.
struct IntegerScanner {
  uint64_t total;
  uint64_t scanned = 0;
  uint64_t made = 0;

  rocksdb::Status Sample(bool unique, uint64_t count, uint64_t recorded_size, std::vector<uint64_t> *elements) {
    scanned = 0;
    made = 0;
    return ExtractRandMemberFromSet<uint64_t>(
        unique, count, recorded_size,
        [this](const auto &visit) {
          for (uint64_t i = 0; i < total; i++) {
            scanned++;
            auto make_element = [this, i] {
              made++;
              return i;
            };
            if (!visit(make_element)) break;
          }
          return rocksdb::Status::OK();
        },
        elements);
  }
};

TEST(SampleHelper, DrawSamplePositions) {
  std::mt19937 gen(0);
  for (uint64_t size : {1, 2, 10, 1000}) {
    for (uint64_t count = 1; count <= size; count = count * 3 + 1) {
      auto positions = DrawSamplePositions(true, count, size, gen);
      EXPECT_EQ(positions.size(), count);
      EXPECT_LT(positions.back(), size);
      EXPECT_TRUE(std::is_sorted(positions.begin(), positions.end()));
      EXPECT_EQ(std::adjacent_find(positions.begin(), positions.end()), positions.end());
    }

    auto positions = DrawSamplePositions(false, size * 2, size, gen);
    EXPECT_EQ(positions.size(), size * 2);
    EXPECT_LT(positions.back(), size);
    EXPECT_TRUE(std::is_sorted(positions.begin(), positions.end()));
  }
}

TEST(SampleHelper, OnlyMakeSampledElements) {
  IntegerScanner scanner{1000};
  std::vector<uint64_t> elements;

  for (uint64_t count : {1, 10, 999}) {
    ASSERT_TRUE(scanner.Sample(true, count, 1000, &elements).ok());
    EXPECT_EQ(elements.size(), count);
    EXPECT_EQ(std::set<uint64_t>(elements.begin(), elements.end()).size(), count);
    EXPECT_EQ(scanner.made, count);
    // Stop at the last sampled element
    EXPECT_EQ(scanner.scanned, *std::max_element(elements.begin(), elements.end()) + 1);
  }

  ASSERT_TRUE(scanner.Sample(false, 10, 1000, &elements).ok());
  EXPECT_EQ(elements.size(), 10);
  EXPECT_EQ(scanner.made, 10);
  EXPECT_EQ(scanner.scanned, *std::max_element(elements.begin(), elements.end()) + 1);

  ASSERT_TRUE(scanner.Sample(true, 0, 1000, &elements).ok());
  EXPECT_TRUE(elements.empty());
  EXPECT_EQ(scanner.scanned, 0);
}

TEST(SampleHelper, RecordedSizeIsGreaterThanActual) {
  std::vector<uint64_t> elements;

  IntegerScanner scanner{10};
  for (int i = 0; i < 100; i++) {
    for (uint64_t count : {1, 5, 10, 15, 20}) {
      ASSERT_TRUE(scanner.Sample(true, count, 20, &elements).ok());
      EXPECT_EQ(elements.size(), std::min<uint64_t>(count, 10));
      EXPECT_EQ(std::set<uint64_t>(elements.begin(), elements.end()).size(), elements.size());
    }
    ASSERT_TRUE(scanner.Sample(false, 15, 20, &elements).ok());
    EXPECT_EQ(elements.size(), 15);
  }

  IntegerScanner empty_scanner{0};
  for (bool unique : {true, false}) {
    ASSERT_TRUE(empty_scanner.Sample(unique, 3, 20, &elements).ok());
    EXPECT_TRUE(elements.empty());
  }
}

TEST(SampleHelper, EveryElementIsEquallyLikely) {
  constexpr int rounds = 10000;
  constexpr uint64_t total = 10;
  IntegerScanner scanner{total};
  std::vector<uint64_t> elements;

  for (bool unique : {true, false}) {
    for (uint64_t count : {1, 3}) {
      for (uint64_t recorded_size : {10, 15}) {
        // How many times each element was returned, and how many times it was the first one in the reply
        std::array<int, total> returned{};
        std::array<int, total> first{};
        for (int i = 0; i < rounds; i++) {
          ASSERT_TRUE(scanner.Sample(unique, count, recorded_size, &elements).ok());
          ASSERT_EQ(elements.size(), count);
          for (auto element : elements) returned[element]++;
          first[elements[0]]++;
        }
        // The tolerance is more than 6 times the standard deviation
        for (uint64_t i = 0; i < total; i++) {
          EXPECT_NEAR(returned[i], rounds * static_cast<double>(count) / total, 350);
          EXPECT_NEAR(first[i], rounds / static_cast<double>(total), 200);
        }
      }
    }
  }
}
