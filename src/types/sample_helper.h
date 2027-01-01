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

#include <rocksdb/status.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <vector>

/// DrawSamplePositions draws `count` random positions from [0, size) and returns them in ascending order.
///
/// If `unique` is true, the positions are distinct and `count` must not be greater than `size`.
inline std::vector<uint64_t> DrawSamplePositions(bool unique, uint64_t count, uint64_t size, std::mt19937 &gen) {
  std::vector<uint64_t> positions;
  positions.reserve(count);
  if (unique && count > 1) {
    // Selection sampling: keep each position with the probability of (positions still needed) / (positions left),
    // so that every subset of `count` positions is equally likely.
    for (uint64_t i = 0; positions.size() < count; i++) {
      uint64_t needed = count - positions.size();
      if (std::uniform_int_distribution<uint64_t>(0, size - i - 1)(gen) < needed) positions.push_back(i);
    }
  } else {
    std::uniform_int_distribution<uint64_t> dist(0, size - 1);
    for (uint64_t i = 0; i < count; i++) {
      positions.push_back(dist(gen));
    }
    std::sort(positions.begin(), positions.end());
  }
  return positions;
}

/// ExtractRandMemberFromSet is a helper function to extract random elements from a kvrocks structure.
///
/// It decides which positions to sample before scanning, so that the elements which are not sampled are never copied,
/// and the scan can stop at the last sampled position. The complexity is O(N) time and O(count) memory, where N is the
/// number of elements inside the structure.
///
/// `size` is the number of elements recorded in the metadata. It's allowed to be greater than the number of elements
/// that the scan can reach, e.g. expired hash fields are still counted before they are cleaned up.
///
/// `scan_fn(visit)` should call `visit(make_element)` for each element in a fixed order, and stop once it returns
/// false. `make_element()` returns the current element and is only called if the element is sampled.
template <typename ElementType, typename ScanFnType>
rocksdb::Status ExtractRandMemberFromSet(bool unique, uint64_t count, uint64_t size, const ScanFnType &scan_fn,
                                         std::vector<ElementType> *elements) {
  std::mt19937 gen(std::random_device{}());

  elements->clear();
  while (count > 0 && size > 0) {
    if (unique && count >= size) {
      // Requested count is greater than or equal to the number of elements inside the structure
      return scan_fn([&](const auto &make_element) {
        elements->emplace_back(make_element());
        return elements->size() < count;
      });
    }

    const auto positions = DrawSamplePositions(unique, count, size, gen);
    auto next = positions.begin();
    uint64_t scanned = 0;
    elements->reserve(count);
    rocksdb::Status s = scan_fn([&](const auto &make_element) {
      // The same position can be drawn more than once if `unique` is false
      for (; next != positions.end() && *next == scanned; ++next) {
        elements->emplace_back(make_element());
      }
      scanned++;
      return next != positions.end();
    });
    if (!s.ok()) return s;
    if (next == positions.end()) {
      // The elements were collected in the scan order
      std::shuffle(elements->begin(), elements->end(), gen);
      return rocksdb::Status::OK();
    }

    // Some positions are beyond the last element, so draw all of them again from the actual number of elements
    elements->clear();
    size = scanned;
  }
  return rocksdb::Status::OK();
}
