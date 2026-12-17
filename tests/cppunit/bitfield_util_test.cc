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

#include "common/bitfield_util.h"

#include <gtest/gtest.h>

#include <cstring>
#include <limits>
#include <vector>

#include "common/encoding.h"

TEST(BitfieldUtil, Get) {
  std::vector<uint8_t> big_endian_bitmap{0x00, 0xff, 0x00, 0xff, 0x00, 0xff, 0x00, 0xff};
  std::vector<uint8_t> little_endian_bitmap(big_endian_bitmap);
  std::reverse(little_endian_bitmap.begin(), little_endian_bitmap.end());

  ArrayBitfieldBitmap bitfield(0);
  auto s = bitfield.Set(0, big_endian_bitmap.size(), big_endian_bitmap.data());

  for (uint8_t bits = 16; bits < 64; bits *= 2) {
    for (uint64_t offset = 0; bits + offset <= big_endian_bitmap.size() * 8; offset += bits) {
      uint64_t value = bitfield.GetUnsignedBitfield(offset, bits).GetValue();
      if (IsBigEndian()) {
        EXPECT_EQ(0, memcmp(&value, big_endian_bitmap.data(), bits / 8));
      } else {
        EXPECT_EQ(0, memcmp(&value, little_endian_bitmap.data(), bits / 8));
      }
    }
  }
}

TEST(BitfieldUtil, GetSignedBitfield) {
  for (int64_t expected : {int64_t{-5000}, int64_t{-1}, std::numeric_limits<int64_t>::min(), int64_t{5000},
                           std::numeric_limits<int64_t>::max()}) {
    ArrayBitfieldBitmap bitfield(0);
    ASSERT_TRUE(bitfield.SetBitfield(0, 64, static_cast<uint64_t>(expected)).IsOK());
    EXPECT_EQ(expected, bitfield.GetSignedBitfield(0, 64).GetValue());
  }

  ArrayBitfieldBitmap bitfield(0);
  ASSERT_TRUE(bitfield.SetBitfield(0, 64, static_cast<uint64_t>(int64_t{-5000})).IsOK());
  EXPECT_EQ(-5000, bitfield.GetSignedBitfield(1, 63).GetValue());
  EXPECT_EQ(-5000, bitfield.GetSignedBitfield(48, 16).GetValue());
  EXPECT_EQ(-1, bitfield.GetSignedBitfield(0, 8).GetValue());
}
