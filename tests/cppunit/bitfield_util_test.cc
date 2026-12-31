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

#include <algorithm>
#include <cstdint>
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

TEST(BitfieldUtil, SignedWrapOverflow) {
  auto run_op = [](BitfieldOperation::Type type, uint8_t bits, int64_t old_value, int64_t op_value) {
    BitfieldOperation op;
    op.type = type;
    op.overflow = BitfieldOverflowBehavior::kWrap;
    op.encoding = BitfieldEncoding::Create(BitfieldEncoding::Type::kSigned, bits).GetValue();
    op.offset = 0;
    op.value = op_value;

    uint64_t new_value = 0;
    auto res = BitfieldOp(op, static_cast<uint64_t>(old_value), &new_value);
    EXPECT_TRUE(res.IsOK());
    EXPECT_TRUE(res.GetValue());
    return CastToSignedWithoutBitChanges(new_value);
  };

  constexpr uint8_t widths[] = {1, 8, 32, 33, 40, 48, 63, 64};
  for (uint8_t bits : widths) {
    int64_t max = bits == 64 ? std::numeric_limits<int64_t>::max() : (int64_t{1} << (bits - 1)) - 1;
    int64_t min = -max - 1;

    EXPECT_EQ(min, run_op(BitfieldOperation::Type::kIncrBy, bits, max, 1)) << "bits=" << static_cast<int>(bits);
    EXPECT_EQ(max, run_op(BitfieldOperation::Type::kIncrBy, bits, min, -1)) << "bits=" << static_cast<int>(bits);

    if (bits < 64) {
      EXPECT_EQ(min, run_op(BitfieldOperation::Type::kSet, bits, 0, max + 1)) << "bits=" << static_cast<int>(bits);
      EXPECT_EQ(max, run_op(BitfieldOperation::Type::kSet, bits, 0, min - 1)) << "bits=" << static_cast<int>(bits);
      EXPECT_EQ(0, run_op(BitfieldOperation::Type::kSet, bits, 0, std::numeric_limits<int64_t>::min()))
          << "bits=" << static_cast<int>(bits);
    }
  }
}
