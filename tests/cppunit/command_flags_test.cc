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

#include <gtest/gtest.h>

#include "commands/commander.h"

TEST(CommandFlags, ValidateCommandFlags) {
  EXPECT_TRUE(redis::ValidateCommandFlags(redis::kCmdWrite));
  EXPECT_TRUE(redis::ValidateCommandFlags(redis::kCmdNoConcurrencyLock | redis::kCmdLoading | redis::kCmdAdmin));

  auto s = redis::ValidateCommandFlags(redis::kCmdWrite | redis::kCmdNoConcurrencyLock);
  EXPECT_FALSE(s);
  EXPECT_EQ(s.Msg(), "flags 'write' and 'lock-free' can't be combined");
}

TEST(CommandFlags, ParseCommandFlags) {
  EXPECT_EQ(redis::ParseCommandFlags("admin lock-free", "test"), redis::kCmdAdmin | redis::kCmdNoConcurrencyLock);
}

TEST(CommandFlagsDeathTest, WriteAndLockFreeAreRejected) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  // ParseCommandFlags is called when commands are registered, so an invalid attribute
  // aborts at startup, the same way an unknown flag does.
  EXPECT_DEATH(redis::ParseCommandFlags("write lock-free", "test"), "");
  EXPECT_DEATH(redis::ParseCommandFlags("lock-free write", "test"), "");
}
