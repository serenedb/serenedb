////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "gtest/gtest.h"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/utils/system/process_util.hpp"

namespace {

TEST(ProcessUtilTest, UnverifiableProcessIdsAreTreatedAsLive) {
  using duckdb::ProcessUtil;
  const auto pid = ProcessUtil::CurrentProcessId();
  ASSERT_GT(pid, 0);
  EXPECT_TRUE(ProcessUtil::ProcessIsRunning(pid));
  EXPECT_TRUE(ProcessUtil::ProcessIsRunning(0));
  EXPECT_TRUE(ProcessUtil::ProcessIsRunning(-1));

  duckdb::LocalFileSystem fs;
  EXPECT_NO_THROW(ProcessUtil::GetProcessDescription(fs, pid));
  EXPECT_NO_THROW(ProcessUtil::GetProcessDescription(fs, 0));
}

}  // namespace
