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

#include "iresearch/utils/memory/allocator.hpp"
#include "tests/iresearch/tests_shared.hpp"

TEST(DefaultAllocatorTest, AllocateAndFreeRawBuffer) {
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  auto* data = allocator.AllocateData(64);
  ASSERT_NE(data, nullptr);
  allocator.FreeData(data, 64);
}

TEST(DefaultAllocatorTest, GrowRawBuffer) {
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  auto* data = allocator.AllocateData(64);
  ASSERT_NE(data, nullptr);
  data[0] = 23;
  data[63] = 42;
  data = allocator.ReallocateData(data, 64, 128);
  ASSERT_NE(data, nullptr);
  EXPECT_EQ(data[0], 23);
  EXPECT_EQ(data[63], 42);
  allocator.FreeData(data, 128);
}
