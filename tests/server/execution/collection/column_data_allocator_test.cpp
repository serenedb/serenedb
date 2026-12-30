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

#include <gtest/gtest.h>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/execution/collection/column_data_allocator.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"

namespace duckdb {
namespace {

TEST(ColumnDataAllocatorTest, CopyKeepsTheBufferManager) {
  auto& buffers = irs::Runtime::Get().Buffers();
  ColumnDataAllocator original{buffers};
  ColumnDataAllocator copy{original};

  ASSERT_EQ(copy.GetType(), ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
  EXPECT_EQ(&copy.GetBufferManager(), &buffers);
  EXPECT_EQ(&copy.GetAllocator(), &buffers.GetBufferAllocator());
}

}  // namespace
}  // namespace duckdb
