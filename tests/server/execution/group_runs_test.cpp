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

#include <cstdint>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/group_runs.hpp"

TEST(GroupRunsTest, EqualNeighboursBehindASelectionAreOneRun) {
  constexpr duckdb::idx_t kRun = 100;
  duckdb::Vector keys{duckdb::LogicalType::INTEGER, STANDARD_VECTOR_SIZE};
  auto* data = duckdb::FlatVector::GetDataMutable<int32_t>(keys);
  duckdb::SelectionVector kept{STANDARD_VECTOR_SIZE};
  duckdb::idx_t count = 0;
  for (duckdb::idx_t row = 0; row != STANDARD_VECTOR_SIZE; ++row) {
    const bool keeps = row % 16 != 15;
    data[row] = keeps ? static_cast<int32_t>(count / kRun) : -1;
    kept.set_index(count, row);
    count += keeps;
  }
  for (const bool knows_size : {false, true}) {
    SCOPED_TRACE(knows_size);
    duckdb::FlatVector::SetSize(keys, knows_size ? STANDARD_VECTOR_SIZE : 0);
    duckdb::DataChunk chunk;
    chunk.InitializeEmpty({duckdb::LogicalType::INTEGER});
    chunk.data[0].Slice(keys, kept, count);
    chunk.SetChildCardinality(count);
    duckdb::GroupRuns runs;
    ASSERT_TRUE(runs.Mark(chunk, count / 2));
    ASSERT_EQ(runs.count, (count + kRun - 1) / kRun);
    for (duckdb::idx_t run = 0; run != runs.count; ++run) {
      EXPECT_EQ(runs.starts.get_index(run), run * kRun);
    }
  }
}
