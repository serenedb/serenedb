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

#include <iresearch/common/allocator.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/row/tuple_data_collection.hpp>
#include <iresearch/common/types/row/tuple_data_layout.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <string>
#include <vector>

#include "tests_shared.hpp"

TEST(TupleDataCollection, StringRowsAppendedOneAtATimeShareOneChunkPart) {
  auto db = duckdb::DuckDB::CreateEmpty();
  auto& buffer_manager = duckdb::BufferManager::GetBufferManager(*db->instance);
  auto layout = duckdb::make_shared_ptr<duckdb::TupleDataLayout>();
  layout->Initialize({duckdb::LogicalType::VARCHAR},
                     duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  duckdb::TupleDataCollection rows{buffer_manager, layout,
                                   duckdb::MemoryTag::HASH_TABLE};
  duckdb::TupleDataAppendState append_state;
  rows.InitializeAppend(append_state);

  const std::string first_value = "a string that fills the first chunk";
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                   {duckdb::LogicalType::VARCHAR});
  for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
    chunk.data[0].SetValue(i, duckdb::Value{first_value});
  }
  chunk.SetCardinalityUnsafe(STANDARD_VECTOR_SIZE);
  rows.Append(append_state, chunk);

  const std::vector<std::string> values{
    "short",
    "a string longer than twelve bytes",
    "tiny",
    "",
    "another string longer than twelve bytes",
    "a third string longer than twelve bytes"};
  constexpr duckdb::idx_t kRows = 1000;
  duckdb::DataChunk row;
  row.Initialize(duckdb::Allocator::DefaultAllocator(),
                 {duckdb::LogicalType::VARCHAR});
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    row.Reset();
    row.data[0].SetValue(0, duckdb::Value{values[i % values.size()]});
    row.SetCardinalityUnsafe(1);
    rows.Append(append_state, row);
  }
  rows.FinalizePinState(append_state.pin_state);

  duckdb::TupleDataScanState scan_state;
  rows.InitializeScan(scan_state);
  duckdb::DataChunk result;
  rows.InitializeScanChunk(scan_state, result);
  ASSERT_TRUE(rows.Scan(scan_state, result));
  ASSERT_EQ(result.size(), STANDARD_VECTOR_SIZE);
  EXPECT_EQ(result.GetValue(0, STANDARD_VECTOR_SIZE - 1).ToString(),
            first_value);
  ASSERT_TRUE(rows.Scan(scan_state, result));
  ASSERT_EQ(result.size(), kRows);
  EXPECT_EQ(scan_state.chunk_state.chunk_parts.size(), 1);
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(result.GetValue(0, i).ToString(), values[i % values.size()]);
  }
}
