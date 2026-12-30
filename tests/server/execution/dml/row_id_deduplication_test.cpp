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

#include <array>
#include <cstdint>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/dml/row_id_deduplicator.hpp"
#include "server/session/connection.hpp"

namespace duckdb {
namespace {

TEST(RowIdDeduplicationTest, CompositeKeysAcrossChunksIgnoreThePayload) {
  Connection con;
  RowIdDeduplicator ids{*con.context,
                        {LogicalType::VARCHAR, LogicalType::BIGINT}};
  struct Batch {
    const char* first;
    int64_t row;
    const char* second;
    int64_t next;
    size_t count;
    size_t selected;
  };
  constexpr auto kA = "file-a.parquet";
  constexpr auto kB = "file-b.parquet";
  constexpr Batch kBatches[] = {{kA, 0, kA, 0, 1, 0},
                                {kA, 1, kB, 0, 2, 0},
                                {kB, 0, kA, 2, 1, 1},
                                {"file-c.parquet", 0, kA, 2, 1, 0}};
  int32_t payload = 0;
  SelectionVector selected{1};
  for (const auto& batch : kBatches) {
    DataChunk chunk;
    const LogicalType types[] = {LogicalType::INTEGER, LogicalType::VARCHAR,
                                 LogicalType::BIGINT};
    chunk.Initialize(*con.context, types);
    chunk.data[0].Append(Value::INTEGER(++payload));
    chunk.data[0].Append(Value::INTEGER(++payload));
    chunk.data[1].Append(Value{batch.first});
    chunk.data[1].Append(Value{batch.second});
    chunk.data[2].Append(Value::BIGINT(batch.row));
    chunk.data[2].Append(Value::BIGINT(batch.next));
    chunk.SetChildCardinality(2);
    ASSERT_EQ(ids.Register(chunk, 1, selected), batch.count);
    EXPECT_EQ(selected.get_index(0), batch.selected);
    if (batch.count == 2) {
      EXPECT_EQ(selected.get_index(1), 1);
    }
  }
}

TEST(RowIdDeduplicationTest, SlicedCompositeKeysReferToInputPositions) {
  Connection con;
  DataChunk source;
  const std::vector<LogicalType> types{LogicalType::VARCHAR,
                                       LogicalType::BIGINT};
  source.Initialize(*con.context, types);
  for (const auto* path : {"file-a.parquet", "file-b.parquet"}) {
    source.data[0].Append(Value{path});
    source.data[1].Append(Value::BIGINT(0));
  }
  source.SetChildCardinality(2);
  RowIdDeduplicator ids{*con.context, types};
  DataChunk part;
  part.InitializeEmpty(types);
  part.Slice(source, 0, 1);
  ASSERT_EQ(ids.Register(part, 0), 1);
  SelectionVector reverse{2};
  reverse.set_index(0, 1);
  reverse.set_index(1, 0);
  DataChunk sliced;
  sliced.InitializeEmpty(types);
  sliced.Slice(source, reverse, 2);
  SelectionVector selected{2};
  ASSERT_EQ(ids.Register(sliced, 0, selected), 1);
  EXPECT_EQ(selected.get_index(0), 0);
}

TEST(RowIdDeduplicationTest,
     PrefixRegistrationAndHashCollisionsKeepInputOrder) {
  Connection con;
  DataChunk source;
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  source.Initialize(*con.context, types);
  for (const auto key : {10, 11, 2589199, 9044771}) {
    source.data[0].Append(Value::BIGINT(key));
  }
  source.SetChildCardinality(4);
  RowIdDeduplicator ids{*con.context, types};
  DataChunk first;
  first.InitializeEmpty(types);
  first.Slice(source, 0, 1);
  SelectionVector selected{1};
  ASSERT_EQ(ids.Register(first, 0, selected), 1);
  EXPECT_EQ(selected.get_index(0), 0);
  ASSERT_EQ(ids.Register(source, 0, selected), 3);
  EXPECT_EQ(selected.get_index(0), 1);
  EXPECT_EQ(selected.get_index(1), 2);
  EXPECT_EQ(selected.get_index(2), 3);
}

}  // namespace
}  // namespace duckdb
