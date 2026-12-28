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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstdint>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"
#include "server/session/connection.hpp"

namespace sdb {
namespace {

TEST(ColumnDataCollectionTest, ArraySlicesSerializeEveryChildValue) {
  constexpr duckdb::idx_t kRows =
    STANDARD_VECTOR_SIZE + STANDARD_VECTOR_SIZE / 2;
  duckdb::Connection connection;
  auto result = connection.Submit(
    absl::StrCat("SELECT [i::INTEGER, i::INTEGER + 1]::INTEGER[2] FROM range(",
                 kRows, ") t(i) ORDER BY i"));
  ASSERT_FALSE(result->HasError()) << result->GetError();
  duckdb::ColumnDataCollection collection{irs::Runtime::Get().Buffers(),
                                          result->GetTypes()};
  while (auto chunk = result->FetchRaw()) {
    collection.Append(*chunk);
  }
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(collection.Count(), kRows);

  duckdb::idx_t row = 0;
  for (const auto& chunk : collection.Chunks()) {
    duckdb::DataChunk slice;
    slice.InitializeEmpty(collection.Types());
    slice.Slice(chunk, 0, chunk.size());

    duckdb::MemoryStream stream;
    duckdb::BinarySerializer::Serialize(slice, stream);
    stream.Rewind();
    duckdb::BinaryDeserializer deserializer{stream};
    deserializer.Begin();
    duckdb::DataChunk copy;
    copy.Deserialize(deserializer);
    deserializer.End();

    ASSERT_EQ(copy.size(), chunk.size());
    ASSERT_EQ(copy.ColumnCount(), 1);
    const auto& child = duckdb::ArrayVector::GetChild(copy.data[0]);
    ASSERT_EQ(child.size(), chunk.size() * 2);
    duckdb::idx_t value = 0;
    for (const auto entry : child.Values<int32_t>()) {
      ASSERT_TRUE(entry.IsValid());
      ASSERT_EQ(entry.GetValue(),
                static_cast<int32_t>(row + value / 2 + value % 2));
      ++value;
    }
    EXPECT_EQ(value, child.size());
    row += chunk.size();
  }
  EXPECT_EQ(row, kRows);
}

}  // namespace
}  // namespace sdb
