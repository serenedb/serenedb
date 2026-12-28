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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <cstdint>
#include <iresearch/common/hugeint.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/column/column_data_allocator.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/column/column_data_scan_states.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/array_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <limits>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

template<typename T>
void CheckFixedSizeCopy(const duckdb::LogicalType& type) {
  SCOPED_TRACE(type.ToString());
  constexpr duckdb::idx_t kCount = 300;
  constexpr duckdb::idx_t kSourceOffset = 17;
  constexpr duckdb::idx_t kTargetOffset = 5;
  const auto value_at = [](duckdb::idx_t row) {
    return static_cast<T>(static_cast<int64_t>(row * 7 + 3));
  };

  duckdb::Vector source{type};
  duckdb::SelectionVector reversed{kCount};
  {
    auto writer = duckdb::FlatVector::Writer<T>(source, kCount);
    for (duckdb::idx_t i = 0; i < kCount; ++i) {
      writer.WriteValue(value_at(i));
      reversed.set_index(i, kCount - 1 - i);
    }
  }

  duckdb::Vector incremental{type};
  duckdb::Vector selected{type};
  duckdb::VectorOperations::Copy(source, incremental, kCount, kSourceOffset,
                                 kTargetOffset);
  duckdb::VectorOperations::Copy(source, selected, reversed, kCount,
                                 kSourceOffset, kTargetOffset);
  const auto* forward = duckdb::FlatVector::GetData<T>(incremental);
  const auto* backward = duckdb::FlatVector::GetData<T>(selected);
  for (duckdb::idx_t i = 0; i < kCount - kSourceOffset; ++i) {
    ASSERT_EQ(forward[kTargetOffset + i], value_at(kSourceOffset + i));
    ASSERT_EQ(backward[kTargetOffset + i],
              value_at(kCount - 1 - kSourceOffset - i));
  }
}

}  // namespace

TEST(vector_test, fixed_size_copies_with_and_without_selection) {
  CheckFixedSizeCopy<int8_t>(duckdb::LogicalType::TINYINT);
  CheckFixedSizeCopy<int16_t>(duckdb::LogicalType::SMALLINT);
  CheckFixedSizeCopy<int32_t>(duckdb::LogicalType::INTEGER);
  CheckFixedSizeCopy<int64_t>(duckdb::LogicalType::BIGINT);
  CheckFixedSizeCopy<duckdb::hugeint_t>(duckdb::LogicalType::HUGEINT);
}

TEST(vector_test, copies_read_only_the_copied_rows) {
  constexpr duckdb::idx_t kLast = 3 * STANDARD_VECTOR_SIZE;
  const auto& every = *duckdb::FlatVector::IncrementalSelectionVector();

  const duckdb::Vector constant{duckdb::Value::BIGINT(7),
                                duckdb::count_t{kLast + 1}};
  duckdb::Vector sequence{duckdb::LogicalType::BIGINT};
  sequence.Sequence(0, 1, kLast + 1);
  duckdb::Vector numbers{duckdb::LogicalType::BIGINT};
  numbers.Copy(constant, every, kLast, 0, 1);
  numbers.Copy(sequence, every, kLast, 1, 1);
  const auto* number = duckdb::FlatVector::GetData<int64_t>(numbers);
  EXPECT_EQ(number[0], 7);
  EXPECT_EQ(number[1], kLast);

  const auto pair = duckdb::LogicalType::ARRAY(duckdb::LogicalType::BIGINT, 2);
  duckdb::Vector pairs{pair};
  duckdb::ArrayVector::GetChildMutable(pairs).Sequence(0, 1, 16);
  duckdb::Vector last{pair};
  last.Copy(pairs, every, 7, 0, 1);
  const auto* value =
    duckdb::FlatVector::GetData<int64_t>(duckdb::ArrayVector::GetChild(last));
  EXPECT_EQ(value[0], 14);
  EXPECT_EQ(value[1], 15);
}

TEST(vector_test, select_mask_respects_exact_row_capacity) {
  constexpr auto kUntouched = std::numeric_limits<duckdb::sel_t>::max();
  constexpr uint64_t kMask = 0x1f;
  std::array<duckdb::sel_t, 5> input_rows{10, 12, 14, 16, 18};
  const duckdb::SelectionVector input{input_rows.data(), input_rows.size()};
  const duckdb::SelectionVector* sources[] = {nullptr, &input};
  for (const auto* source : sources) {
    std::array<duckdb::sel_t, 8> buffer;
    buffer.fill(kUntouched);
    duckdb::SelectionVector rows{buffer.data(), input_rows.size()};
    ASSERT_EQ(rows.SelectMask(&kMask, input_rows.size(), source),
              input_rows.size());
    for (size_t i = 0; i < input_rows.size(); ++i) {
      EXPECT_EQ(buffer[i], source ? 10 + 2 * i : i);
    }
    for (size_t i = input_rows.size(); i < buffer.size(); ++i) {
      EXPECT_EQ(buffer[i], kUntouched);
    }
  }
}

TEST(vector_test, borrowed_data_has_validity_for_every_row) {
  std::array<int64_t, STANDARD_VECTOR_SIZE * 2> rows;
  absl::c_iota(rows, int64_t{0});
  const duckdb::Vector vector{duckdb::LogicalType::BIGINT,
                              duckdb::data_ptr_cast(rows.data()), rows.size()};
  size_t row = 0;
  for (const auto entry : vector.Values<int64_t>()) {
    ASSERT_TRUE(entry.IsValid());
    ASSERT_EQ(entry.GetValue(), static_cast<int64_t>(row));
    ++row;
  }
  EXPECT_EQ(row, rows.size());
}

TEST(vector_test, collected_array_slices_serialize_every_child_value) {
  constexpr duckdb::idx_t kRows =
    STANDARD_VECTOR_SIZE + STANDARD_VECTOR_SIZE / 2;
  duckdb::Connection connection;
  auto result = connection.Submit(
    absl::StrCat("SELECT [i::INTEGER, i::INTEGER + 1]::INTEGER[2] FROM range(",
                 kRows, ") t(i)"));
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
