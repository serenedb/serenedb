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
#include <limits>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"
#include "iresearch/vector/writer.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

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

TEST(vector_test, last_column_comes_out_of_combined_hashes) {
  using duckdb::LogicalType;
  using duckdb::Value;
  using duckdb::VectorOperations;
  constexpr duckdb::idx_t kCount = 3;
  constexpr auto kNan = std::numeric_limits<double>::quiet_NaN();
  const auto column = [](const Value& value) {
    duckdb::Vector vector{value.type()};
    for (duckdb::idx_t i = 0; i < kCount; ++i) {
      vector.SetValue(i, value);
    }
    return vector;
  };
  const auto expect_equal = [](const duckdb::Vector& actual,
                               const duckdb::Vector& expected) {
    for (duckdb::idx_t i = 0; i < kCount; ++i) {
      EXPECT_EQ(duckdb::FlatVector::GetData<duckdb::hash_t>(actual)[i],
                duckdb::FlatVector::GetData<duckdb::hash_t>(expected)[i]);
    }
  };
  const auto text = column(Value{"a text that is too long to be inlined"});
  duckdb::Vector text_hashes{LogicalType::HASH};
  VectorOperations::Hash(text, text_hashes, kCount);
  const std::pair<Value, Value> equal_values[] = {
    {Value::INTEGER(7), Value::INTEGER(7)},
    {Value{LogicalType::BIGINT}, Value{LogicalType::BIGINT}},
    {Value::BOOLEAN(true), Value::BOOLEAN(true)},
    {Value::HUGEINT(-1), Value::HUGEINT(-1)},
    {Value::DOUBLE(-0.0), Value::DOUBLE(0.0)},
    {Value::FLOAT(0.0F), Value::FLOAT(-0.0F)},
    {Value::DOUBLE(kNan), Value::DOUBLE(-kNan)},
    {Value::INTERVAL(1, 0, 0), Value::INTERVAL(0, 30, 0)},
  };
  for (const auto& [combined, stored] : equal_values) {
    SCOPED_TRACE(combined.ToString());
    duckdb::Vector hashes{LogicalType::HASH};
    duckdb::Vector last{LogicalType::HASH};
    VectorOperations::Hash(text, hashes, kCount);
    VectorOperations::CombineHash(hashes, column(combined), kCount);
    duckdb::Vector first_two{LogicalType::HASH};
    VectorOperations::Copy(hashes, first_two, kCount, 0, 0);
    VectorOperations::CombineHash(hashes, column(Value::BIGINT(11)), kCount);

    VectorOperations::Hash(column(Value::BIGINT(11)), last, kCount);
    VectorOperations::UncombineHash(hashes, last, kCount);
    expect_equal(hashes, first_two);
    VectorOperations::Hash(column(stored), last, kCount);
    VectorOperations::UncombineHash(hashes, last, kCount);
    expect_equal(hashes, text_hashes);
  }
}
