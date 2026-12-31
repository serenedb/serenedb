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
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <barrier>
#include <cstdint>
#include <limits>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/dictionary.hpp"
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

void CheckArrayCopy(const duckdb::LogicalType& element,
                    absl::FunctionRef<duckdb::Value(duckdb::idx_t)> value_at,
                    bool nulls) {
  SCOPED_TRACE(absl::StrCat(element.ToString(), nulls ? " with NULLs" : ""));
  constexpr duckdb::idx_t kCount = 90;
  constexpr duckdb::idx_t kArraySize = 3;
  constexpr duckdb::idx_t kSourceOffset = 17;
  constexpr duckdb::idx_t kTargetOffset = 5;
  const auto type = duckdb::LogicalType::ARRAY(element, kArraySize);
  const auto row_at = [&](duckdb::idx_t row) {
    if (nulls && row % 7 == 0) {
      return duckdb::Value{type};
    }
    std::vector<duckdb::Value> elements;
    elements.reserve(kArraySize);
    for (duckdb::idx_t i = 0; i < kArraySize; ++i) {
      elements.push_back(nulls && (row + i) % 5 == 0
                           ? duckdb::Value{element}
                           : value_at(row * kArraySize + i));
    }
    return duckdb::Value::ARRAY(element, std::move(elements));
  };
  const auto check = [&](const duckdb::Vector& rows, duckdb::idx_t offset,
                         duckdb::idx_t count, auto&& source_row) {
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto row = rows.GetValue(offset + i);
      const auto expected = row_at(source_row(i));
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(row, expected))
        << i << ": " << row << " instead of " << expected;
    }
  };

  duckdb::Vector source{type, kCount};
  duckdb::SelectionVector reversed{kCount};
  duckdb::FlatVector::SetSize(source, kCount);
  for (duckdb::idx_t i = 0; i < kCount; ++i) {
    source.SetValue(i, row_at(i));
    reversed.set_index(i, kCount - 1 - i);
  }

  duckdb::Vector range{type};
  duckdb::VectorOperations::Copy(source, range, kCount, kSourceOffset,
                                 kTargetOffset);
  check(range, kTargetOffset, kCount - kSourceOffset,
        [](duckdb::idx_t i) { return kSourceOffset + i; });
  duckdb::Vector gathered{type};
  duckdb::VectorOperations::Copy(source, gathered, reversed, kCount,
                                 kSourceOffset, kTargetOffset);
  check(gathered, kTargetOffset, kCount - kSourceOffset,
        [](duckdb::idx_t i) { return kCount - 1 - kSourceOffset - i; });

  const duckdb::Vector prefix{
    source, *duckdb::FlatVector::IncrementalSelectionVector(), kCount / 2};
  check(prefix, 0, kCount / 2, [](duckdb::idx_t i) { return i; });
  const duckdb::Vector slice{source, reversed, kCount / 2};
  check(slice, 0, kCount / 2, [](duckdb::idx_t i) { return kCount - 1 - i; });

  duckdb::Vector constant{row_at(1), duckdb::count_t{kCount}};
  duckdb::Vector repeated{type};
  duckdb::VectorOperations::Copy(constant, repeated, kCount, 0, kTargetOffset);
  check(repeated, kTargetOffset, kCount, [](duckdb::idx_t) { return 1; });
  constant.Flatten();
  check(constant, 0, kCount, [](duckdb::idx_t) { return 1; });
}

}  // namespace

TEST(vector_test, fixed_size_copies_with_and_without_selection) {
  CheckFixedSizeCopy<int8_t>(duckdb::LogicalType::TINYINT);
  CheckFixedSizeCopy<int16_t>(duckdb::LogicalType::SMALLINT);
  CheckFixedSizeCopy<int32_t>(duckdb::LogicalType::INTEGER);
  CheckFixedSizeCopy<int64_t>(duckdb::LogicalType::BIGINT);
  CheckFixedSizeCopy<duckdb::hugeint_t>(duckdb::LogicalType::HUGEINT);
}

TEST(vector_test, array_copies_with_and_without_selection) {
  const auto number = [](duckdb::idx_t i) {
    return duckdb::Value::INTEGER(static_cast<int32_t>(i));
  };
  const auto text = [](duckdb::idx_t i) {
    return duckdb::Value{
      absl::StrCat(i % 2 ? "short " : "longer than twelve bytes ", i)};
  };
  for (const bool nulls : {false, true}) {
    CheckArrayCopy(duckdb::LogicalType::INTEGER, number, nulls);
    CheckArrayCopy(
      duckdb::LogicalType::DOUBLE,
      [](duckdb::idx_t i) {
        return duckdb::Value::DOUBLE(static_cast<double>(i) / 4);
      },
      nulls);
    CheckArrayCopy(duckdb::LogicalType::VARCHAR, text, nulls);
    CheckArrayCopy(
      duckdb::LogicalType::ARRAY(duckdb::LogicalType::INTEGER, 2),
      [&](duckdb::idx_t i) {
        return duckdb::Value::ARRAY(
          duckdb::LogicalType::INTEGER,
          {number(i), nulls ? duckdb::Value{duckdb::LogicalType::INTEGER}
                            : number(i + 1)});
      },
      nulls);
    CheckArrayCopy(
      duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
      [&](duckdb::idx_t i) {
        return duckdb::Value::LIST(duckdb::LogicalType::VARCHAR,
                                   std::vector<duckdb::Value>(i % 4, text(i)));
      },
      nulls);
    CheckArrayCopy(
      duckdb::LogicalType::STRUCT({{"id", duckdb::LogicalType::INTEGER},
                                   {"name", duckdb::LogicalType::VARCHAR}}),
      [&](duckdb::idx_t i) {
        return duckdb::Value::STRUCT({{"id", number(i)}, {"name", text(i)}});
      },
      nulls);
  }
}

TEST(vector_test, array_copies_of_dictionary_elements) {
  constexpr duckdb::idx_t kCount = 3;
  constexpr duckdb::idx_t kArraySize = 2;
  const auto type =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::INTEGER, kArraySize);
  duckdb::Vector source{type, kCount};
  duckdb::FlatVector::SetSize(source, kCount);
  auto& elements = duckdb::ArrayVector::GetChildMutable(source);
  absl::c_copy(std::array{10, 20, 30, 40, 50, 60},
               duckdb::FlatVector::GetDataMutable<int32_t>(elements));
  std::array<duckdb::sel_t, kCount * kArraySize> entries{2, 0, 1, 1, 5, 2};
  elements.Slice(duckdb::SelectionVector{entries.data(), entries.size()},
                 entries.size());
  ASSERT_EQ(elements.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR);

  const auto check = [](const duckdb::Vector& rows, duckdb::idx_t row,
                        int32_t first, int32_t second) {
    EXPECT_EQ(rows.GetValue(row),
              duckdb::Value::ARRAY(duckdb::LogicalType::INTEGER,
                                   {duckdb::Value::INTEGER(first),
                                    duckdb::Value::INTEGER(second)}))
      << row;
  };
  duckdb::Vector range{type};
  duckdb::VectorOperations::Copy(source, range, kCount, 1, 4);
  check(range, 4, 20, 20);
  check(range, 5, 60, 30);

  std::array<duckdb::sel_t, 2> picked{2, 0};
  const duckdb::SelectionVector rows{picked.data(), picked.size()};
  duckdb::Vector gathered{type};
  duckdb::VectorOperations::Copy(source, gathered, rows, picked.size(), 0, 3);
  check(gathered, 3, 60, 30);
  check(gathered, 4, 30, 10);

  const duckdb::Vector slice{source, rows, picked.size()};
  slice.Flatten();
  check(slice, 0, 60, 30);
  check(slice, 1, 30, 10);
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

  constexpr auto kNotCopied = std::numeric_limits<duckdb::sel_t>::max();
  std::array<int64_t, 3> entries{10, 20, 30};
  const duckdb::Vector flat{duckdb::LogicalType::BIGINT,
                            duckdb::data_ptr_cast(entries.data()),
                            entries.size()};
  std::array<duckdb::sel_t, 3> codes{2, 0, 1};
  const duckdb::Vector dictionary{
    flat, duckdb::SelectionVector{codes.data(), codes.size()}, codes.size()};
  ASSERT_EQ(dictionary.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR);
  std::array<duckdb::sel_t, 4> rows{kNotCopied, kNotCopied, 1, 0};
  numbers.Copy(dictionary, duckdb::SelectionVector{rows.data(), rows.size()}, 2,
               2, 2);
  EXPECT_EQ(number[2], 10);
  EXPECT_EQ(number[3], 30);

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

TEST(vector_test, threads_hash_the_same_texts_at_once) {
  using duckdb::FlatVector;
  using duckdb::hash_t;
  using duckdb::LogicalType;
  using duckdb::Value;
  constexpr duckdb::idx_t kTexts = 2048;
  constexpr duckdb::idx_t kThreads = 4;
  duckdb::Vector texts{LogicalType::VARCHAR, kTexts};
  for (duckdb::idx_t i = 0; i < kTexts; ++i) {
    texts.SetValue(i, i % 7 == 0 ? Value{LogicalType::VARCHAR}
                                 : Value{absl::StrCat(
                                     "a text too long to be inlined, ", i)});
  }
  FlatVector::SetSize(texts, duckdb::count_t(kTexts));
  duckdb::Vector expected{LogicalType::HASH};
  duckdb::VectorOperations::Hash(texts, expected, kTexts);
  for (int round = 0; round < 50; ++round) {
    const auto hashes = std::make_shared<duckdb::TextHashes>(kTexts, 1);
    hashes->Keep();
    std::barrier start{kThreads};
    std::vector<std::jthread> threads;
    for (duckdb::idx_t thread = 0; thread < kThreads; ++thread) {
      threads.emplace_back([&, thread] {
        constexpr duckdb::idx_t kRows = kTexts / 2;
        duckdb::SelectionVector entries{kRows};
        for (duckdb::idx_t i = 0; i < kRows; ++i) {
          entries.set_index(i, (i * 5 + thread) % kTexts);
        }
        duckdb::Vector rows{texts, entries, kRows};
        auto& dictionary =
          duckdb::downCast<duckdb::DictionaryBuffer>(rows.BufferMutable())
            .GetEntry();
        dictionary.text_hashes = hashes;
        if (thread % 2 == 0) {
          dictionary.id = "texts";
        }
        duckdb::Vector actual{LogicalType::HASH};
        start.arrive_and_wait();
        duckdb::VectorOperations::Hash(rows, actual, kRows);
        for (duckdb::idx_t i = 0; i < kRows; ++i) {
          EXPECT_EQ(
            FlatVector::GetData<hash_t>(actual)[i],
            FlatVector::GetData<hash_t>(expected)[entries.get_index(i)]);
        }
      });
    }
  }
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
