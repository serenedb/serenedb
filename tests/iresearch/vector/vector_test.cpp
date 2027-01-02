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
#include <cstdint>
#include <limits>
#include <random>
#include <utility>
#include <vector>

#include "iresearch/formats/column/filter/masks.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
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

using Rows = duckdb::optional_ptr<const duckdb::SelectionVector>;
using SelectedRows = duckdb::optional_ptr<duckdb::SelectionVector>;
using KnownRows = duckdb::optional_ptr<duckdb::ValidityMask>;

struct Comparison {
  const char* name;
  bool nulls_are_values;
  bool (*holds)(int order);
  void (*execute)(const duckdb::Vector&, const duckdb::Vector&,
                  duckdb::Vector&);
  duckdb::idx_t (*select)(const duckdb::Vector&, const duckdb::Vector&, Rows,
                          duckdb::idx_t, SelectedRows, SelectedRows, KnownRows);
};

const Comparison kComparisons[] = {
  {"=", false, [](int order) { return order == 0; },
   &duckdb::VectorOperations::Equals, &duckdb::VectorOperations::Equals},
  {"<>", false, [](int order) { return order != 0; },
   &duckdb::VectorOperations::NotEquals, &duckdb::VectorOperations::NotEquals},
  {">", false, [](int order) { return order > 0; },
   &duckdb::VectorOperations::GreaterThan,
   &duckdb::VectorOperations::GreaterThan},
  {">=", false, [](int order) { return order >= 0; },
   &duckdb::VectorOperations::GreaterThanEquals,
   &duckdb::VectorOperations::GreaterThanEquals},
  {"<", false, [](int order) { return order < 0; },
   &duckdb::VectorOperations::LessThan, &duckdb::VectorOperations::LessThan},
  {"<=", false, [](int order) { return order <= 0; },
   &duckdb::VectorOperations::LessThanEquals,
   &duckdb::VectorOperations::LessThanEquals},
  {"IS DISTINCT FROM", true, [](int order) { return order != 0; },
   &duckdb::VectorOperations::DistinctFrom,
   [](const duckdb::Vector& left, const duckdb::Vector& right, Rows rows,
      duckdb::idx_t count, SelectedRows matching, SelectedRows others,
      KnownRows) {
     return duckdb::VectorOperations::DistinctFrom(left, right, rows, count,
                                                   matching, others);
   }},
  {"IS NOT DISTINCT FROM", true, [](int order) { return order == 0; },
   &duckdb::VectorOperations::NotDistinctFrom,
   [](const duckdb::Vector& left, const duckdb::Vector& right, Rows rows,
      duckdb::idx_t count, SelectedRows matching, SelectedRows others,
      KnownRows) {
     return duckdb::VectorOperations::NotDistinctFrom(left, right, rows, count,
                                                      matching, others);
   }},
};

void CheckSelect(const Comparison& comparison, const duckdb::Vector& left,
                 const duckdb::Vector& right,
                 const std::vector<duckdb::sel_t>& matching,
                 const std::vector<duckdb::sel_t>& others,
                 const std::vector<duckdb::sel_t>& unknown) {
  const duckdb::idx_t count = matching.size() + others.size();
  const bool counts_without_output =
    comparison.nulls_are_values || left.GetType().IsNested();
  for (const bool takes_matching : {true, false}) {
    for (const bool takes_others : {true, false}) {
      if (!takes_matching && !takes_others && !counts_without_output) {
        continue;
      }
      duckdb::SelectionVector true_sel{count};
      duckdb::SelectionVector false_sel{count};
      duckdb::ValidityMask known{count};
      ASSERT_EQ(comparison.select(left, right, nullptr, count,
                                  takes_matching ? &true_sel : nullptr,
                                  takes_others ? &false_sel : nullptr, &known),
                matching.size());
      if (takes_matching) {
        ASSERT_EQ(
          std::vector(true_sel.data(), true_sel.data() + matching.size()),
          matching);
      }
      if (takes_others) {
        ASSERT_EQ(
          std::vector(false_sel.data(), false_sel.data() + others.size()),
          others);
      }
      for (duckdb::idx_t row = 0; row < count; ++row) {
        ASSERT_EQ(known.RowIsValid(row), !absl::c_binary_search(unknown, row))
          << row;
      }
    }
  }

  duckdb::SelectionVector rows{count};
  for (duckdb::idx_t row = 0; row < count; ++row) {
    rows.set_index(row, 2 * row + 1);
  }
  ASSERT_EQ(
    comparison.select(left, right, &rows, count, &rows, nullptr, nullptr),
    matching.size());
  for (size_t i = 0; i < matching.size(); ++i) {
    ASSERT_EQ(rows.get_index(i), 2 * matching[i] + 1);
  }
}

bool ComparesToNull(const duckdb::Value& left, const duckdb::Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return true;
  }
  using duckdb::UnionValue;
  return left.type().id() == duckdb::LogicalTypeId::UNION &&
         UnionValue::GetTag(left) == UnionValue::GetTag(right) &&
         (UnionValue::GetValue(left).IsNull() ||
          UnionValue::GetValue(right).IsNull());
}

void CheckComparisons(const std::vector<duckdb::Value>& ascending) {
  const auto& type = ascending.front().type();
  SCOPED_TRACE(type.ToString());
  const duckdb::idx_t count = ascending.size();
  const auto check = [&](const duckdb::Vector& left,
                         const duckdb::Vector& right, auto left_at,
                         auto right_at) {
    for (const auto& comparison : kComparisons) {
      SCOPED_TRACE(comparison.name);
      duckdb::Vector result{duckdb::LogicalType::BOOLEAN};
      comparison.execute(left, right, result);
      ASSERT_EQ(result.size(), left.size());
      const auto answers = result.Values<bool>();
      std::vector<duckdb::sel_t> matching;
      std::vector<duckdb::sel_t> others;
      std::vector<duckdb::sel_t> unknown;
      for (duckdb::sel_t row = 0; row < left.size(); ++row) {
        const duckdb::idx_t i = left_at(row);
        const duckdb::idx_t j = right_at(row);
        const bool is_null = !comparison.nulls_are_values &&
                             ComparesToNull(ascending[i], ascending[j]);
        const bool holds = !is_null && comparison.holds((i > j) - (i < j));
        ASSERT_EQ(answers[row].IsValid(), !is_null) << i << " " << j;
        if (is_null) {
          unknown.push_back(row);
        } else {
          ASSERT_EQ(answers[row].GetValue(), holds) << i << " " << j;
        }
        (holds ? matching : others).push_back(row);
      }
      ASSERT_NO_FATAL_FAILURE(
        CheckSelect(comparison, left, right, matching, others, unknown));
    }
  };

  duckdb::Vector values{type, count};
  duckdb::FlatVector::SetSize(values, count);
  for (duckdb::idx_t i = 0; i < count; ++i) {
    values.SetValue(i, ascending[i]);
  }
  const auto pairs = count * count;
  const auto quotient = [&](duckdb::idx_t row) { return row / count; };
  const auto remainder = [&](duckdb::idx_t row) { return row % count; };
  duckdb::SelectionVector lefts{pairs};
  duckdb::SelectionVector rights{pairs};
  for (duckdb::idx_t row = 0; row < pairs; ++row) {
    lefts.set_index(row, quotient(row));
    rights.set_index(row, remainder(row));
  }
  const duckdb::Vector left{values, lefts, pairs};
  const duckdb::Vector right{values, rights, pairs};
  check(left, right, quotient, remainder);
  left.Flatten();
  right.Flatten();
  check(left, right, quotient, remainder);

  const auto same = [](duckdb::idx_t row) { return row; };
  for (duckdb::idx_t i = 0; i < count; ++i) {
    const duckdb::Vector constant{ascending[i], duckdb::count_t{count}};
    const auto first = [i](duckdb::idx_t) { return i; };
    check(constant, values, first, same);
    check(values, constant, same, first);
    for (duckdb::idx_t j = 0; j < count; ++j) {
      const duckdb::Vector other{ascending[j], duckdb::count_t{count}};
      check(constant, other, first, [j](duckdb::idx_t) { return j; });
    }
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

TEST(vector_test, nested_array_elements_survive_chunk_reset) {
  const auto row = duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, 5);
  const auto matrix = duckdb::LogicalType::ARRAY(row, 2);
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), std::array{matrix},
                   3);
  auto& rows = duckdb::ArrayVector::GetChildMutable(chunk.data.front());
  auto& values = duckdb::ArrayVector::GetChildMutable(rows);
  chunk.SetChildCardinality(3);
  ASSERT_EQ(30U, values.size());
  EXPECT_EQ(30U, duckdb::FlatVector::GetCapacity(values));
  const auto* data = duckdb::FlatVector::GetData<float>(values);
  ASSERT_NE(nullptr, data);
  duckdb::FlatVector::ValidityMutable(values).SetInvalid(0);
  chunk.Reset();
  EXPECT_EQ(0U, rows.size());
  EXPECT_EQ(0U, values.size());
  chunk.SetChildCardinality(1);
  EXPECT_EQ(10U, values.size());
  EXPECT_TRUE(duckdb::FlatVector::Validity(values).CheckAllValid(10));
  EXPECT_EQ(data, duckdb::FlatVector::GetData<float>(values));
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

TEST(vector_test, copying_lists_reuses_the_child_capacity) {
  const auto list = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  const auto type = duckdb::LogicalType::ARRAY(list, 3);
  duckdb::DataChunk source;
  duckdb::DataChunk target;
  source.InitializeEmpty({type});
  source.data.front().Reserve(1);
  source.SetChildCardinality(1);
  source.data.front().SetValue(
    0, duckdb::Value::ARRAY(list,
                            {duckdb::Value::LIST({1}), duckdb::Value::LIST({2}),
                             duckdb::Value::LIST({3})}));
  target.Initialize(duckdb::Allocator::DefaultAllocator(), {type}, 1);
  const auto& lists = duckdb::ArrayVector::GetChild(target.data.front());
  const auto capacity = duckdb::ListVector::GetListCapacity(lists);
  source.Copy(target);
  EXPECT_EQ(target.GetValue(0, 0), source.GetValue(0, 0));
  EXPECT_EQ(duckdb::ListVector::GetListCapacity(lists), capacity);
}

TEST(vector_test, appending_behind_a_mask_of_fewer_rows) {
  constexpr duckdb::idx_t kWritten = 2;
  constexpr duckdb::idx_t kAppended = 1000;
  for (const bool has_nulls : {false, true}) {
    SCOPED_TRACE(has_nulls);
    duckdb::Vector source{duckdb::LogicalType::INTEGER, kAppended};
    duckdb::FlatVector::SetSize(source, kAppended);
    auto* const values = duckdb::FlatVector::GetDataMutable<int32_t>(source);
    for (duckdb::idx_t i = 0; i < kAppended; ++i) {
      values[i] = static_cast<int32_t>(i);
      if (has_nulls && i % 3 == 0) {
        duckdb::FlatVector::SetNull(source, i, true);
      }
    }
    duckdb::Vector target{duckdb::LogicalType::INTEGER};
    duckdb::ValidityMask written{kWritten};
    written.SetInvalid(1);
    duckdb::FlatVector::ValidityMutable(target).Copy(written, kWritten);
    duckdb::FlatVector::SetSize(target, kWritten);
    target.Append(source, kAppended);

    ASSERT_EQ(target.size(), kWritten + kAppended);
    const auto& validity = duckdb::FlatVector::Validity(target);
    EXPECT_TRUE(validity.RowIsValid(0));
    EXPECT_FALSE(validity.RowIsValid(1));
    for (duckdb::idx_t i = 0; i < kAppended; ++i) {
      const bool valid = !has_nulls || i % 3 != 0;
      ASSERT_EQ(validity.RowIsValid(kWritten + i), valid) << i;
      if (valid) {
        ASSERT_EQ(duckdb::FlatVector::GetData<int32_t>(target)[kWritten + i],
                  static_cast<int32_t>(i));
      }
    }
  }
}

TEST(vector_test, copying_lists_across_null_words) {
  constexpr auto kCount = 2 * duckdb::ValidityMask::BITS_PER_VALUE + 3;
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  duckdb::Vector source{type};
  duckdb::FlatVector::SetSize(source, kCount);
  duckdb::FlatVector::ValidityMutable(source).SetAllInvalid(kCount);
  source.SetValue(0, duckdb::Value::LIST({1}));
  source.SetValue(1, duckdb::Value::LIST({2}));
  source.SetValue(kCount - 1, duckdb::Value::LIST({3}));
  auto rows = duckdb::SelectionVector::Incremental(kCount);
  for (const bool swap : {false, true}) {
    rows.set_index(0, swap ? 1 : 0);
    rows.set_index(1, swap ? 0 : 1);
    duckdb::Vector target{type};
    duckdb::FlatVector::SetSize(target, kCount + 1);
    target.SetValue(0, duckdb::Value::LIST({0}));
    target.Copy(source, rows, 0, 1, kCount);
    EXPECT_EQ(duckdb::ListVector::GetListSize(target), 4);
    EXPECT_EQ(target.GetValue(0), duckdb::Value::LIST({0}));
    for (duckdb::idx_t i = 0; i < kCount; ++i) {
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(
        target.GetValue(i + 1), source.GetValue(rows.get_index(i))))
        << i;
    }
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

TEST(vector_test, select_mask_finds_every_set_bit) {
  constexpr size_t kMost = STANDARD_VECTOR_SIZE;
  std::mt19937_64 gen{7};
  std::array<duckdb::sel_t, kMost> given;
  for (size_t i = 0; i < given.size(); ++i) {
    given[i] = static_cast<duckdb::sel_t>(3 * i + 1);
  }
  for (const size_t count :
       {size_t{0}, size_t{1}, size_t{15}, size_t{16}, size_t{17}, size_t{63},
        size_t{64}, size_t{65}, size_t{1000}, kMost - 1, kMost}) {
    for (const unsigned thinned : {0U, 1U, 3U, 6U}) {
      std::array<uint64_t, duckdb::MASK_WORDS> mask;
      for (auto& word : mask) {
        word = gen();
        for (unsigned i = 0; i < thinned; ++i) {
          word &= gen();
        }
      }
      std::vector<duckdb::sel_t> set;
      for (size_t i = 0; i < count; ++i) {
        if ((mask[i / 64] >> i % 64 & 1) != 0) {
          set.push_back(static_cast<duckdb::sel_t>(i));
        }
      }
      SCOPED_TRACE(absl::StrCat(count, " rows, ", set.size(), " set"));
      const auto expect = [&](const duckdb::SelectionVector& found, size_t at,
                              auto row_of) {
        for (size_t i = 0; i < set.size(); ++i) {
          ASSERT_EQ(row_of(set[i]), found.get_index(at + i)) << i;
        }
      };
      duckdb::SelectionVector rows{kMost};
      ASSERT_EQ(set.size(), rows.SelectMask(mask.data(), count));
      ASSERT_NO_FATAL_FAILURE(
        expect(rows, 0, [](duckdb::sel_t row) { return row; }));
      std::vector<duckdb::sel_t> some(given.begin(), given.begin() + count);
      const duckdb::SelectionVector source{some.data(), some.size()};
      ASSERT_EQ(set.size(), rows.SelectMask(mask.data(), count, &source));
      ASSERT_NO_FATAL_FAILURE(
        expect(rows, 0, [&](duckdb::sel_t row) { return given[row]; }));
      auto own = given;
      duckdb::SelectionVector in_place{own.data(), own.size()};
      ASSERT_EQ(set.size(), in_place.SelectMask(mask.data(), count, &in_place));
      ASSERT_NO_FATAL_FAILURE(
        expect(in_place, 0, [&](duckdb::sel_t row) { return given[row]; }));
      duckdb::SelectionVector behind{kMost + 5};
      ASSERT_EQ(set.size(), behind.SelectMaskFrom(5, mask.data(), count, 100));
      ASSERT_NO_FATAL_FAILURE(
        expect(behind, 5, [](duckdb::sel_t row) { return 100 + row; }));
    }
  }
}

TEST(vector_test, comparisons_of_every_kind_of_vector) {
  using duckdb::LogicalType;
  using duckdb::Value;
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  const Value null{LogicalType::INTEGER};
  const auto number = [](int32_t value) { return Value::INTEGER(value); };

  CheckComparisons({number(-3), number(0), number(7), null});
  CheckComparisons({Value::DOUBLE(-kInfinity), Value::DOUBLE(0),
                    Value::DOUBLE(kInfinity),
                    Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),
                    Value{LogicalType::DOUBLE}});
  CheckComparisons({Value{""}, Value{"a"}, Value{"longer than twelve bytes"},
                    Value{"longer than twelve characters"},
                    Value{LogicalType::VARCHAR}});

  const auto list = [](std::vector<Value> values) {
    return Value::LIST(LogicalType::INTEGER, std::move(values));
  };
  CheckComparisons({list({}), list({number(1)}), list({number(1), number(1)}),
                    list({number(1), number(2)}), list({number(1), null}),
                    list({number(2)}), list({null}), list({null, number(1)}),
                    Value{LogicalType::LIST(LogicalType::INTEGER)}});

  const auto array = [](Value first, Value second) {
    return Value::ARRAY(LogicalType::INTEGER,
                        {std::move(first), std::move(second)});
  };
  CheckComparisons({array(number(1), number(1)), array(number(1), number(2)),
                    array(number(1), null), array(number(2), number(1)),
                    array(null, number(1)),
                    Value{LogicalType::ARRAY(LogicalType::INTEGER, 2)}});

  const auto pair = [](Value first, Value second) {
    return Value::STRUCT({{"a", std::move(first)}, {"b", std::move(second)}});
  };
  CheckComparisons({pair(number(1), number(1)), pair(number(1), number(2)),
                    pair(number(1), null), pair(number(2), number(1)),
                    pair(null, number(1)), pair(null, null),
                    Value{LogicalType::STRUCT({{"a", LogicalType::INTEGER},
                                               {"b", LogicalType::INTEGER}})}});

  const duckdb::child_list_t<LogicalType> members{
    {"number", LogicalType::INTEGER}, {"text", LogicalType::VARCHAR}};
  const auto either = [&](uint8_t tag, Value value) {
    return Value::UNION(members, tag, std::move(value));
  };
  const Value no_text{LogicalType::VARCHAR};
  CheckComparisons({either(0, number(1)), either(0, number(2)), either(0, null),
                    either(1, Value{"a"}), either(1, Value{"b"}),
                    either(1, no_text), Value{LogicalType::UNION(members)}});

  const auto wrapped = [](Value value) {
    return Value::STRUCT({{"either", std::move(value)}});
  };
  CheckComparisons(
    {wrapped(either(0, number(1))), wrapped(either(0, null)),
     wrapped(either(1, Value{"a"})), wrapped(either(1, no_text)),
     wrapped(Value{LogicalType::UNION(members)}),
     Value{LogicalType::STRUCT({{"either", LogicalType::UNION(members)}})}});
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

TEST(vector_test, null_checks_of_every_kind_of_vector) {
  constexpr duckdb::idx_t kCapacity = 200;
  const auto check = [](const duckdb::Vector& rows, duckdb::idx_t nulls) {
    const auto count = rows.size();
    EXPECT_EQ(duckdb::VectorOperations::HasNull(rows), nulls != 0);
    EXPECT_EQ(duckdb::VectorOperations::HasNotNull(rows), nulls != count);
    EXPECT_EQ(duckdb::VectorOperations::CountNotNull(rows), count - nulls);
  };
  for (const auto count : std::array<duckdb::idx_t, 5>{1, 63, 64, 65, 130}) {
    SCOPED_TRACE(count);
    duckdb::Vector flat{duckdb::LogicalType::INTEGER, kCapacity};
    duckdb::FlatVector::SetSize(flat, count);
    check(flat, 0);
    auto& validity = duckdb::FlatVector::ValidityMutable(flat);
    validity.SetInvalidRange(count, kCapacity);
    check(flat, 0);
    duckdb::SelectionVector reversed{count};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      reversed.set_index(i, count - 1 - i);
    }
    check(duckdb::Vector{flat, reversed, count}, 0);
    validity.SetInvalid(count - 1);
    check(flat, 1);
    check(duckdb::Vector{flat, reversed, count}, 1);
    validity.SetInvalidRange(0, count);
    check(flat, count);
    check(duckdb::Vector{flat, reversed, count}, count);

    const duckdb::count_t rows{count};
    check(duckdb::Vector{duckdb::Value::INTEGER(1), rows}, 0);
    check(duckdb::Vector{duckdb::Value{duckdb::LogicalType::INTEGER}, rows},
          count);
  }
}
