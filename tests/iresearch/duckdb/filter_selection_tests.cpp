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
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/vector/dictionary_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/filter_selection.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::Expression;
using duckdb::ExpressionFilter;
using duckdb::ExpressionFilterState;
using duckdb::ExpressionType;
using duckdb::FlatVector;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::SelectionVector;
using duckdb::TableFilterState;
using duckdb::Value;
using duckdb::Vector;

constexpr idx_t kCounts[]{STANDARD_VECTOR_SIZE, 1000};

class FilterSelectionTest : public ::testing::Test {
 protected:
  duckdb::DuckDB _db = tests::NewInstance();
  duckdb::Connection _connection{_db};
  duckdb::ClientContext& _context = *_connection.context;
};

std::unique_ptr<Expression> Compare(ExpressionType op, int64_t value) {
  return duckdb::BoundComparisonExpression::Create(
    op,
    std::make_unique<duckdb::BoundReferenceExpression>(LogicalType::BIGINT, 0),
    std::make_unique<duckdb::BoundConstantExpression>(Value::BIGINT(value)));
}

std::unique_ptr<Expression> InList(const LogicalType& type,
                                   std::vector<Value> constants) {
  return ExpressionFilter::CreateInExpression(
    std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
    std::move(constants));
}

Vector BigIntRows(bool nullable) {
  Vector values{LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
  auto* data = FlatVector::GetDataMutable<int64_t>(values);
  auto& validity = FlatVector::ValidityMutable(values);
  for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; ++row) {
    data[row] = static_cast<int64_t>(row % 10);
    if (nullable && row % 7 == 0) {
      validity.SetInvalid(row);
    }
  }
  FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
  return values;
}

// SereneDB's column and Parquet scans share irs::FilterSelection in place of
// DuckDB's ColumnSegment::FilterSelection.
void CheckRows(TableFilterState& state, Vector& values,
               std::span<const bool> matches, idx_t every,
               idx_t count = STANDARD_VECTOR_SIZE) {
  SCOPED_TRACE(absl::StrCat(count, " rows, every ", every));
  SelectionVector selection;
  idx_t approved = count;
  if (every != 1) {
    selection.Initialize(count);
    approved = 0;
    for (idx_t row = 0; row < count; row += every) {
      selection.set_index(approved++, row);
    }
  }
  const auto returned =
    irs::FilterSelection(selection, values, state, count, approved);
  ASSERT_EQ(returned, approved);

  idx_t next = 0;
  for (idx_t row = 0; row < count; row += every) {
    if (matches[row]) {
      ASSERT_LT(next, approved);
      ASSERT_EQ(selection.get_index(next), row);
      ++next;
    }
  }
  ASSERT_EQ(next, approved);
}

void CheckSelections(TableFilterState& state, Vector& values,
                     std::span<const bool> matches) {
  for (const idx_t count : kCounts) {
    for (const idx_t every : {1, 3}) {
      ASSERT_NO_FATAL_FAILURE(CheckRows(state, values, matches, every, count));
    }
  }
}

TEST_F(FilterSelectionTest, ExpressionsWithAndWithoutSelection) {
  auto values = BigIntRows(true);
  const auto* data = FlatVector::GetData<int64_t>(values);
  const auto& validity = FlatVector::Validity(values);
  const auto check = [&](std::unique_ptr<Expression> expression, auto holds) {
    const ExpressionFilter filter{std::move(expression)};
    SCOPED_TRACE(filter.expr->ToString());
    auto state = TableFilterState::Initialize(_context, filter);
    std::array<bool, STANDARD_VECTOR_SIZE> matches;
    for (idx_t row = 0; row < matches.size(); ++row) {
      matches[row] = validity.RowIsValid(row) && holds(data[row]);
    }
    CheckSelections(*state, values, matches);
  };

  check(InList(LogicalType::BIGINT,
               {Value::BIGINT(1), Value::BIGINT(7), Value::BIGINT(42)}),
        [](int64_t value) { return value == 1 || value == 7; });
  auto not_in = std::make_unique<duckdb::BoundOperatorExpression>(
    ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
  not_in->GetChildrenMutable().push_back(
    InList(LogicalType::BIGINT, {Value::BIGINT(1), Value::BIGINT(7)}));
  check(std::move(not_in),
        [](int64_t value) { return value != 1 && value != 7; });
  check(
    std::make_unique<duckdb::BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR, Compare(ExpressionType::COMPARE_EQUAL, 2),
      Compare(ExpressionType::COMPARE_EQUAL, 9)),
    [](int64_t value) { return value == 2 || value == 9; });
  check(InList(LogicalType::BIGINT, {Value::BIGINT(42), Value::BIGINT(43)}),
        [](int64_t) { return false; });
}

TEST_F(FilterSelectionTest, NoRowsOffered) {
  auto values = BigIntRows(false);
  const auto check = [&](std::unique_ptr<Expression> expression) {
    const ExpressionFilter filter{std::move(expression)};
    SCOPED_TRACE(filter.expr->ToString());
    auto state = TableFilterState::Initialize(_context, filter);
    ASSERT_TRUE(state->Cast<ExpressionFilterState>().fast_executor);
    SelectionVector selection;
    idx_t approved = 0;
    EXPECT_EQ(irs::FilterSelection(selection, values, *state,
                                   STANDARD_VECTOR_SIZE, approved),
              0);
    EXPECT_EQ(approved, 0);
    EXPECT_FALSE(selection.IsSet());
  };
  check(Compare(ExpressionType::COMPARE_EQUAL, 3));
  check(std::make_unique<duckdb::BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND,
    Compare(ExpressionType::COMPARE_GREATERTHANOREQUALTO, 2),
    Compare(ExpressionType::COMPARE_LESSTHANOREQUALTO, 5)));
  check(InList(LogicalType::BIGINT, {Value::BIGINT(1), Value::BIGINT(7)}));
}

bool Listed(const Value& value, std::span<const Value> constants) {
  return !value.IsNull() &&
         absl::c_any_of(constants, [&](const Value& literal) {
           return !literal.IsNull() && Value::NotDistinctFrom(value, literal);
         });
}

std::array<bool, STANDARD_VECTOR_SIZE> ListedRows(
  const Vector& values, std::span<const Value> constants) {
  std::array<bool, STANDARD_VECTOR_SIZE> matches;
  for (idx_t row = 0; row < matches.size(); ++row) {
    matches[row] = Listed(values.GetValue(row), constants);
  }
  return matches;
}

void CheckInList(duckdb::ClientContext& context, Vector& values,
                 const std::vector<Value>& constants) {
  const ExpressionFilter filter{InList(values.GetType(), constants)};
  SCOPED_TRACE(filter.expr->ToString());
  auto state = TableFilterState::Initialize(context, filter);
  const auto& executor = state->Cast<ExpressionFilterState>().fast_executor;
  ASSERT_TRUE(executor);
  ASSERT_TRUE(executor->FiltersValues());
  std::array<bool, STANDARD_VECTOR_SIZE> matches;
  const auto type = values.GetType().InternalType();
  const auto width = duckdb::GetTypeIdSize(type);
  const auto* data = FlatVector::GetData(values);
  for (idx_t row = 0; row < matches.size(); ++row) {
    const auto value = values.GetValue(row);
    matches[row] = Listed(value, constants);
    ASSERT_EQ(executor->FilterValue(data + row * width, !value.IsNull()),
              matches[row])
      << row;
  }

  const bool masks = executor->FiltersMasks();
  ASSERT_EQ(masks, type != duckdb::PhysicalType::VARCHAR);
  if (masks) {
    for (const idx_t count : kCounts) {
      SCOPED_TRACE(count);
      std::array<uint64_t, STANDARD_VECTOR_SIZE / 64> mask;
      mask.fill(~uint64_t{0});
      executor->FilterMask(values, count, mask.data());
      for (idx_t row = 0; row < count; ++row) {
        ASSERT_EQ((mask[row / 64] >> (row % 64)) & 1, matches[row]) << row;
      }
    }
  }
  CheckSelections(*state, values, matches);
}

SelectionVector DictionaryIndices(idx_t entries) {
  SelectionVector selection{STANDARD_VECTOR_SIZE};
  for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; ++row) {
    selection.set_index(row, (row * 7) % entries);
  }
  return selection;
}

Vector StoredDictionaryRows(const LogicalType& type, idx_t entries,
                            const auto& entry_of) {
  auto dictionary =
    duckdb::DictionaryVector::CreateReusableDictionary(type, entries);
  for (idx_t entry = 0; entry < entries; ++entry) {
    dictionary->data.SetValue(entry,
                              entry % 9 == 8 ? Value{type} : entry_of(entry));
  }
  Vector values{type, nullptr, 0};
  values.Dictionary(std::move(dictionary), DictionaryIndices(entries),
                    STANDARD_VECTOR_SIZE);
  return values;
}

Vector Rows(const LogicalType& type, const auto& value_of) {
  Vector values{type, STANDARD_VECTOR_SIZE};
  for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; ++row) {
    values.SetValue(row, value_of(row));
  }
  FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
  return values;
}

void CheckType(duckdb::ClientContext& context, const LogicalType& type,
               const auto& value_of) {
  SCOPED_TRACE(type.ToString());
  auto values = Rows(type, [&](idx_t row) {
    return row % 7 == 0 ? Value{type} : value_of(row % 10);
  });
  const std::vector<Value> constants{value_of(1), value_of(4), value_of(7)};
  CheckInList(context, values, constants);
  CheckInList(context, values, {value_of(2), Value{type}, value_of(9)});
  CheckInList(context, values, {value_of(3)});
  CheckInList(context, values, {Value{type}, Value{type}});
  if (type.id() != LogicalType::BOOLEAN) {
    CheckInList(context, values, {value_of(10), value_of(11)});
  }

  const ExpressionFilter filter{InList(type, constants)};
  auto state = TableFilterState::Initialize(context, filter);
  auto stored = StoredDictionaryRows(type, 40, value_of);
  CheckRows(*state, stored, ListedRows(stored, constants), 1);

  Vector dictionary{type, 40};
  for (idx_t entry = 0; entry < 40; ++entry) {
    dictionary.SetValue(entry, value_of(entry));
  }
  FlatVector::SetSize(dictionary, 40);
  Vector unnamed{type, nullptr, 0};
  unnamed.Dictionary(dictionary, 40, DictionaryIndices(40),
                     STANDARD_VECTOR_SIZE);
  CheckRows(*state, unnamed, ListedRows(unnamed, constants), 1);

  auto dense = Rows(type, [&](idx_t row) { return value_of(row % 10); });
  CheckRows(*state, dense, ListedRows(dense, constants), 3);
}

Value Word(std::string_view prefix, idx_t index) {
  return Value{absl::StrCat(
    index % 2 == 0 ? prefix : "a value longer than twelve bytes ", index)};
}

TEST_F(FilterSelectionTest, ConstantListsByType) {
  for (const LogicalType type :
       {LogicalType::TINYINT, LogicalType::SMALLINT, LogicalType::INTEGER,
        LogicalType::BIGINT, LogicalType::HUGEINT, LogicalType::UTINYINT,
        LogicalType::USMALLINT, LogicalType::UINTEGER, LogicalType::UBIGINT,
        LogicalType::UHUGEINT, LogicalType::FLOAT, LogicalType::DOUBLE}) {
    CheckType(_context, type, [&](idx_t i) {
      return Value::BIGINT(static_cast<int64_t>(i)).DefaultCastAs(type);
    });
  }
  CheckType(_context, LogicalType::BOOLEAN,
            [](idx_t i) { return Value::BOOLEAN(i % 2 == 1); });
  CheckType(_context, LogicalType::INTERVAL, [](idx_t i) {
    return Value::INTERVAL(duckdb::Interval::FromMicro(
      static_cast<int64_t>(i) * duckdb::Interval::MICROS_PER_SEC));
  });
  CheckType(_context, LogicalType::VARCHAR,
            [](idx_t i) { return Word("v", i); });
}

TEST_F(FilterSelectionTest, ListsOfThirtyTwoConstants) {
  for (const LogicalType type :
       {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::DOUBLE}) {
    SCOPED_TRACE(type.ToString());
    const auto cast = [&](idx_t i) {
      return Value::BIGINT(static_cast<int64_t>(i)).DefaultCastAs(type);
    };
    auto values = Rows(type, [&](idx_t row) {
      return row % 7 == 0 ? Value{type} : cast(row % 40);
    });
    std::vector<Value> constants;
    constants.reserve(32);
    for (idx_t i = 0; i < 32; ++i) {
      constants.push_back(cast(i * 2));
    }
    CheckInList(_context, values, constants);
  }
}

TEST_F(FilterSelectionTest, StoredDictionaryEntries) {
  const auto word = [](idx_t i) { return Word("w", i); };
  const std::vector<Value> constants{
    word(3), word(10), word(2999), word(2), Value{"absent"},
  };
  const ExpressionFilter filter{InList(LogicalType::VARCHAR, constants)};
  auto state = TableFilterState::Initialize(_context, filter);
  ASSERT_TRUE(state->Cast<ExpressionFilterState>().fast_executor);
  for (const idx_t entries : {40, 3000}) {
    for (const idx_t shift : {0, 1}) {
      SCOPED_TRACE(absl::StrCat(entries, " entries shifted by ", shift));
      auto values =
        StoredDictionaryRows(LogicalType::VARCHAR, entries,
                             [&](idx_t i) { return word(i + shift); });
      const auto matches = ListedRows(values, constants);
      for (const idx_t every : {3, 1, 3}) {
        CheckRows(*state, values, matches, every);
      }
    }
  }

  auto flat = Rows(LogicalType::VARCHAR, [&](idx_t row) {
    return row % 7 == 0 ? Value{LogicalType::VARCHAR} : word(row % 12);
  });
  SelectionVector reversed{STANDARD_VECTOR_SIZE};
  for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; ++row) {
    reversed.set_index(row, STANDARD_VECTOR_SIZE - 1 - row);
  }
  Vector sliced{flat, reversed, STANDARD_VECTOR_SIZE};
  CheckRows(*state, sliced, ListedRows(sliced, constants), 1);

  const std::vector<Value> numbers{
    Value::BIGINT(5),
    Value::BIGINT(200000),
    Value::BIGINT(77),
  };
  const ExpressionFilter numbers_filter{InList(LogicalType::BIGINT, numbers)};
  auto numbers_state = TableFilterState::Initialize(_context, numbers_filter);
  auto many = StoredDictionaryRows(LogicalType::BIGINT, 200001, [](idx_t i) {
    return Value::BIGINT(static_cast<int64_t>(i));
  });
  CheckRows(*numbers_state, many, ListedRows(many, numbers), 1);
}

TEST_F(FilterSelectionTest, AllOfferedRowsMatchOneConstant) {
  std::vector<idx_t> fours;
  fours.reserve((STANDARD_VECTOR_SIZE + 9) / 10);
  auto values = Rows(LogicalType::BIGINT, [&](idx_t row) {
    if (row % 7 == 0) {
      return Value{LogicalType::BIGINT};
    }
    if (row % 10 == 4) {
      fours.push_back(row);
    }
    return Value::BIGINT(static_cast<int64_t>(row % 10));
  });
  auto all_fours =
    Rows(LogicalType::BIGINT, [](idx_t) { return Value::BIGINT(4); });
  const auto check = [&](int64_t first, int64_t second) {
    const ExpressionFilter filter{InList(
      LogicalType::BIGINT, {Value::BIGINT(first), Value::BIGINT(second)})};
    SCOPED_TRACE(filter.expr->ToString());
    auto state = TableFilterState::Initialize(_context, filter);
    ASSERT_TRUE(state->Cast<ExpressionFilterState>().fast_executor);

    SelectionVector selection{STANDARD_VECTOR_SIZE};
    for (idx_t i = 0; i < fours.size(); ++i) {
      selection.set_index(i, fours[i]);
    }
    idx_t approved = fours.size();
    ASSERT_EQ(irs::FilterSelection(selection, values, *state,
                                   STANDARD_VECTOR_SIZE, approved),
              fours.size());
    ASSERT_EQ(approved, fours.size());
    for (idx_t i = 0; i < fours.size(); ++i) {
      ASSERT_EQ(selection.get_index(i), fours[i]);
    }

    SelectionVector every_row;
    approved = STANDARD_VECTOR_SIZE;
    ASSERT_EQ(irs::FilterSelection(every_row, all_fours, *state,
                                   STANDARD_VECTOR_SIZE, approved),
              STANDARD_VECTOR_SIZE);
    EXPECT_EQ(approved, STANDARD_VECTOR_SIZE);
    EXPECT_FALSE(every_row.IsSet());
  };
  check(4, 7);
  check(9, 4);
}

TEST_F(FilterSelectionTest, InListExecutorChoice) {
  const auto check = [&](std::unique_ptr<Expression> expression, bool fast) {
    const ExpressionFilter filter{std::move(expression)};
    auto state = TableFilterState::Initialize(_context, filter);
    const auto& executors = state->Cast<ExpressionFilterState>();
    EXPECT_TRUE(executors.executor);
    EXPECT_EQ(static_cast<bool>(executors.fast_executor), fast);
  };
  const std::vector<Value> constants{Value::BIGINT(1), Value::BIGINT(2)};
  const std::vector<Value> mixed{Value::BIGINT(1), Value::INTEGER(2)};
  check(InList(LogicalType::BIGINT, constants), true);
  check(InList(LogicalType::BIGINT, {}), false);
  check(InList(LogicalType::BIGINT, mixed), false);

  // #3583 enabled fast IN comparisons inside selectivity filters for runtime
  // join filters. A mixed-type list still needs the expression executor.
  const auto optional = [](const std::vector<Value>& list) {
    return duckdb::CreateSelectivityOptionalFilterExpression(
      InList(LogicalType::BIGINT, list), LogicalType::BIGINT, 0.5f, 6);
  };
  check(optional(mixed), false);
  const ExpressionFilter filter{optional(constants)};
  auto state = TableFilterState::Initialize(_context, filter);
  const auto& executors = state->Cast<ExpressionFilterState>();
  ASSERT_TRUE(executors.executor);
  ASSERT_TRUE(executors.fast_executor);
  auto values = BigIntRows(false);
  CheckSelections(*state, values, ListedRows(values, constants));
}

}  // namespace
