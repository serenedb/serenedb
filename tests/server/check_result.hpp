////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <gtest/gtest.h>

#include <cstddef>
#include <initializer_list>

#include "iresearch/types/value.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb::test {

inline void CheckColumn(QueryResult& result, size_t column,
                        std::initializer_list<Value> expected) {
  result.ThrowIfError();
  ASSERT_LT(column, result.ColumnCount());
  ASSERT_EQ(result.RowCount(), expected.size());
  size_t row = 0;
  for (const auto& value : expected) {
    EXPECT_TRUE(Value::DefaultValuesAreEqual(
      result.Collection().GetValue(column, row), value))
      << column << ", " << row;
    ++row;
  }
}

inline void CheckRows(QueryResult& result, QueryResult& expected) {
  result.ThrowIfError();
  expected.ThrowIfError();
  ASSERT_EQ(result.GetTypes(), expected.GetTypes());
  ASSERT_EQ(result.RowCount(), expected.RowCount());
  for (size_t column = 0; column < expected.ColumnCount(); ++column) {
    for (size_t row = 0; row < expected.RowCount(); ++row) {
      EXPECT_TRUE(Value::DefaultValuesAreEqual(
        result.Collection().GetValue(column, row),
        expected.Collection().GetValue(column, row)))
        << column << ", " << row;
    }
  }
}

}  // namespace duckdb::test
