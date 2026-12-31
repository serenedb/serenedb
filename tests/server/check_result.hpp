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

#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <cstddef>
#include <initializer_list>
#include <memory>

#include "iresearch/types/value.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_state.hpp"

namespace duckdb::test {

inline QueryResultState RunUntilObservable(QueryResult& result) {
  while (true) {
    auto wake = std::make_shared<absl::Notification>();
    const auto state = result.ExecuteTask([wake] { wake->Notify(); });
    if (IsObservable(state) ||
        (state != QueryResultState::NOT_READY &&
         !wake->WaitForNotificationWithTimeout(absl::Seconds(10)))) {
      return state;
    }
  }
}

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
