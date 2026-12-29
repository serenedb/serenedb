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

#include <absl/strings/match.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/session/connection.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {

using irs::utils::downCast;

namespace {
namespace {

struct NonSerializableGlobalState : public GlobalTableFunctionState {
  bool emitted = false;
};

struct NonSerializableBindData : public TableFunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    throw InternalException("Copy not supported for NonSerializableBindData");
  }

  bool Equals(const FunctionData& other) const final { return false; }

  bool SupportStatementCache() const final { return false; }
};

std::unique_ptr<FunctionData> NonSerializableBind(
  ClientContext&, TableFunctionBindInput&,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  return_types.emplace_back(LogicalType::INTEGER);
  names.emplace_back("i");
  return std::make_unique<NonSerializableBindData>();
}

std::unique_ptr<GlobalTableFunctionState> NonSerializableInit(
  ClientContext&, TableFunctionInitInput&) {
  return std::make_unique<NonSerializableGlobalState>();
}

void NonSerializableFunction(ClientContext&, TableFunctionInput& data,
                             DataChunk& output) {
  auto& state = downCast<NonSerializableGlobalState>(*data.global_state);
  if (state.emitted) {
    output.SetChildCardinality(0);
    return;
  }
  auto result_data = FlatVector::GetDataMutable<int32_t>(output.data[0]);
  result_data[0] = 42;
  output.SetChildCardinality(1);
  state.emitted = true;
}

void RegisterNonSerializableTableFunction(BuiltinFunctions& loader) {
  TableFunction table_function("nonserial_tf", {}, NonSerializableFunction,
                               NonSerializableBind, NonSerializableInit);

  loader.AddFunction(std::move(table_function));
}
SDB_TEST_FUNCTIONS kNonSerializable{"nonserial_tf",
                                    &RegisterNonSerializableTableFunction};

std::string GetExplainPlan(Connection& con, const std::string& query) {
  auto result = con.Query("EXPLAIN " + query);
  result->ThrowIfError();

  std::string explain;
  for (idx_t row = 0; row < result->RowCount(); row++) {
    for (idx_t col = 0; col < result->ColumnCount(); col++) {
      explain += result->Collection().GetValue(col, row).ToString();
      explain += "\n";
    }
  }
  return explain;
}

}  // namespace

TEST(CommonSubplanNonserializableTest,
     CommonSubplanSkipsTableFunctionsWithoutSerializationCallbacks) {
  Connection con;

  const std::string query =
    "SELECT lhs.c, rhs.c "
    "FROM (SELECT count(*) AS c FROM nonserial_tf()) lhs "
    "CROSS JOIN (SELECT count(*) AS c FROM nonserial_tf()) rhs";

  auto result = con.Query(query);
  result->ThrowIfError();
  ASSERT_TRUE(result->RowCount() == 1);
  ASSERT_TRUE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
  ASSERT_TRUE(result->Collection().GetValue(1, 0).GetValue<int64_t>() == 1);

  con.Query("SET explain_output='optimized_only'")->ThrowIfError();
  const auto explain = GetExplainPlan(con, query);
  ASSERT_TRUE(!absl::StrContains(explain, "__common_subplan_"));
}

}  // namespace
}  // namespace duckdb
