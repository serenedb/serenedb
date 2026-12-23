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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/enums/operator_result_type.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/numeric_utils.hpp>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/size.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/common/vector_size.hpp>
#include <iresearch/execution/execution_context.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/function.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/table_filter_set.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

namespace {

using duckdb::ClientContext;
using duckdb::count_t;
using duckdb::DataChunk;
using duckdb::ExecutionContext;
using duckdb::FunctionData;
using duckdb::GlobalTableFunctionState;
using duckdb::Identifier;
using duckdb::idx_t;
using duckdb::LocalTableFunctionState;
using duckdb::LogicalType;
using duckdb::OperatorFinalizeResultType;
using duckdb::OperatorResultType;
using duckdb::TableFunction;
using duckdb::TableFunctionBindInput;
using duckdb::TableFunctionData;
using duckdb::TableFunctionInitInput;
using duckdb::TableFunctionInput;
using duckdb::Value;

struct RowSums final : LocalTableFunctionState {
  std::vector<int32_t> sums;
  idx_t next = 0;
};

std::unique_ptr<FunctionData> BindSum(ClientContext&, TableFunctionBindInput&,
                                      std::vector<LogicalType>& types,
                                      std::vector<Identifier>& names) {
  types.emplace_back(LogicalType::INTEGER);
  names.emplace_back("total");
  return std::make_unique<TableFunctionData>();
}

std::unique_ptr<GlobalTableFunctionState> InitSum(ClientContext&,
                                                  TableFunctionInitInput&) {
  return std::make_unique<GlobalTableFunctionState>();
}

std::unique_ptr<LocalTableFunctionState> InitRowSums(
  ExecutionContext&, TableFunctionInitInput&, GlobalTableFunctionState*) {
  return std::make_unique<RowSums>();
}

void EmitSums(RowSums& state, DataChunk& output, idx_t count) {
  auto writer = duckdb::FlatVector::Writer<int32_t>(output.data[0], count);
  for (idx_t row = 0; row < count; ++row) {
    writer.WriteValue(state.sums[state.next++]);
  }
  output.SetChildCardinality(count);
  if (state.next == state.sums.size()) {
    state.sums.clear();
    state.next = 0;
  }
}

OperatorResultType ThrottlingSum(ExecutionContext& context,
                                 TableFunctionInput& data, DataChunk& input,
                                 DataChunk& output) {
  auto& state = data.local_state->Cast<RowSums>();
  const auto base = state.sums.size();
  const auto count = input.size();
  state.sums.resize(base + count, 0);
  for (const auto& column : input.data) {
    if (column.GetType() != LogicalType::INTEGER) {
      continue;
    }
    duckdb::UnifiedVectorFormat values;
    column.ToUnifiedFormat(values);
    const auto* numbers = values.GetData<int32_t>();
    for (idx_t row = 0; row < count; ++row) {
      state.sums[base + row] += numbers[values.sel->get_index(row)];
    }
  }

  const auto pending = state.sums.size() - state.next;
  const auto mode =
    duckdb::PhysicalOperator::SelectOperatorCachingMode(context);
  EmitSums(state, output,
           mode == duckdb::OperatorCachingMode::UNORDERED
             ? std::min<idx_t>(pending, 1)
             : pending);
  return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalizeResultType FlushSum(ExecutionContext&, TableFunctionInput& data,
                                    DataChunk& output) {
  auto& state = data.local_state->Cast<RowSums>();
  if (state.next == state.sums.size()) {
    return OperatorFinalizeResultType::FINISHED;
  }
  EmitSums(state, output, 1);
  return OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
}

std::unique_ptr<FunctionData> BindStruct(ClientContext&,
                                         TableFunctionBindInput&,
                                         std::vector<LogicalType>& types,
                                         std::vector<Identifier>& names) {
  types = {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR};
  names = {"outer_i", "limit_value", "label_value"};
  return std::make_unique<TableFunctionData>();
}

OperatorResultType LateralStructEcho(ExecutionContext&, TableFunctionInput&,
                                     DataChunk& input, DataChunk& output) {
  for (idx_t row = 0; row < input.size(); ++row) {
    const auto value = input.data[0].GetValue(row);
    const auto& children = duckdb::StructValue::GetChildren(value);
    for (idx_t column = 0; column < children.size(); ++column) {
      output.data[column].Append(children[column]);
    }
  }
  output.SetChildCardinality(input.size());
  return OperatorResultType::NEED_MORE_INPUT;
}

const duckdb::TableFilterSet* ReceivedFilters(
  const TableFunctionInitInput& input) {
  const auto* filters = input.filters.get();
  return filters && (filters->HasFilters() || filters->HasMultiColumnFilters())
           ? filters
           : nullptr;
}

struct EchoState final : GlobalTableFunctionState {
  explicit EchoState(TableFunctionInitInput& input)
    : filters{ReceivedFilters(input)},
      columns{std::move(input.column_ids)},
      projection{input.projection_ids} {
    types.reserve(columns.size());
    for (const auto column : columns) {
      types.emplace_back(column < 2 ? LogicalType::INTEGER
                                    : LogicalType::BIGINT);
    }
  }

  const duckdb::TableFilterSet* filters;
  std::vector<duckdb::column_t> columns;
  std::vector<idx_t> projection;
  std::vector<LogicalType> types;
};

std::unique_ptr<FunctionData> BindEcho(ClientContext&, TableFunctionBindInput&,
                                       std::vector<LogicalType>& types,
                                       std::vector<Identifier>& names) {
  types = {LogicalType::INTEGER, LogicalType::INTEGER};
  names = {"value", "filter_state"};
  return std::make_unique<TableFunctionData>();
}

std::unique_ptr<GlobalTableFunctionState> InitEcho(
  ClientContext&, TableFunctionInitInput& input) {
  return std::make_unique<EchoState>(input);
}

void ProjectEcho(const EchoState& state, const DataChunk& candidates,
                 DataChunk& output) {
  const auto count = state.projection.empty() ? candidates.ColumnCount()
                                              : state.projection.size();
  for (idx_t i = 0; i < count; ++i) {
    const auto source = state.projection.empty() ? i : state.projection[i];
    output.data[i].Reference(candidates.data[source]);
  }
  output.SetChildCardinality(candidates.size());
}

struct FilterState final : LocalTableFunctionState {
  explicit FilterState(const TableFunctionInitInput& input)
    : received{static_cast<bool>(ReceivedFilters(input))} {}

  bool received;
};

std::unique_ptr<LocalTableFunctionState> InitFilter(
  ExecutionContext&, TableFunctionInitInput& input, GlobalTableFunctionState*) {
  return std::make_unique<FilterState>(input);
}

OperatorResultType FilterPushdownEcho(ExecutionContext& context,
                                      TableFunctionInput& data,
                                      DataChunk& input, DataChunk& output) {
  const auto& global = data.global_state->Cast<EchoState>();
  const auto& local = data.local_state->Cast<FilterState>();
  DataChunk candidates;
  candidates.InitializeEmpty(global.types);
  for (idx_t i = 0; i < global.columns.size(); ++i) {
    auto& candidate = candidates.data[i];
    switch (global.columns[i]) {
      case 0:
        candidate.Reference(input.data[0]);
        break;
      case 1: {
        const int32_t state =
          static_cast<bool>(global.filters) + 2 * local.received;
        candidate.Reference(Value::INTEGER(state), count_t{input.size()});
        break;
      }
      default:
        ADD_FAILURE() << "Unexpected filter column " << global.columns[i];
        return OperatorResultType::FINISHED;
    }
  }
  candidates.SetChildCardinality(input.size());
  if (global.filters) {
    EXPECT_FALSE(global.filters->HasMultiColumnFilters());
    for (const auto& entry : *global.filters) {
      const auto i = entry.GetIndex().GetIndex();
      const duckdb::BoundReferenceExpression column{
        candidates.data[i].GetType(), i};
      const auto expression = entry.Filter().ToExpression(column);
      duckdb::ExpressionExecutor executor{context.client, *expression};
      duckdb::SelectionVector selected{candidates.size()};
      const auto count = executor.SelectExpression(candidates, selected);
      candidates.Slice(selected, count);
    }
  }
  ProjectEcho(global, candidates, output);
  return OperatorResultType::NEED_MORE_INPUT;
}

struct OrdinalityState final : LocalTableFunctionState {
  idx_t offset = 0;
};

std::unique_ptr<LocalTableFunctionState> InitOrdinality(
  ExecutionContext&, TableFunctionInitInput&, GlobalTableFunctionState*) {
  return std::make_unique<OrdinalityState>();
}

OperatorResultType OrdinalityEcho(ExecutionContext& context,
                                  TableFunctionInput& data, DataChunk& input,
                                  DataChunk& output) {
  const auto& global = data.global_state->Cast<EchoState>();
  auto& local = data.local_state->Cast<OrdinalityState>();
  const auto count =
    duckdb::NumericCast<idx_t>(input.GetValue(0, 0).GetValue<int32_t>());
  const auto batch =
    std::min<idx_t>(count - local.offset, STANDARD_VECTOR_SIZE);
  DataChunk candidates;
  candidates.Initialize(context.client, global.types);
  for (idx_t i = 0; i < global.columns.size(); ++i) {
    auto& candidate = candidates.data[i];
    switch (global.columns[i]) {
      case 0: {
        auto writer = duckdb::FlatVector::Writer<int32_t>(candidate, batch);
        for (idx_t row = 0; row < batch; ++row) {
          writer.WriteValue(
            duckdb::NumericCast<int32_t>(local.offset + row + 1));
        }
        break;
      }
      case 1:
        candidate.Reference(Value::INTEGER(static_cast<bool>(global.filters)),
                            count_t{batch});
        break;
      default:
        candidate.Reference(Value::BIGINT(0), count_t{batch});
        break;
    }
  }
  candidates.SetChildCardinality(batch);
  ProjectEcho(global, candidates, output);
  local.offset += batch;
  if (local.offset < count) {
    return OperatorResultType::HAVE_MORE_OUTPUT;
  }
  local.offset = 0;
  return OperatorResultType::NEED_MORE_INPUT;
}

TableFunction Echo(Identifier name, const LogicalType& argument,
                   duckdb::table_in_out_function_t function,
                   duckdb::table_function_init_local_t init) {
  TableFunction echo{std::move(name), {argument}, nullptr,
                     BindEcho,        InitEcho,   init};
  echo.in_out_function = function;
  echo.projection_pushdown = true;
  echo.filter_pushdown = true;
  echo.filter_prune = true;
  return echo;
}

class TableInOutTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    // The embedded catalog is shared, so the two sum tests need one
    // registration.
    duckdb::BuiltinFunctions functions{irs::Runtime::Get().Db()};
    TableFunction sum{"throttling_sum", {LogicalType::TABLE}, nullptr, BindSum,
                      InitSum,          InitRowSums};
    sum.in_out_function = ThrottlingSum;
    sum.in_out_function_final = FlushSum;
    functions.AddFunction(std::move(sum));

    const auto type = LogicalType::STRUCT({{"outer_i", LogicalType::BIGINT},
                                           {"limit", LogicalType::BIGINT},
                                           {"label", LogicalType::VARCHAR}});
    TableFunction lateral{"lateral_struct_echo", {type}, nullptr, BindStruct};
    lateral.in_out_function = LateralStructEcho;
    functions.AddFunction(std::move(lateral));

    const auto add_filter = [&](Identifier name, const LogicalType& argument,
                                bool prune, bool type_limited) {
      auto echo =
        Echo(std::move(name), argument, FilterPushdownEcho, InitFilter);
      echo.filter_prune = prune;
      if (type_limited) {
        echo.supports_pushdown_type = [](const FunctionData&, idx_t column) {
          return column == 0;
        };
      }
      functions.AddFunction(std::move(echo));
    };
    add_filter("filter_pushdown_echo", LogicalType::TABLE, true, false);
    add_filter("filter_pushdown_echo_no_prune", LogicalType::TABLE, false,
               false);
    add_filter("type_limited_filter_echo", LogicalType::TABLE, false, true);
    add_filter("lateral_filter_pushdown_echo", LogicalType::INTEGER, true,
               false);
    add_filter("lateral_type_limited_filter_echo", LogicalType::INTEGER, true,
               true);

    functions.AddFunction(Echo("ordinality_echo", LogicalType::INTEGER,
                               OrdinalityEcho, InitOrdinality));
    auto complex = Echo("complex_ordinality_echo", LogicalType::INTEGER,
                        OrdinalityEcho, InitOrdinality);
    complex.pushdown_complex_filter =
      [](ClientContext&, duckdb::LogicalGet&, FunctionData*,
         std::vector<std::unique_ptr<duckdb::Expression>>& filters) {
        filters.clear();
      };
    functions.AddFunction(std::move(complex));
  }

  template<size_t Rows, size_t Columns>
  void Check(std::string_view sql, const Value (&expected)[Rows][Columns],
             idx_t count = Rows) {
    SCOPED_TRACE(sql);
    const auto result = _connection.Query(sql);
    ASSERT_FALSE(result->HasError()) << result->GetError();
    ASSERT_EQ(result->GetNames().size(), Columns);
    ASSERT_EQ(result->GetTypes().size(), Columns);
    ASSERT_EQ(result->RowCount(), count);
    const auto& values = result->Collection();
    for (idx_t row = 0; row < Rows; ++row) {
      for (idx_t column = 0; column < Columns; ++column) {
        const auto actual = values.GetValue(column, row);
        const auto& wanted = expected[row][column];
        EXPECT_TRUE(Value::DefaultValuesAreEqual(actual, wanted))
          << "row " << row << ", column " << column << " got "
          << actual.ToSQLString() << ", expected " << wanted.ToSQLString();
      }
    }
  }

  duckdb::Connection _connection{irs::Runtime::Get().Db()};
};

TEST_F(TableInOutTest, CachingAndRepeatedFinalization) {
  Check(
    "SELECT * FROM throttling_sum((SELECT i::INTEGER, (i+1)::INTEGER AS j "
    "FROM range(0,3) tbl(i)))",
    {{1}, {3}, {5}});
  Check(
    "SELECT sum(total) FROM throttling_sum((SELECT i::INTEGER, "
    "(i+1)::INTEGER AS j FROM range(0,130000) tbl(i)))",
    {{Value::BIGINT(16900000000)}});
}

TEST_F(TableInOutTest, ParallelExecutionWithCaching) {
  // Keep the CTAS local to this connection in the shared embedded catalog.
  _connection
    .Query(
      "CREATE TEMP TABLE test_data AS SELECT i::INTEGER "
      "FROM range(0,200000) tbl(i)")
    ->ThrowIfError();
  // SereneDB scans have no insertion order. Order the input so the original
  // prefix still checks the order emitted by the function.
  Check("SELECT * FROM throttling_sum((SELECT * FROM test_data ORDER BY 1))",
        {{0}, {1}, {2}, {3}, {4}, {5}}, 200000);
}

TEST_F(TableInOutTest, LateralStructPreservesConstantFields) {
  Check(R"(
    SELECT echoed.outer_i, echoed.limit_value, echoed.label_value
    FROM range(3) outer_rows(i)
    CROSS JOIN LATERAL lateral_struct_echo({'outer_i': i, 'limit': 1, 'label': 'fixed'}) AS echoed
    ORDER BY echoed.outer_i
  )",
        {{0, 1, "fixed"}, {1, 1, "fixed"}, {2, 1, "fixed"}});
}

TEST_F(TableInOutTest, FilterPushdown) {
  Check(R"(
    SELECT value, filter_state
    FROM filter_pushdown_echo((SELECT i::INTEGER AS value FROM range(3) t(i)))
    WHERE value = 1
  )",
        {{1, 3}});
  Check(R"(
    SELECT filter_state
    FROM filter_pushdown_echo((SELECT i::INTEGER AS value FROM range(3) t(i)))
    WHERE value > 0 AND value < 2
  )",
        {{3}});
  Check(R"(
    SELECT filter_state
    FROM filter_pushdown_echo_no_prune((SELECT i::INTEGER AS value FROM range(3) t(i)))
    WHERE value = 1
  )",
        {{3}});
}

TEST_F(TableInOutTest, TypeLimitedFiltersStayAboveFunction) {
  Check(R"(
    SELECT value, filter_state
    FROM type_limited_filter_echo((SELECT i::INTEGER AS value FROM range(3) t(i)))
    WHERE value = 1
  )",
        {{1, 0}});
  Check(R"(
    SELECT count(*)
    FROM type_limited_filter_echo((SELECT i::INTEGER AS value FROM range(3) t(i)))
    WHERE filter_state = 3
  )",
        {{0}});
}

TEST_F(TableInOutTest, CorrelatedFiltersStayAboveFunction) {
  Check(R"(
    SELECT echoed.value, echoed.filter_state
    FROM range(3) outer_rows(i),
    LATERAL lateral_filter_pushdown_echo(i::INTEGER) echoed
    WHERE echoed.value = outer_rows.i % 2
    ORDER BY echoed.value
  )",
        {{0, 0}, {1, 0}});
  auto result = _connection.Query(R"(
    SELECT outer_rows.i, echoed.value
    FROM range(3) outer_rows(i),
    LATERAL lateral_type_limited_filter_echo(i::INTEGER) echoed
    WHERE echoed.filter_state = 3
    ORDER BY outer_rows.i
  )");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  EXPECT_EQ(result->RowCount(), 0);
}

TEST_F(TableInOutTest, OrdinalityReportsUnfilteredPositions) {
  Check(R"(
    SELECT echoed.value, echoed.ordinality, echoed.filter_state
    FROM range(1) outer_rows(i),
    LATERAL ordinality_echo((5 + outer_rows.i)::INTEGER) WITH ORDINALITY echoed
    ORDER BY echoed.value
  )",
        {{1, 1, 0}, {2, 2, 0}, {3, 3, 0}, {4, 4, 0}, {5, 5, 0}});
  Check(R"(
    SELECT echoed.value, echoed.ordinality, echoed.filter_state
    FROM range(1) outer_rows(i),
    LATERAL ordinality_echo((5 + outer_rows.i)::INTEGER) WITH ORDINALITY echoed
    WHERE echoed.value = 4
  )",
        {{4, 4, 0}});
  Check(R"(
    SELECT outer_rows.i, echoed.value, echoed.ordinality
    FROM range(1, 4) outer_rows(i),
    LATERAL ordinality_echo(i::INTEGER) WITH ORDINALITY echoed
    WHERE echoed.value >= 2
    ORDER BY outer_rows.i, echoed.value
  )",
        {{2, 2, 2}, {3, 2, 2}, {3, 3, 3}});
  Check(R"(
    SELECT echoed.value, echoed.ordinality
    FROM range(1) outer_rows(i),
    LATERAL ordinality_echo((5 + outer_rows.i)::INTEGER) WITH ORDINALITY echoed
    WHERE echoed.ordinality > 3
    ORDER BY echoed.ordinality
  )",
        {{4, 4}, {5, 5}});
  Check(R"(
    SELECT echoed.value, echoed.ordinality
    FROM range(1) outer_rows(i),
    LATERAL complex_ordinality_echo((5 + outer_rows.i)::INTEGER) WITH ORDINALITY echoed
    WHERE echoed.value = 4
  )",
        {{4, 4}});
}

}  // namespace
