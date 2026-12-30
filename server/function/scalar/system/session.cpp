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

#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/system/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

catalog::Lookup LookupOf(ClientContext& context, const Expression& call) {
  return catalog::RunLookup(
    context, downCast<BoundFunctionExpression>(call).Scope().get());
}

Value NameValue(std::string_view name) {
  return Value{name}.WithType(irs::pg::NAME());
}

void CurrentQuery(DataChunk& input, ExpressionState& state, Vector& result) {
  const auto& context = sdb::ConnectionContext::Get(state.GetContext());
  result.Reference(context.HasActiveQuery() ? Value{context.GetCurrentQuery()}
                                            : Value{LogicalType::VARCHAR},
                   count_t(input.size()));
}

void CurrentDatabase(DataChunk& input, ExpressionState& state, Vector& result) {
  const auto lookup = LookupOf(state.GetContext(), state.expr);
  const auto place = lookup.Scope().place;
  result.Reference(place ? NameValue(lookup.View().Get(place).header.name)
                         : Value{irs::pg::NAME()},
                   count_t(input.size()));
}

void CurrentSchema(DataChunk& input, ExpressionState& state, Vector& result) {
  const auto schemas =
    LookupOf(state.GetContext(), state.expr).SchemasOnPath(false);
  result.Reference(
    schemas.empty() ? Value{irs::pg::NAME()} : NameValue(schemas.front().name),
    count_t(input.size()));
}

struct SchemaLists final : FunctionLocalState {
  static constexpr idx_t kNull = 2;
  static constexpr idx_t kCount = 3;

  explicit SchemaLists(const catalog::Lookup& lookup)
    : lists{LogicalType::LIST(irs::pg::NAME()), kCount} {
    for (const bool implicit : {false, true}) {
      std::vector<Value> names;
      for (const auto& schema : lookup.SchemasOnPath(implicit)) {
        names.push_back(NameValue(schema.name));
      }
      lists.SetValue(implicit, Value::LIST(irs::pg::NAME(), std::move(names)));
    }
    lists.SetValue(kNull, Value{lists.GetType()});
    FlatVector::SetSize(lists, count_t(kCount));
  }

  Vector lists;
};

std::unique_ptr<FunctionLocalState> InitSchemaLists(
  ExpressionState& state, const BoundFunctionExpression& call, FunctionData*) {
  return std::make_unique<SchemaLists>(LookupOf(state.GetContext(), call));
}

void CurrentSchemas(DataChunk& input, ExpressionState& state, Vector& result) {
  auto& lists =
    downCast<SchemaLists>(*ExecuteFunctionState::GetFunctionState(state)).lists;
  const VectorIterator<bool> include_implicit{input.data[0]};
  const auto list_of = [&](idx_t row) -> idx_t {
    const auto include = include_implicit[row];
    return include.IsValid() ? include.GetValue() : SchemaLists::kNull;
  };
  const idx_t count = input.size();
  if (input.AllConstant()) {
    ConstantVector::Reference(result, count_t(count), lists, list_of(0),
                              SchemaLists::kCount);
    return;
  }
  SelectionVector rows{count};
  for (idx_t row = 0; row < count; ++row) {
    rows.set_index(row, list_of(row));
  }
  result.Slice(lists, rows, count);
}

struct SchemasOnPath final : FunctionLocalState {
  explicit SchemasOnPath(const catalog::Lookup& lookup)
    : view{lookup.View()}, schemas{lookup.SchemasOnPath(true)} {}

  std::string_view PlaceOf(const catalog::SchemaOnPath& schema) const {
    return schema.place ? view.Get(schema.place).header.name
                        : catalog::kTemporarySchema;
  }
  bool Contains(std::string_view place, std::string_view name) const {
    return absl::c_any_of(schemas, [&](const catalog::SchemaOnPath& schema) {
      return schema.name == name && PlaceOf(schema) == place;
    });
  }

  const catalog::CatalogView& view;
  const std::vector<catalog::SchemaOnPath> schemas;
};

std::unique_ptr<FunctionLocalState> InitSchemasOnPath(
  ExpressionState& state, const BoundFunctionExpression& call, FunctionData*) {
  return std::make_unique<SchemasOnPath>(LookupOf(state.GetContext(), call));
}

void InSearchPath(DataChunk& input, ExpressionState& state, Vector& result) {
  const auto& path =
    downCast<SchemasOnPath>(*ExecuteFunctionState::GetFunctionState(state));
  BinaryExecutor::Execute<string_t, string_t, bool>(
    input.data[0], input.data[1], result, [&](string_t place, string_t schema) {
      return path.Contains(place.AsView(), schema.AsView());
    });
}

void CurrentTransactionId(DataChunk& input, ExpressionState& state,
                          Vector& result) {
  result.Reference(
    Value::UBIGINT(
      sdb::ConnectionContext::Get(state.GetContext()).Transaction().Id()),
    count_t(input.size()));
}

ScalarFunction WithinQuery(ScalarFunction function) {
  function.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  return function;
}

}  // namespace

ScalarFunction CurrentQueryFun::GetFunction() {
  ScalarFunction function{{}, LogicalType::VARCHAR, CurrentQuery};
  function.SetStability(FunctionStability::VOLATILE);
  return function;
}

ScalarFunction CurrentSchemaFun::GetFunction() {
  return WithinQuery({{}, irs::pg::NAME(), CurrentSchema});
}

ScalarFunction CurrentDatabaseFun::GetFunction() {
  return WithinQuery({{}, irs::pg::NAME(), CurrentDatabase});
}

ScalarFunction CurrentSchemasFun::GetFunction() {
  auto function = WithinQuery({{},
                               LogicalType::LIST(irs::pg::NAME()),
                               CurrentSchemas,
                               nullptr,
                               nullptr,
                               InitSchemaLists});
  function.GetSignature().AddParameter("include_implicit",
                                       LogicalType::BOOLEAN);
  return function;
}

ScalarFunction InSearchPathFun::GetFunction() {
  auto function = WithinQuery({{},
                               LogicalType::BOOLEAN,
                               InSearchPath,
                               nullptr,
                               nullptr,
                               InitSchemasOnPath});
  function.GetSignature()
    .AddParameter("database_name", LogicalType::VARCHAR)
    .AddParameter("schema_name", LogicalType::VARCHAR);
  return function;
}

ScalarFunction TxidCurrentFun::GetFunction() {
  return WithinQuery({{}, LogicalType::UBIGINT, CurrentTransactionId});
}

}  // namespace duckdb
