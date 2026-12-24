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
#include <string>
#include <utility>
#include <vector>

#include "catalog/lookup.h"
#include "catalog/search_path.h"
#include "catalog/session.h"
#include "catalog/transaction.h"
#include "catalog/view.h"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/pg/catalog/oids.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

catalog::Lookup LookupOf(ClientContext& context, const Expression& call) {
  return catalog::RunLookup(
    context, call.Cast<BoundFunctionExpression>().Scope().get());
}

const std::string* CurrentPlaceName(ClientContext& context) {
  const auto oid = context.Session().Place();
  return oid ? &context.View().Get(oid).header.name : nullptr;
}

void CurrentQuery(DataChunk& input, ExpressionState& state, Vector& result) {
  result.Reference(Value{state.GetContext().GetCurrentQuery()},
                   count_t(input.size()));
}

void CurrentDatabase(DataChunk& input, ExpressionState& state, Vector& result) {
  const auto* name = CurrentPlaceName(state.GetContext());
  result.Reference(name ? Value{*name} : Value{LogicalType::VARCHAR},
                   count_t(input.size()));
}

void CurrentSchema(DataChunk& input, ExpressionState& state, Vector& result) {
  auto schemas =
    LookupOf(state.GetContext(), state.expr).SchemasOnPath(false);
  result.Reference(schemas.empty() ? Value{LogicalType::VARCHAR}
                                   : Value{std::move(schemas.front())},
                   count_t(input.size()));
}

struct SchemaLists final : FunctionLocalState {
  static constexpr idx_t kNull = 2;
  static constexpr idx_t kCount = 3;

  explicit SchemaLists(const catalog::Lookup& lookup)
    : lists{LogicalType::LIST(LogicalType::VARCHAR), kCount} {
    for (const bool implicit : {false, true}) {
      std::vector<Value> names;
      for (auto& name : lookup.SchemasOnPath(implicit)) {
        names.emplace_back(std::move(name));
      }
      lists.SetValue(implicit,
                     Value::LIST(LogicalType::VARCHAR, std::move(names)));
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
  auto& lists = ExecuteFunctionState::GetFunctionState(state)
                  ->Cast<SchemaLists>()
                  .lists;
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
  struct Schema {
    std::string place;
    std::string name;
  };

  SchemasOnPath(ClientContext& context, const catalog::Lookup& lookup) {
    const auto* current = CurrentPlaceName(context);
    const auto place = current ? *current : std::string{};
    schemas.push_back({std::string{catalog::kTemporarySchema},
                       std::string{catalog::kTemporarySchema}});
    schemas.push_back(
      {place, std::string{irs::StaticStrings::kPgCatalogSchema}});
    const auto& scope = lookup.Scope();
    if (!scope.path) {
      return;
    }
    for (const auto& entry : scope.path->entries) {
      auto& schema = schemas.emplace_back(
        entry.place.empty() ? place : entry.place, entry.schema);
      if (entry.type == catalog::PathEntry::Type::User) {
        const auto& role = lookup.View().Find(scope.user_schema_role);
        schema.name = role ? role->header.name : std::string{};
      }
    }
  }

  bool Contains(std::string_view place, std::string_view name) const {
    return absl::c_any_of(schemas, [&](const Schema& schema) {
      return schema.name == name && schema.place == place;
    });
  }

  std::vector<Schema> schemas;
};

std::unique_ptr<FunctionLocalState> InitSchemasOnPath(
  ExpressionState& state, const BoundFunctionExpression& call, FunctionData*) {
  auto& context = state.GetContext();
  return std::make_unique<SchemasOnPath>(context, LookupOf(context, call));
}

void InSearchPath(DataChunk& input, ExpressionState& state, Vector& result) {
  const auto& path =
    ExecuteFunctionState::GetFunctionState(state)->Cast<SchemasOnPath>();
  BinaryExecutor::Execute<string_t, string_t, bool>(
    input.data[0], input.data[1], result, [&](string_t place, string_t schema) {
      return path.Contains(place.AsView(), schema.AsView());
    });
}

void CurrentTransactionId(DataChunk& input, ExpressionState& state,
                          Vector& result) {
  result.Reference(Value::UBIGINT(state.GetContext().Transaction().Id()),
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
  return WithinQuery({{}, LogicalType::VARCHAR, CurrentSchema});
}

ScalarFunction CurrentDatabaseFun::GetFunction() {
  return WithinQuery({{}, LogicalType::VARCHAR, CurrentDatabase});
}

ScalarFunction CurrentSchemasFun::GetFunction() {
  auto function = WithinQuery({{},
                               LogicalType::LIST(LogicalType::VARCHAR),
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

ScalarFunction CurrentTransactionIdFun::GetFunction() {
  return WithinQuery({{}, LogicalType::UBIGINT, CurrentTransactionId});
}

}  // namespace duckdb
