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

#include "connector/row_checks.h"

#include <absl/algorithm/container.h>

#include <iresearch/common/allocator.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "catalog/definition.h"
#include "connector/table_columns.h"

namespace sdb::connector {
namespace {

[[noreturn]] void ThrowCheckFailed(const RowRules& rules,
                                   std::string_view check) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHECK_VIOLATION),
                  ERR_MSG("new row for relation \"", rules.table,
                          "\" violates check constraint \"", check, "\""));
}

[[noreturn]] void ThrowNotComputed(std::string_view column,
                                   const std::exception& reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHECK_VIOLATION),
                  ERR_MSG("Incorrect value for generated column \"", column,
                          "\": ", duckdb::ErrorData{reason}.RawMessage()));
}

}  // namespace

RowRules::RowRules(duckdb::ClientContext& context, const catalog::Object& object,
                   std::span<const duckdb::PhysicalIndex> assigned)
  : table{object.header.name} {
  const auto& definition = object.As<catalog::TableDefinition>();
  const NotNullColumns required{definition.constraints};
  uint32_t in_row = 0;
  for (const auto& column : definition.columns) {
    if (column.content == catalog::Column::Content::Virtual) {
      generated.emplace_back(
        duckdb::Binder::BindOfRow(context, object, *column.value, column.type),
        column.name);
      continue;
    }
    const auto position = in_row++;
    if (required.Has(column.oid)) {
      not_null.emplace_back(position, column.name);
    }
    if (column.type.ContainsDomain() &&
        (assigned.empty() ||
         absl::c_linear_search(assigned, duckdb::PhysicalIndex{position}))) {
      domains.push_back(duckdb::BoundCastExpression::AddCastToType(
        context,
        duckdb::BoundCastExpression::AddCastToType(
          context,
          std::make_unique<duckdb::BoundReferenceExpression>(column.type,
                                                             position),
          column.type.WithoutDomains()),
        column.type));
    }
  }
  for (const auto& constraint : definition.constraints) {
    if (constraint.type == catalog::Constraint::Type::Check) {
      checks.emplace_back(
        duckdb::Binder::BindOfRow(context, object, *constraint.check,
                                  duckdb::LogicalType::BOOLEAN),
        constraint.name);
    }
  }
  absl::c_sort(checks, [](const Computed& left, const Computed& right) {
    return left.name < right.name;
  });
}

void CheckNotNull(const RowRules& rules, const RowRules::NotNull& rule,
                  const duckdb::Vector& values) {
  if (!duckdb::VectorOperations::HasNull(values)) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
    ERR_MSG("null value in column \"", rule.name, "\" of relation \"",
            rules.table, "\" violates not-null constraint"));
}

RowChecker::RowChecker(duckdb::ClientContext& context, const RowRules& rules)
  : _rules{rules}, _executor{context} {
  std::vector<duckdb::LogicalType> types;
  types.reserve(rules.domains.size() + rules.generated.size() +
                rules.checks.size());
  const auto add = [&](const duckdb::Expression& expression) {
    _executor.AddExpression(expression);
    types.push_back(expression.GetReturnType());
  };
  for (const auto& domain : rules.domains) {
    add(*domain);
  }
  for (const auto* computed : {&rules.generated, &rules.checks}) {
    for (const auto& rule : *computed) {
      add(*rule.value);
    }
  }
  if (!types.empty()) {
    _results.Initialize(duckdb::Allocator::Get(context), types);
  }
}

void RowChecker::Check(duckdb::DataChunk& rows) {
  _results.Reset();
  _executor.SetChunk(rows);
  duckdb::idx_t next = 0;
  const auto evaluate = [&] -> duckdb::Vector& {
    auto& result = _results.data[next];
    _executor.ExecuteExpression(next++, result);
    return result;
  };
  for (size_t i = 0; i != _rules.domains.size(); ++i) {
    evaluate();
  }
  for (const auto& rule : _rules.not_null) {
    CheckNotNull(_rules, rule, rows.data[rule.column]);
  }
  for (const auto& column : _rules.generated) {
    try {
      evaluate();
    } catch (const std::exception& reason) {
      ThrowNotComputed(column.name, reason);
    }
  }
  for (const auto& check : _rules.checks) {
    for (const auto passed : evaluate().Values<bool>()) {
      if (passed.IsValid() && !passed.GetValue()) {
        ThrowCheckFailed(_rules, check.name);
      }
    }
  }
}

}  // namespace sdb::connector
