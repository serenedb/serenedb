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

#include "server/execution/dml/row_checks.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>
#include <utility>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/view.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/planner/index/expression.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/store.hpp"

namespace sdb::connector {
namespace {

[[noreturn]] void ThrowNotComputed(std::string_view column,
                                   const std::exception& reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHECK_VIOLATION),
                  ERR_MSG("Incorrect value for generated column \"", column,
                          "\": ", duckdb::ErrorData{reason}.RawMessage()));
}

bool MaySeeRows(duckdb::ClientContext& context, const catalog::RunScope* scope,
                const catalog::Object& table) {
  constexpr auto kUse = catalog::AclMode::Select;
  const auto& role = catalog::RunRole(context, scope);
  const bool allowed{
    catalog::Check(ConnectionContext::Get(context).View(), role, table, kUse)};
  if (auto* uses = allowed ? ConnectionContext::Get(context).Uses() : nullptr) {
    uses->NoteRight(role, table, kUse);
  }
  return allowed;
}

bool IndexesUseTypesOrFunctions(const catalog::CatalogView& view,
                                const catalog::Object& table) {
  bool found = false;
  const auto oid = table.header.oid;
  view.VersionOf(oid).ForEachIndex(oid, [&](const catalog::Object& index) {
    found |= absl::c_any_of(
      index.As<catalog::IndexDefinition>().used, [&](catalog::Oid used) {
        const auto& object = view.Find(used);
        return object && (object->header.kind == catalog::Kind::Type ||
                          object->header.kind == catalog::Kind::Function);
      });
  });
  return found;
}

std::string Shown(duckdb::ClientContext& context, const duckdb::Value& value) {
  if (value.IsNull()) {
    return "null";
  }
  if (value.type().id() == duckdb::LogicalTypeId::BOOLEAN) {
    return duckdb::BooleanValue::Get(value) ? "t" : "f";
  }
  auto text = value.CastAs(context, duckdb::LogicalType::VARCHAR).ToString();
  if (size_t size = 64; text.size() > size) {
    while (irs::utf8_utils::IsContinuation(static_cast<uint8_t>(text[size]))) {
      --size;
    }
    text.replace(size, std::string::npos, "...");
  }
  return text;
}

std::string FailingRow(duckdb::ClientContext& context, const RowRules& rules,
                       const duckdb::DataChunk& rows, duckdb::idx_t row) {
  std::vector<std::string> values;
  values.reserve(rows.ColumnCount() + rules.generated.size());
  for (const auto& column : rows.data) {
    values.push_back(Shown(context, column.GetValue(row)));
  }
  for (const auto& column : rules.generated | std::views::reverse) {
    values.emplace(values.begin() + column.next_stored, "virtual");
  }
  return absl::StrCat("Failing row contains (", absl::StrJoin(values, ", "),
                      ").");
}

}  // namespace

void ThrowNullValue(std::string_view table, std::string_view column,
                    std::string_view detail, std::string_view schema) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
    ERR_MSG("null value in column \"", column, "\" of relation \"", table,
            "\" violates not-null constraint"),
    ERR_DETAIL(detail), ERR_SCHEMA(schema), ERR_TABLE(table),
    ERR_COLUMN(column));
}

void ThrowCheckFailed(std::string_view table, std::string_view check,
                      std::string_view detail, std::string_view schema) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHECK_VIOLATION),
                  ERR_MSG("new row for relation \"", table,
                          "\" violates check constraint \"", check, "\""),
                  ERR_DETAIL(detail), ERR_SCHEMA(schema), ERR_TABLE(table),
                  ERR_CONSTRAINT(check));
}

RowRules::RowRules(duckdb::ClientContext& context,
                   const catalog::RunScope* scope,
                   const catalog::Object& object,
                   std::span<const duckdb::PhysicalIndex> assigned)
  : schema{ConnectionContext::Get(context)
             .View()
             .Get(ConnectionContext::Get(context).View().SchemaOf(object))
             .header.name},
    table{object.header.name},
    shows_rows{MaySeeRows(context, scope, object)} {
  const auto& definition = object.As<catalog::TableDefinition>();
  const NotNullColumns required{definition.constraints};
  uint32_t in_row = 0;
  for (const auto& column : definition.columns) {
    if (column.content == catalog::Column::Content::Virtual) {
      generated.emplace_back(duckdb::RowBinder::BindOfRow(
                               context, scope, object, *column.value,
                               column.type, duckdb::RowBinder::kGenerated),
                             column.name, in_row);
      continue;
    }
    const auto position = in_row++;
    if (required.Has(column.oid)) {
      not_null.emplace_back(position, column.name);
    }
    if (column.type.ContainsDomain() &&
        (assigned.empty() ||
         absl::c_linear_search(assigned, duckdb::PhysicalIndex{position}))) {
      const auto binder = duckdb::BinderToRun(context, scope);
      domains.push_back(duckdb::BoundCastExpression::AddCastToType(
        *binder,
        duckdb::BoundCastExpression::AddCastToType(
          *binder,
          std::make_unique<duckdb::BoundReferenceExpression>(column.type,
                                                             position),
          column.type.WithBases()),
        column.type));
    }
  }
  for (const auto& constraint : definition.constraints) {
    if (constraint.type == catalog::Constraint::Type::Check) {
      checks.emplace_back(
        duckdb::RowBinder::BindOfRow(context, scope, object, *constraint.check,
                                     duckdb::LogicalType::BOOLEAN,
                                     duckdb::RowBinder::kCheck),
        constraint.name);
    }
  }
  absl::c_sort(checks, [](const Computed& left, const Computed& right) {
    return left.name < right.name;
  });
  const auto unsafe = [](const Computed& rule) {
    return rule.value->IsParallelUnsafe();
  };
  parallel_unsafe =
    absl::c_any_of(domains,
                   [](const auto& cast) { return cast->IsParallelUnsafe(); }) ||
    absl::c_any_of(generated, unsafe) || absl::c_any_of(checks, unsafe) ||
    (IndexesUseTypesOrFunctions(ConnectionContext::Get(context).View(),
                                object) &&
     IsParallelUnsafe(
       context, *object.RunningAs<search::Store>().CurrentLayout()->Config()));
}

RowChecker::RowChecker(duckdb::ClientContext& context, const RowRules& rules)
  : _context{context}, _rules{rules}, _executor{context} {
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
  const auto detail = [&](duckdb::idx_t row) {
    return _rules.shows_rows ? FailingRow(_context, _rules, rows, row)
                             : std::string{};
  };
  for (const auto& rule : _rules.not_null) {
    const auto& values = rows.data[rule.column];
    if (!duckdb::VectorOperations::HasNull(values)) {
      continue;
    }
    const duckdb::VectorValidityIterator validity{values};
    duckdb::idx_t row = 0;
    while (validity.IsValid(row)) {
      ++row;
    }
    ThrowNullValue(_rules.table, rule.name, detail(row), _rules.schema);
  }
  for (const auto& column : _rules.generated) {
    try {
      evaluate();
    } catch (const std::exception& reason) {
      ThrowNotComputed(column.name, reason);
    }
  }
  for (const auto& check : _rules.checks) {
    duckdb::idx_t row = 0;
    for (const auto passed : evaluate().Values<bool>()) {
      if (passed.IsValid() && !passed.GetValue()) {
        ThrowCheckFailed(_rules.table, check.name, detail(row), _rules.schema);
      }
      ++row;
    }
  }
}

}  // namespace sdb::connector
