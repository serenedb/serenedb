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

#include "connector/constraint_keys.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iresearch/common/allocator.hpp>
#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/function/create_sort_key.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_binder.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>

#include "catalog/definition.h"
#include "catalog/lookup.h"
#include "catalog/print.h"
#include "catalog/rights.h"
#include "catalog/view.h"
#include "connector/index_expression.hpp"
#include "connector/table_columns.h"

namespace sdb::connector {
namespace {

const duckdb::OrderModifiers kKeyOrder{duckdb::OrderType::ASCENDING,
                                       duckdb::OrderByNullType::NULLS_LAST};

std::vector<duckdb::Value> DecodeKey(
  std::string_view key, const std::vector<duckdb::LogicalType>& types) {
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types, 1);
  std::vector<duckdb::OrderModifiers> modifiers(types.size(), kKeyOrder);
  duckdb::CreateSortKeyHelpers::DecodeSortKey(duckdb::string_t::Unsafe(key),
                                              chunk, 0, modifiers);
  std::vector<duckdb::Value> values;
  values.reserve(types.size());
  for (auto& column : chunk.data) {
    values.push_back(column.GetValue(0));
  }
  return values;
}

std::vector<std::string> NamesOfUniqueKey(duckdb::ClientContext& context,
                                          const search::KeySpec& spec) {
  std::vector<std::string> names;
  names.reserve(spec.names.size());
  if (const auto& index = context.View().Find(spec.oid)) {
    const auto reader = catalog::SessionLookup(context);
    const catalog::Printer printer{reader};
    for (size_t i = 0; i != spec.names.size(); ++i) {
      names.push_back(printer.IndexAttribute(*index, i));
    }
    return names;
  }
  for (size_t i = 0; i != spec.names.size(); ++i) {
    const bool column =
      spec.key.expressions.empty() || spec.key.expressions[i].empty();
    names.push_back(column ? duckdb::SQLIdentifier::ToString(spec.names[i])
                           : spec.names[i]);
  }
  return names;
}

}  // namespace

void CollectReads(const duckdb::Expression& expr, std::vector<KeyRead>& reads) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    const auto& ref = expr.Cast<duckdb::BoundColumnRefExpression>();
    const auto column =
      static_cast<ColumnId>(ref.Binding().column_index.GetIndex());
    if (absl::c_none_of(
          reads, [&](const KeyRead& read) { return read.column == column; })) {
      reads.push_back({.column = column, .type = ref.GetReturnType()});
    }
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) { CollectReads(child, reads); });
}

ConstraintKeyEncoder::ConstraintKeyEncoder(duckdb::ClientContext& context,
                                           const search::ConstraintKey& key)
  : _context{&context}, _key{key} {
  _expressions.resize(key.expressions.size());
  for (size_t i = 0; i != key.expressions.size(); ++i) {
    if (!key.expressions[i].empty()) {
      _expressions[i] = DeserializeBoundExpression(key.expressions[i], context);
    }
  }
}

std::vector<KeyRead> ConstraintKeyEncoder::ExpressionReads() const {
  std::vector<KeyRead> reads;
  for (const auto& expr : _expressions) {
    if (expr) {
      CollectReads(*expr, reads);
    }
  }
  return reads;
}

void ConstraintKeyEncoder::Prepare(const duckdb::DataChunk& chunk,
                                   std::span<const ColumnId> column_ids) {
  _prepared = std::make_unique<Prepared>(*_context);
  auto& prepared = *_prepared;
  const auto parts = _key.columns.size();
  std::vector<duckdb::LogicalType> types;
  irs::containers::ReserveMore(prepared.parts, parts);
  types.reserve(parts);
  for (size_t i = 0; i != parts; ++i) {
    std::unique_ptr<duckdb::Expression> part;
    if (i < _expressions.size() && _expressions[i]) {
      part = ResolveOverChunk(*_expressions[i], chunk, column_ids);
    } else {
      const auto slot =
        absl::c_find(column_ids, _key.columns[i]) - column_ids.begin();
      SDB_ASSERT(static_cast<size_t>(slot) < column_ids.size());
      part = std::make_unique<duckdb::BoundReferenceExpression>(
        chunk.data[slot].GetType(), static_cast<duckdb::idx_t>(slot));
    }
    if (!_key.types.empty() && part->GetReturnType() != _key.types[i]) {
      part = duckdb::BoundCastExpression::AddDefaultCastToType(std::move(part),
                                                               _key.types[i]);
    }
    const auto type =
      _key.types.empty() ? part->GetReturnType() : _key.types[i];
    if (type.id() == duckdb::LogicalTypeId::VARCHAR &&
        !duckdb::StringType::GetCollation(type).empty()) {
      duckdb::ExpressionBinder::PushCollation(
        *_context, part, type, duckdb::CollationType::EQUALITY_COLLATIONS);
      SDB_ASSERT(part->GetReturnType().InternalType() == type.InternalType());
    }
    types.push_back(part->GetReturnType());
    prepared.executor.AddExpression(*part);
    prepared.parts.push_back(std::move(part));
  }
  auto& allocator = duckdb::Allocator::Get(*_context);
  prepared.input.Initialize(allocator, types);
  prepared.encoder.emplace(allocator, types);
  prepared.keys.Initialize(allocator, {duckdb::LogicalType::BLOB});
}

const duckdb::Vector& ConstraintKeyEncoder::Encode(
  duckdb::DataChunk& chunk, std::span<const ColumnId> column_ids) {
  if (!_prepared) {
    Prepare(chunk, column_ids);
  }
  auto& prepared = *_prepared;
  auto& input = prepared.input;
  input.Reset();
  prepared.keys.Reset();
  auto& keys = prepared.keys.data[0];
  prepared.executor.Execute(&chunk, input);
  prepared.encoder->Encode(input, keys);
  return keys;
}

std::optional<std::string> ConstraintKeyText(
  duckdb::ClientContext& context, const catalog::RoleAccess& role,
  const catalog::Object& table, const search::KeySpec& spec,
  std::string_view key, std::span<const catalog::Oid> order) {
  const auto& view = context.View();
  if (!catalog::Check(view, role, table, catalog::AclMode::Select)) {
    if (!spec.key.expressions.empty()) {
      return std::nullopt;
    }
    std::vector<catalog::Oid> columns;
    columns.reserve(spec.key.columns.size());
    for (const auto id : spec.key.columns) {
      if (const auto* column =
            FindColumn(table.As<catalog::TableDefinition>(), id)) {
        columns.push_back(column->oid);
      }
    }
    if (columns.empty() ||
        !catalog::Check(view, role, table, columns, catalog::AclMode::Select)) {
      return std::nullopt;
    }
  }
  const bool foreign =
    !order.empty() || spec.kind == search::KeyKind::Reference;
  const auto names = foreign ? spec.names : NamesOfUniqueKey(context, spec);
  const auto values = DecodeKey(key, spec.types);
  std::vector<size_t> shown(values.size());
  absl::c_iota(shown, size_t{0});
  if (!order.empty()) {
    absl::c_transform(order, shown.begin(), [&](catalog::Oid oid) {
      const auto& column =
        *catalog::ColumnOf(table.As<catalog::TableDefinition>(), oid);
      return absl::c_find(spec.key.columns, column.storage) -
             spec.key.columns.begin();
    });
  }
  const auto name = [&](std::string* out, size_t i) { *out += names[i]; };
  const auto text = [&](std::string* out, size_t i) {
    const auto& value = values[i];
    *out += value.IsNull() ? "null"
                           : value.CastAs(context, duckdb::LogicalType::VARCHAR)
                               .GetValue<std::string>();
  };
  return absl::StrCat("(", absl::StrJoin(shown, ", ", name), ")=(",
                      absl::StrJoin(shown, ", ", text), ")");
}

KeyEncoder::KeyEncoder(duckdb::Allocator& allocator,
                       const std::vector<duckdb::LogicalType>& types)
  : _modifiers(types.size(), kKeyOrder) {
  std::vector<duckdb::LogicalType> intervals;
  for (size_t i = 0; i != types.size(); ++i) {
    if (types[i].id() == duckdb::LogicalTypeId::INTERVAL) {
      _intervals.push_back(i);
      intervals.push_back(types[i]);
    }
  }
  if (!intervals.empty()) {
    _normalized.Initialize(allocator, intervals);
  }
}

void KeyEncoder::Encode(duckdb::DataChunk& input, duckdb::Vector& keys) {
  const auto count = input.size();
  if (!_intervals.empty()) {
    _normalized.Reset();
    for (size_t i = 0; i != _intervals.size(); ++i) {
      auto& column = input.data[_intervals[i]];
      auto& normalized = _normalized.data[i];
      duckdb::UnaryExecutor::Execute<duckdb::interval_t, duckdb::interval_t>(
        column, normalized, count,
        [](duckdb::interval_t value) { return value.Normalize(); });
      column.Reference(normalized);
    }
  }
  duckdb::CreateSortKeyHelpers::CreateSortKey(input, _modifiers, keys);
  for (auto& column : input.data) {
    column.ToUnifiedFormat(_format);
    if (_format.validity.CheckAllValid(count)) {
      continue;
    }
    auto& validity = duckdb::FlatVector::ValidityMutable(keys);
    for (duckdb::idx_t row = 0; row != count; ++row) {
      if (!_format.validity.RowIsValid(_format.sel->get_index(row))) {
        validity.SetInvalid(row);
      }
    }
  }
}

std::string EncodeKeyValue(const duckdb::Value& value) {
  const duckdb::Vector input{value, duckdb::count_t{1}};
  duckdb::Vector keys{duckdb::LogicalType::BLOB, 1};
  duckdb::CreateSortKeyHelpers::CreateSortKey(input, 1, kKeyOrder, keys);
  const auto key = keys.Values<duckdb::string_t>()[0].GetValue();
  return std::string{key.GetData(), key.GetSize()};
}

std::string KeyValueText(std::string_view key,
                         const duckdb::LogicalType& type) {
  return DecodeKey(key, std::vector<duckdb::LogicalType>{type})
    .front()
    .ToString();
}

}  // namespace sdb::connector
