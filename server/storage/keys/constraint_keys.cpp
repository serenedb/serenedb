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

#include "server/storage/keys/constraint_keys.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/index/expression.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

const duckdb::OrderModifiers kKeyOrder{duckdb::OrderType::ASCENDING,
                                       duckdb::OrderByNullType::NULLS_LAST};

std::vector<std::string> NamesOfUniqueKey(duckdb::ClientContext& context,
                                          const search::KeySpec& spec) {
  std::vector<std::string> names;
  names.reserve(spec.names.size());
  if (const auto& index =
        ConnectionContext::Get(context).View().Find(spec.oid)) {
    const auto reader = catalog::SessionLookup(context);
    const catalog::Printer printer{reader, /*pretty=*/true};
    for (size_t i = 0; i != spec.names.size(); ++i) {
      names.push_back(printer.IndexAttribute(*index, i));
    }
    return names;
  }
  for (size_t i = 0; i != spec.names.size(); ++i) {
    names.push_back(spec.key.IsComputed(i)
                      ? spec.names[i]
                      : duckdb::SQLIdentifier::ToString(spec.names[i]));
  }
  return names;
}

bool AllHaveEqual(const duckdb::LogicalType& own,
                  const duckdb::LogicalType& type) {
  const bool names_label = own.id() == duckdb::LogicalTypeId::ENUM &&
                           type.id() == duckdb::LogicalTypeId::VARCHAR;
  return names_label ||
         (duckdb::BoundCastExpression::CastIsInvertible(own, type) &&
          !duckdb::BoundCastExpression::CastCanThrow(own, type, false));
}

std::unique_ptr<duckdb::Expression> EqualOf(
  duckdb::ClientContext& context, std::unique_ptr<duckdb::Expression> value,
  const duckdb::LogicalType& type) {
  const auto cast = [&](const duckdb::Expression& from,
                        const duckdb::LogicalType& to) {
    return duckdb::BoundCastExpression::AddCastToType(context, from.Copy(), to,
                                                      /*try_cast=*/true);
  };
  const auto own = value->GetReturnType().Base();
  if (AllHaveEqual(own, type)) {
    return duckdb::BoundCastExpression::AddCastToType(context, std::move(value),
                                                      type);
  }
  auto equal = cast(*value, type);
  const auto compared = duckdb::BoundComparisonExpression::BindComparison(
    context, own, type, duckdb::ExpressionType::COMPARE_EQUAL);
  if (compared == type) {
    return equal;
  }
  auto is_equal = duckdb::BoundComparisonExpression::Create(
    duckdb::ExpressionType::COMPARE_EQUAL, cast(*equal, compared),
    cast(*value, compared));
  return std::make_unique<duckdb::BoundCaseExpression>(
    std::move(is_equal), std::move(equal),
    std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value{type}));
}

}  // namespace

void CollectReads(const duckdb::Expression& expr, std::vector<KeyRead>& reads) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    const auto& ref =
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(expr);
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
  if (!key.expressions) {
    return;
  }
  const auto& bound = key.expressions->Bound(context);
  _expressions.resize(key.columns.size());
  for (size_t i = 0; i != key.columns.size(); ++i) {
    if (key.IsComputed(i)) {
      _expressions[i] =
        DeserializeBoundExpression(bound.expressions[i].expression, context);
    }
  }
  _predicate.reserve(bound.predicate.size());
  for (const auto& conjunct : bound.predicate) {
    _predicate.push_back(
      DeserializeBoundExpression(conjunct.expression, context));
  }
}

ConstraintKeyEncoder::KeptRows::KeptRows(
  duckdb::ClientContext& context,
  std::unique_ptr<duckdb::Expression> over_chunk,
  const std::vector<duckdb::LogicalType>& types)
  : predicate{std::move(over_chunk)}, executor{context, *predicate} {
  chunk.InitializeEmpty(types);
  keys.Initialize(duckdb::Allocator::Get(context), {duckdb::LogicalType::BLOB});
}

std::vector<KeyRead> ConstraintKeyEncoder::ExpressionReads() const {
  std::vector<KeyRead> reads;
  for (const auto& expr : _expressions) {
    if (expr) {
      CollectReads(*expr, reads);
    }
  }
  for (const auto& conjunct : _predicate) {
    CollectReads(*conjunct, reads);
  }
  return reads;
}

std::unique_ptr<duckdb::Expression> ConstraintKeyEncoder::PartOf(
  size_t part, const duckdb::DataChunk& chunk,
  std::span<const ColumnId> column_ids) const {
  if (part < _expressions.size() && _expressions[part]) {
    return ResolveOverChunk(*_expressions[part], chunk, column_ids);
  }
  const auto slot =
    absl::c_find(column_ids, _key.columns[part]) - column_ids.begin();
  SDB_ASSERT(static_cast<size_t>(slot) < column_ids.size());
  return std::make_unique<duckdb::BoundReferenceExpression>(
    chunk.data[slot].GetType(), static_cast<duckdb::idx_t>(slot));
}

void ConstraintKeyEncoder::Prepare(const duckdb::DataChunk& chunk,
                                   std::span<const ColumnId> column_ids) {
  _prepared = std::make_unique<Prepared>(*_context);
  auto& prepared = *_prepared;
  const auto parts = _key.columns.size();
  std::vector<duckdb::LogicalType> types;
  bool all_have_equal = true;
  irs::containers::ReserveMore(prepared.parts, parts);
  types.reserve(parts);
  for (size_t i = 0; i != parts; ++i) {
    auto part = PartOf(i, chunk, column_ids);
    auto type = part->GetReturnType();
    if (!_key.types.empty()) {
      const auto own = type.Base();
      type = _key.types[i].Base();
      all_have_equal = all_have_equal && AllHaveEqual(own, type);
      part = EqualOf(*_context, std::move(part), type);
    }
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
  if (!all_have_equal) {
    irs::containers::ReserveMore(prepared.values, parts);
    for (size_t i = 0; i != parts; ++i) {
      prepared.values.push_back(PartOf(i, chunk, column_ids));
    }
  }
  auto& allocator = duckdb::Allocator::Get(*_context);
  prepared.input.Initialize(allocator, types);
  prepared.encoder.emplace(parts);
  prepared.keys.Initialize(allocator, {duckdb::LogicalType::BLOB});
  if (_predicate.empty()) {
    return;
  }
  std::vector<std::unique_ptr<duckdb::Expression>> conjuncts;
  conjuncts.reserve(_predicate.size());
  for (const auto& conjunct : _predicate) {
    conjuncts.push_back(ResolveOverChunk(*conjunct, chunk, column_ids));
  }
  prepared.kept.emplace(
    *_context,
    duckdb::BoundConjunctionExpression::Create(
      duckdb::ExpressionType::CONJUNCTION_AND, std::move(conjuncts)),
    chunk.GetTypes());
}

void ConstraintKeyEncoder::EncodeAll(duckdb::DataChunk& chunk,
                                     duckdb::Vector& keys) {
  auto& input = _prepared->input;
  input.Reset();
  _prepared->executor.Execute(&chunk, input);
  _prepared->encoder->Encode(input, keys);
  if (!_prepared->values.empty()) {
    EncodeWithoutEqual(chunk, keys);
  }
}

void ConstraintKeyEncoder::EncodeWithoutEqual(duckdb::DataChunk& chunk,
                                              duckdb::Vector& keys) const {
  auto& validity = duckdb::FlatVector::ValidityMutable(keys);
  if (validity.CannotHaveNull()) {
    return;
  }
  const auto types =
    _prepared->values |
    std::views::transform([](const auto& e) { return e->GetReturnType(); }) |
    std::ranges::to<std::vector>();
  duckdb::DataChunk own;
  own.Initialize(duckdb::Allocator::Get(*_context), types);
  duckdb::ExpressionExecutor{*_context, _prepared->values}.Execute(&chunk, own);
  duckdb::Vector encoded{duckdb::LogicalType::BLOB};
  _prepared->encoder->Encode(own, encoded);
  const auto values = encoded.Values<duckdb::string_t>();
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(keys);
  for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
    if (values[row].IsValid() && !validity.RowIsValid(row)) {
      data[row] = duckdb::StringVector::AddStringOrBlob(
        keys,
        absl::StrCat(data[row].AsView(), values[row].GetValue().AsView()));
      validity.SetValid(row);
    }
  }
}

void ConstraintKeyEncoder::EncodeKept(duckdb::DataChunk& chunk,
                                      duckdb::Vector& keys) {
  auto& kept = *_prepared->kept;
  const auto count = chunk.size();
  const auto rows = kept.executor.SelectExpression(chunk, kept.rows);
  if (rows == count) {
    EncodeAll(chunk, keys);
    return;
  }
  duckdb::FlatVector::SetSize(keys, count);
  auto& validity = duckdb::FlatVector::ValidityMutable(keys);
  validity.SetAllInvalid(count);
  if (rows == 0) {
    return;
  }
  kept.chunk.Slice(chunk, kept.rows, rows);
  kept.keys.Reset();
  auto& encoded = kept.keys.data[0];
  EncodeAll(kept.chunk, encoded);
  const auto values = encoded.Values<duckdb::string_t>();
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(keys);
  for (duckdb::idx_t i = 0; i != rows; ++i) {
    if (const auto key = values[i]; key.IsValid()) {
      const auto row = kept.rows.get_index(i);
      data[row] = key.GetValue();
      validity.SetValid(row);
    }
  }
  duckdb::StringVector::AddHeapReference(keys, encoded);
}

const duckdb::Vector& ConstraintKeyEncoder::Encode(
  duckdb::DataChunk& chunk, std::span<const ColumnId> column_ids) {
  if (!_prepared) {
    Prepare(chunk, column_ids);
  }
  _prepared->keys.Reset();
  auto& keys = _prepared->keys.data[0];
  if (_prepared->kept) {
    EncodeKept(chunk, keys);
  } else {
    EncodeAll(chunk, keys);
  }
  return keys;
}

std::vector<duckdb::Value> ConstraintKeyEncoder::ValuesOf(
  duckdb::DataChunk& chunk, std::span<const ColumnId> column_ids,
  duckdb::idx_t row) const {
  duckdb::DataChunk one;
  one.InitializeEmpty(chunk);
  one.Slice(chunk, row, row + 1);
  std::vector<duckdb::Value> values;
  values.reserve(_key.columns.size());
  for (size_t i = 0; i != _key.columns.size(); ++i) {
    const auto part = PartOf(i, one, column_ids);
    duckdb::Vector computed{part->GetReturnType()};
    duckdb::ExpressionExecutor{*_context, *part}.ExecuteExpression(one,
                                                                   computed);
    values.push_back(computed.GetValue(0));
  }
  return values;
}

std::optional<std::string> ConstraintKeyText(
  duckdb::ClientContext& context, const catalog::RoleAccess& role,
  const catalog::Object& table, const search::KeySpec& spec,
  std::span<const duckdb::Value> values, std::span<const catalog::Oid> order) {
  if (values.empty()) {
    return std::nullopt;
  }
  const auto& view = ConnectionContext::Get(context).View();
  if (!catalog::Check(view, role, table, catalog::AclMode::Select)) {
    if (absl::c_any_of(spec.key.columns, [](const irs::field_id column) {
          return !irs::field_limits::valid(column);
        })) {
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

KeyEncoder::KeyEncoder(size_t parts) : _modifiers(parts, kKeyOrder) {}

void KeyEncoder::Encode(duckdb::DataChunk& input, duckdb::Vector& keys) {
  const auto count = input.size();
  duckdb::CreateSortKeyHelpers::CreateSortKey(input, _modifiers, keys);
  for (auto& column : input.data) {
    column.ToUnifiedFormat(_format);
    if (_format.validity.CannotHaveNull()) {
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

bool HasKeyOfItsOwn(const duckdb::LogicalType& own,
                    const duckdb::LogicalType& type) {
  using duckdb::BoundCastExpression;
  return duckdb::StringType::GetCollation(own).empty() &&
         duckdb::StringType::GetCollation(type).empty() &&
         (BoundCastExpression::CastIsInvertible(own.Base(), type.Base()) ||
          BoundCastExpression::CastIsInvertible(type.Base(), own.Base()));
}

std::optional<std::string> EncodeKeyValue(duckdb::ClientContext& context,
                                          const duckdb::Value& value,
                                          const duckdb::LogicalType& type) {
  duckdb::Value equal;
  const bool converts = value.type().Base() != type.Base();
  if (converts) {
    equal = duckdb::ExpressionExecutor::EvaluateScalar(
      context,
      *EqualOf(context,
               std::make_unique<duckdb::BoundConstantExpression>(value),
               type.Base()));
    if (equal.IsNull()) {
      return std::nullopt;
    }
  }
  const duckdb::Vector input{converts ? equal : value, duckdb::count_t{1}};
  duckdb::Vector keys{duckdb::LogicalType::BLOB, 1};
  duckdb::CreateSortKeyHelpers::CreateSortKey(input, 1, kKeyOrder, keys);
  const auto key = keys.Values<duckdb::string_t>()[0].GetValue();
  return std::string{key.GetData(), key.GetSize()};
}

std::string KeyValueText(std::string_view key,
                         const duckdb::LogicalType& type) {
  duckdb::Vector value{type, 1};
  duckdb::CreateSortKeyHelpers::DecodeSortKey(duckdb::string_t::Unsafe(key),
                                              value, 0, kKeyOrder);
  return value.GetValue(0).ToString();
}

}  // namespace sdb::connector
