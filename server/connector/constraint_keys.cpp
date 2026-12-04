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

#include <duckdb/common/allocator.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/unified_vector_format.hpp>
#include <duckdb/common/vector_operations/unary_executor.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/function/create_sort_key.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/tracked.hpp>
#include <tuple>
#include <utility>

#include "connector/index_expression.hpp"
#include "pg/connection_context.h"

namespace sdb::connector {
namespace {

const duckdb::OrderModifiers kKeyOrder{duckdb::OrderType::ASCENDING,
                                       duckdb::OrderByNullType::NULLS_LAST};

duckdb::vector<duckdb::Value> DecodeKey(
  std::string_view key, const duckdb::vector<duckdb::LogicalType>& types,
  irs::MemoryBudget& account) {
  irs::LocalBudget budget{account};
  auto buffers = irs::DuckAllocator(irs::TrackedAllocator<>{budget});
  duckdb::DataChunk chunk;
  chunk.Initialize(buffers, types, 1);
  duckdb::vector<duckdb::OrderModifiers> modifiers(types.size(), kKeyOrder);
  duckdb::CreateSortKeyHelpers::DecodeSortKey(duckdb::string_t::Unsafe(key),
                                              chunk, 0, modifiers);
  duckdb::vector<duckdb::Value> values;
  values.reserve(types.size());
  for (auto& column : chunk.data) {
    values.push_back(column.GetValue(0));
  }
  return values;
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

ConstraintKeyEncoder::ConstraintKeyEncoder(irs::MemoryArena& arena,
                                           duckdb::ClientContext& context,
                                           duckdb::idx_t table_id,
                                           const catalog::ConstraintKey& key)
  : _arena{&arena},
    _context{&context},
    _table_id{table_id},
    _key{key},
    _expressions{arena, key.expressions.size(),
                 [&](duckdb::unique_ptr<duckdb::Expression>& expr, size_t i) {
                   if (!key.expressions[i].empty()) {
                     expr =
                       DeserializeBoundExpression(key.expressions[i], context);
                   }
                 }} {}

ConstraintKeyEncoder::Prepared::Prepared(duckdb::ClientContext& context,
                                         Expressions&& parts)
  : budget{SessionMemory(context)},
    buffers{irs::DuckAllocator(irs::TrackedAllocator<>{budget})},
    parts{std::move(parts)},
    executor{context} {}

irs::containers::Fixed<ConstraintKeyEncoder> MakeConstraintKeyEncoders(
  irs::MemoryArena& arena, const ConstraintKeySource& source) {
  return {arena, source.keys.size(), std::piecewise_construct, [&](size_t k) {
            return std::forward_as_tuple(arena, *source.context,
                                         source.table_id, source.keys[k]);
          }};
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
  duckdb::vector<duckdb::LogicalType> types;
  Expressions parts{
    *_arena, _key.columns.size(),
    [&](duckdb::unique_ptr<duckdb::Expression>& part, size_t i) {
      if (i < _expressions.size() && _expressions[i]) {
        part = ResolveOverChunk(*_expressions[i], chunk, _table_id, column_ids);
      } else {
        const auto slot =
          absl::c_find(column_ids, _key.columns[i]) - column_ids.begin();
        SDB_ASSERT(static_cast<size_t>(slot) < column_ids.size());
        part = duckdb::make_uniq<duckdb::BoundReferenceExpression>(
          chunk.data[slot].GetType(), static_cast<duckdb::idx_t>(slot));
      }
      if (!_key.types.empty() && part->GetReturnType() != _key.types[i]) {
        part = duckdb::BoundCastExpression::AddDefaultCastToType(
          std::move(part), _key.types[i]);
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
    }};
  auto& prepared = _prepared.emplace(*_context, std::move(parts));
  for (const auto& part : prepared.parts) {
    prepared.executor.AddExpression(*part);
  }
  prepared.input.Initialize(prepared.buffers, types);
  prepared.encoder.emplace(prepared.buffers,
                           irs::TrackedAllocator<>{prepared.budget}, types);
  prepared.keys.Initialize(prepared.buffers, {duckdb::LogicalType::BLOB});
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

std::string ConstraintKeyText(
  duckdb::ClientContext& context, std::string_view key,
  std::span<const std::string> names,
  const duckdb::vector<duckdb::LogicalType>& types) {
  const auto values = DecodeKey(key, types, SessionMemory(context));
  std::string out = absl::StrCat("(", absl::StrJoin(names, ", "), ")=(");
  for (size_t i = 0; i != values.size(); ++i) {
    if (i != 0) {
      out += ", ";
    }
    const auto& value = values[i];
    out += value.IsNull() ? "null"
                          : value.CastAs(context, duckdb::LogicalType::VARCHAR)
                              .GetValue<std::string>();
  }
  out += ")";
  return out;
}

KeyEncoder::KeyEncoder(duckdb::Allocator& buffers,
                       irs::TrackedAllocator<> alloc,
                       const duckdb::vector<duckdb::LogicalType>& types)
  : _intervals{alloc}, _modifiers(types.size(), kKeyOrder) {
  duckdb::vector<duckdb::LogicalType> intervals;
  for (size_t i = 0; i != types.size(); ++i) {
    if (types[i].id() == duckdb::LogicalTypeId::INTERVAL) {
      _intervals.push_back(i);
      intervals.push_back(types[i]);
    }
  }
  if (!intervals.empty()) {
    _normalized.Initialize(buffers, intervals);
    _keyed.InitializeEmpty(types);
  }
}

void KeyEncoder::Encode(duckdb::DataChunk& input, duckdb::Vector& keys) {
  const auto count = input.size();
  auto* keyed = &input;
  if (!_intervals.empty()) {
    _normalized.Reset();
    for (duckdb::idx_t c = 0; c != input.ColumnCount(); ++c) {
      _keyed.data[c].Reference(input.data[c]);
    }
    for (size_t i = 0; i != _intervals.size(); ++i) {
      auto& normalized = _normalized.data[i];
      duckdb::UnaryExecutor::Execute<duckdb::interval_t, duckdb::interval_t>(
        input.data[_intervals[i]], normalized, count,
        [](duckdb::interval_t value) { return value.Normalize(); });
      _keyed.data[_intervals[i]].Reference(normalized);
    }
    _keyed.SetCardinalityUnsafe(count);
    keyed = &_keyed;
  }
  duckdb::CreateSortKeyHelpers::CreateSortKey(*keyed, _modifiers, keys);
  for (auto& column : input.data) {
    column.ToUnifiedFormat(count, _format);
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
  return DecodeKey(key, duckdb::vector<duckdb::LogicalType>{type},
                   irs::gRootBudget)
    .front()
    .ToString();
}

}  // namespace sdb::connector
