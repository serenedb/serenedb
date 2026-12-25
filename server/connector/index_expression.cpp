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

#include "connector/index_expression.hpp"

#include <absl/algorithm/container.h>

#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/type_visitor.hpp>
#include <iresearch/execution/column_binding_resolver.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/optimizer/optimizer.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_lambda_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/utils/assert.hpp>
#include <utility>

#include "connector/column_id.h"

namespace sdb::connector {
namespace {

std::string SerializeBoundExpression(const duckdb::Expression& expr) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer::Serialize(expr, stream);
  return std::string{reinterpret_cast<const char*>(stream.GetData()),
                     stream.GetPosition()};
}

void ClearSource(duckdb::Expression& expr);

std::shared_ptr<duckdb::Expression> WithoutSource(
  const duckdb::Expression& body) {
  auto copy = body.Copy();
  duckdb::ExpressionIterator::EnumerateExpression(copy, ClearSource);
  return std::shared_ptr<duckdb::Expression>{std::move(copy)};
}

void ClearSource(duckdb::Expression& expr) {
  expr.SetAlias("");
  expr.SetQueryLocation(duckdb::optional_idx{});
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_LAMBDA) {
    auto& lambda = expr.Cast<duckdb::BoundLambdaExpression>();
    lambda.SetLambdaExpr(WithoutSource(*lambda.LambdaExpr()));
  } else if (expr.GetExpressionClass() ==
             duckdb::ExpressionClass::BOUND_FUNCTION) {
    expr.Cast<duckdb::BoundFunctionExpression>().IsOperatorMutable() = false;
  }
}

std::unique_ptr<duckdb::Expression> NormalizeBoundExpression(
  const duckdb::Expression& expr, duckdb::idx_t table_id,
  std::span<const ColumnId> col_index_to_id, duckdb::ClientContext& context) {
  auto copy = duckdb::Optimizer::OptimizeExpression(context, expr.Copy());
  duckdb::ExpressionIterator::EnumerateExpression(
    copy, [&](duckdb::Expression& e) {
      ClearSource(e);
      if (e.GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
        auto& cref = e.Cast<duckdb::BoundColumnRefExpression>();
        const auto idx = cref.Binding().column_index.GetIndex();
        SDB_ASSERT(idx < col_index_to_id.size());
        const auto col_id = col_index_to_id[idx];
        cref.BindingMutable() = duckdb::ColumnBinding(
          duckdb::TableIndex(table_id),
          duckdb::ProjectionIndex(static_cast<duckdb::idx_t>(col_id)));
      }
    });
  return copy;
}

}  // namespace

std::unique_ptr<duckdb::Expression> ResolveOverChunk(
  const duckdb::Expression& bound_expr, const duckdb::DataChunk& chunk,
  duckdb::idx_t table_id, std::span<const ColumnId> slot_to_col_id) {
  SDB_ASSERT(chunk.ColumnCount() >= slot_to_col_id.size());
  std::vector<duckdb::ColumnBinding> bindings;
  std::vector<duckdb::LogicalType> types;
  bindings.reserve(slot_to_col_id.size());
  types.reserve(slot_to_col_id.size());
  for (duckdb::idx_t slot = 0; slot < slot_to_col_id.size(); ++slot) {
    bindings.emplace_back(duckdb::TableIndex(table_id),
                          duckdb::ProjectionIndex(slot_to_col_id[slot]));
    types.emplace_back(chunk.data[slot].GetType());
  }
  duckdb::ColumnBindingResolver resolver{std::move(bindings), std::move(types)};
  auto resolved = bound_expr.Copy();
  resolver.VisitExpression(&resolved);
  return resolved;
}

std::unique_ptr<duckdb::Expression> DeserializeBoundExpression(
  std::string_view bytes, duckdb::ClientContext& context) {
  duckdb::MemoryStream stream(
    reinterpret_cast<duckdb::data_ptr_t>(const_cast<char*>(bytes.data())),
    bytes.size());
  duckdb::bound_parameter_map_t params;
  return duckdb::BinaryDeserializer::Deserialize<duckdb::Expression>(
    stream, context, params);
}

namespace {

// Bind data can refer to its session.
bool OutlivesSession(const duckdb::Expression& expr) {
  bool outlives = true;
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      outlives = outlives && OutlivesSession(child);
    });
  switch (expr.GetExpressionClass()) {
    case duckdb::ExpressionClass::BOUND_COLUMN_REF:
    case duckdb::ExpressionClass::BOUND_CONSTANT:
      return true;
    case duckdb::ExpressionClass::BOUND_FUNCTION: {
      const auto& function = expr.Cast<duckdb::BoundFunctionExpression>();
      using Cast = duckdb::BoundCastExpression;
      return outlives &&
             (!function.BindInfo() ||
              (Cast::IsCast(function) && Cast::HasValidBindData(function) &&
               !Cast::GetBoundCast(function).GetCastData()));
    }
    default:
      return false;
  }
}

}  // namespace

std::shared_ptr<const duckdb::Expression> KeyExpression(
  const catalog::InvertedIndexConfig& config, size_t key,
  duckdb::ClientContext& context) {
  auto& bound = config.BoundKeyOf(key);
  {
    absl::ReaderMutexLock lock{&bound.mutex};
    if (bound.expression) {
      return bound.expression;
    }
  }
  std::shared_ptr<const duckdb::Expression> expression =
    DeserializeBoundExpression(config.keys[key].normalized_expression, context);
  if (OutlivesSession(*expression)) {
    absl::MutexLock lock{&bound.mutex};
    bound.expression = expression;
  }
  return expression;
}

namespace {

bool HasColumnsOf(const duckdb::Expression& bound_expr,
                  std::span<const ColumnId> column_ids) {
  bool found = true;
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    bound_expr, [&](const duckdb::BoundColumnRefExpression& column) {
      found =
        found && absl::c_linear_search(
                   column_ids, static_cast<ColumnId>(
                                 column.Binding().column_index.GetIndex()));
    });
  return found;
}

}  // namespace

std::shared_ptr<const duckdb::Expression> ResolveKey(
  const IndexedExpression& key, const duckdb::DataChunk& chunk,
  duckdb::idx_t table_id, std::span<const ColumnId> column_ids) {
  auto* bound = key.bound;
  if (bound) {
    absl::ReaderMutexLock lock{&bound->mutex};
    if (bound->expression != key.normalized_expr) {
      bound = nullptr;
    } else if (bound->resolved &&
               absl::c_equal(bound->resolved_for, column_ids)) {
      return bound->resolved;
    }
  }
  if (!HasColumnsOf(*key.normalized_expr, column_ids)) {
    return nullptr;
  }
  std::shared_ptr<const duckdb::Expression> resolved =
    ResolveOverChunk(*key.normalized_expr, chunk, table_id, column_ids);
  if (bound) {
    absl::MutexLock lock{&bound->mutex};
    bound->resolved = resolved;
    bound->resolved_for.assign(column_ids.begin(), column_ids.end());
  }
  return resolved;
}

EvaluatedExpression::EvaluatedExpression(
  std::shared_ptr<const duckdb::Expression> resolved, duckdb::DataChunk& chunk,
  duckdb::ClientContext& context)
  : _expression{std::move(resolved)},
    _executor{context, *_expression},
    _result{_expression->GetReturnType(), chunk.size()} {
  _executor.ExecuteExpression(chunk, _result);
}

namespace {

void ExpandStoredExpressions(
  std::unique_ptr<duckdb::Expression>& expr,
  const catalog::InvertedIndexConfig& stored_expressions,
  duckdb::ClientContext& context) {
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    const auto stored = stored_expressions.StoredExpression(
      static_cast<ColumnId>(expr->Cast<duckdb::BoundColumnRefExpression>()
                              .Binding()
                              .column_index.GetIndex()));
    if (!stored.empty()) {
      expr = DeserializeBoundExpression(stored, context);
    }
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      ExpandStoredExpressions(child, stored_expressions, context);
    });
}

}  // namespace

std::string NormalizedExpression(
  const duckdb::Expression& expr, duckdb::idx_t table_id,
  std::span<const ColumnId> col_index_to_id, duckdb::ClientContext& context,
  const catalog::InvertedIndexConfig* stored_expressions) {
  auto normalized =
    NormalizeBoundExpression(expr, table_id, col_index_to_id, context);
  if (stored_expressions && stored_expressions->StoresExpressions()) {
    ExpandStoredExpressions(normalized, *stored_expressions, context);
  }
  return SerializeBoundExpression(*normalized);
}

namespace {

bool DependsOnSession(const duckdb::LogicalType& type) {
  return duckdb::TypeVisitor::Contains(type, [](const duckdb::LogicalType& t) {
    return t.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ ||
           t.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ_NS ||
           t.id() == duckdb::LogicalTypeId::TIME_TZ ||
           t.id() == duckdb::LogicalTypeId::VARIANT || irs::pg::IsRegLike(t);
  });
}

bool PinsTimeZone(const duckdb::BoundFunctionExpression& func) {
  return func.GetChildren().size() == 2 &&
         func.Function().GetName().GetIdentifierName() == "timezone";
}

}  // namespace

bool ComputedFromRowAlone(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_LAMBDA) {
    return ComputedFromRowAlone(
      *expr.Cast<duckdb::BoundLambdaExpression>().LambdaExpr());
  }
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    const auto& func = expr.Cast<duckdb::BoundFunctionExpression>();
    if (DependsOnSession(func.GetReturnType()) ||
        (!PinsTimeZone(func) &&
         absl::c_any_of(func.GetChildren(), [](const auto& arg) {
           return DependsOnSession(arg->GetReturnType());
         }))) {
      return false;
    }
    if (duckdb::BoundCastExpression::IsCast(func) &&
        duckdb::TypeVisitor::Contains(
          duckdb::BoundCastExpression::SourceType(func),
          duckdb::LogicalTypeId::BLOB) &&
        duckdb::TypeVisitor::Contains(func.GetReturnType(),
                                      duckdb::LogicalTypeId::VARCHAR)) {
      return false;
    }
  }
  bool alone = true;
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      alone = alone && ComputedFromRowAlone(child);
    });
  return alone;
}

}  // namespace sdb::connector
