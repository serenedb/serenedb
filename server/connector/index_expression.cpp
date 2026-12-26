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
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <utility>
#include <vector>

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
    auto& lambda = irs::utils::downCast<duckdb::BoundLambdaExpression>(expr);
    lambda.SetLambdaExpr(WithoutSource(*lambda.LambdaExpr()));
    lambda.SetParameterNames({});
  } else if (expr.GetExpressionClass() ==
             duckdb::ExpressionClass::BOUND_FUNCTION) {
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr)
      .IsOperatorMutable() = false;
  }
}

const duckdb::TableIndex kRow{0};

std::unique_ptr<duckdb::Expression> NormalizeBoundExpression(
  const duckdb::Expression& expr, std::span<const ColumnId> col_index_to_id,
  duckdb::ClientContext& context) {
  auto copy = duckdb::Optimizer::OptimizeExpression(context, expr.Copy());
  duckdb::ExpressionIterator::EnumerateExpression(
    copy, [&](duckdb::Expression& e) {
      ClearSource(e);
      if (e.GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
        auto& cref = irs::utils::downCast<duckdb::BoundColumnRefExpression>(e);
        const auto idx = cref.Binding().column_index.GetIndex();
        SDB_ASSERT(idx < col_index_to_id.size());
        const auto col_id = col_index_to_id[idx];
        cref.BindingMutable() = duckdb::ColumnBinding(
          kRow, duckdb::ProjectionIndex(static_cast<duckdb::idx_t>(col_id)));
      }
    });
  return copy;
}

}  // namespace

std::unique_ptr<duckdb::Expression> ResolveOverChunk(
  const duckdb::Expression& normalized, const duckdb::DataChunk& chunk,
  std::span<const ColumnId> slot_to_col_id) {
  SDB_ASSERT(chunk.ColumnCount() >= slot_to_col_id.size());
  std::vector<duckdb::ColumnBinding> bindings;
  std::vector<duckdb::LogicalType> types;
  bindings.reserve(slot_to_col_id.size());
  types.reserve(slot_to_col_id.size());
  for (duckdb::idx_t slot = 0; slot < slot_to_col_id.size(); ++slot) {
    bindings.emplace_back(kRow, duckdb::ProjectionIndex(slot_to_col_id[slot]));
    types.emplace_back(chunk.data[slot].GetType());
  }
  duckdb::ColumnBindingResolver resolver{std::move(bindings), std::move(types)};
  auto resolved = normalized.Copy();
  resolver.VisitExpression(&resolved);
  return resolved;
}

std::unique_ptr<duckdb::Expression> DeserializeBoundExpression(
  std::string_view bytes, duckdb::ClientContext& context) {
  duckdb::MemoryStream stream(
    reinterpret_cast<duckdb::data_ptr_t>(const_cast<char*>(bytes.data())),
    bytes.size());
  duckdb::BinaryDeserializer deserializer{stream};
  deserializer.Set<duckdb::ClientContext&>(context);
  return deserializer.Deserialize<duckdb::Expression>();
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
      const auto& function =
        irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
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
  const search::IndexConfig& config, size_t key,
  duckdb::ClientContext& context) {
  auto& bound = config.BoundKeyOf(key);
  {
    absl::ReaderMutexLock lock{&bound.mutex};
    if (bound.expression) {
      return bound.expression;
    }
  }
  std::shared_ptr<const duckdb::Expression> expression =
    DeserializeBoundExpression(config.keys[key].expression, context);
  if (OutlivesSession(*expression)) {
    absl::MutexLock lock{&bound.mutex};
    bound.expression = expression;
  }
  return expression;
}

IndexedExpression::Prepared::Prepared(
  duckdb::ClientContext& context,
  std::shared_ptr<const duckdb::Expression> over_chunk)
  : expression{std::move(over_chunk)}, executor{context, *expression} {
  result.Initialize(context, std::vector{expression->GetReturnType()});
}

IndexedExpression::IndexedExpression(
  duckdb::ClientContext& context,
  std::shared_ptr<const duckdb::Expression> normalized, irs::field_id field,
  search::BoundKey* bound)
  : _context{&context},
    _normalized{std::move(normalized)},
    _bound{bound},
    _field{field} {}

std::shared_ptr<const duckdb::Expression> IndexedExpression::Resolve(
  const duckdb::DataChunk& chunk,
  std::span<const ColumnId> slot_to_col_id) const {
  auto* bound = _bound;
  if (bound) {
    absl::ReaderMutexLock lock{&bound->mutex};
    if (bound->expression != _normalized) {
      bound = nullptr;
    } else if (bound->resolved &&
               absl::c_equal(bound->resolved_for, slot_to_col_id)) {
      return bound->resolved;
    }
  }
  std::shared_ptr<const duckdb::Expression> resolved =
    ResolveOverChunk(*_normalized, chunk, slot_to_col_id);
  if (bound) {
    absl::MutexLock lock{&bound->mutex};
    bound->resolved = resolved;
    bound->resolved_for.assign(slot_to_col_id.begin(), slot_to_col_id.end());
  }
  return resolved;
}

duckdb::Vector& IndexedExpression::Evaluate(
  duckdb::DataChunk& chunk, std::span<const ColumnId> slot_to_col_id) {
  if (!_prepared) {
    _prepared =
      std::make_unique<Prepared>(*_context, Resolve(chunk, slot_to_col_id));
  }
  auto& result = _prepared->result;
  result.Reset();
  _prepared->executor.ExecuteExpression(chunk, result.data.front());
  return result.data.front();
}

namespace {

void ExpandStoredExpressions(std::unique_ptr<duckdb::Expression>& expr,
                             const search::IndexConfig& stored_expressions,
                             duckdb::ClientContext& context) {
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    const auto stored =
      stored_expressions.StoredExpression(static_cast<ColumnId>(
        irs::utils::downCast<duckdb::BoundColumnRefExpression>(*expr)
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
  const duckdb::Expression& expr, std::span<const ColumnId> col_index_to_id,
  duckdb::ClientContext& context,
  const search::IndexConfig* stored_expressions) {
  auto normalized = NormalizeBoundExpression(expr, col_index_to_id, context);
  if (stored_expressions && stored_expressions->StoresExpressions()) {
    ExpandStoredExpressions(normalized, *stored_expressions, context);
  }
  return SerializeBoundExpression(*normalized);
}

std::vector<std::string> NormalizedConjuncts(
  std::unique_ptr<duckdb::Expression> condition,
  std::span<const ColumnId> col_index_to_id, duckdb::ClientContext& context) {
  std::vector<std::unique_ptr<duckdb::Expression>> conjuncts;
  conjuncts.push_back(duckdb::BoundCastExpression::AddCastToType(
    context, std::move(condition), duckdb::LogicalType::BOOLEAN));
  duckdb::LogicalFilter::SplitPredicates(conjuncts);
  std::vector<std::string> texts;
  texts.reserve(conjuncts.size());
  for (const auto& conjunct : conjuncts) {
    texts.push_back(NormalizedExpression(*conjunct, col_index_to_id, context));
  }
  return texts;
}

std::unique_ptr<duckdb::Expression> OverColumns(
  std::unique_ptr<duckdb::Expression> over_row) {
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundReferenceExpression>(
    over_row, [](const duckdb::BoundReferenceExpression& column,
                 std::unique_ptr<duckdb::Expression>& reference) {
      reference = std::make_unique<duckdb::BoundColumnRefExpression>(
        column.GetReturnType(),
        duckdb::ColumnBinding{kRow, duckdb::ProjectionIndex{column.Index()}});
    });
  return over_row;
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

bool TextFollowsSettings(const duckdb::LogicalType& type) {
  return duckdb::TypeVisitor::Contains(type, [](const duckdb::LogicalType& t) {
    return t.id() == duckdb::LogicalTypeId::BLOB ||
           t.id() == duckdb::LogicalTypeId::FLOAT ||
           t.id() == duckdb::LogicalTypeId::DOUBLE;
  });
}

bool PinsTimeZone(const duckdb::BoundFunctionExpression& func) {
  return func.GetChildren().size() == 2 &&
         func.Function().GetName() == "timezone";
}

}  // namespace

bool ComputedFromRowAlone(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_LAMBDA) {
    return ComputedFromRowAlone(
      *irs::utils::downCast<duckdb::BoundLambdaExpression>(expr).LambdaExpr());
  }
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    const auto& func =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
    if (DependsOnSession(func.GetReturnType()) ||
        (!PinsTimeZone(func) &&
         absl::c_any_of(func.GetChildren(), [](const auto& arg) {
           return DependsOnSession(arg->GetReturnType());
         }))) {
      return false;
    }
    if (duckdb::BoundCastExpression::IsCast(func) &&
        TextFollowsSettings(duckdb::BoundCastExpression::SourceType(func)) &&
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
