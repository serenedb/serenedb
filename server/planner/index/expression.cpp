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

#include "server/planner/index/expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <optional>
#include <utility>
#include <vector>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/plan/column_binding_resolver.hpp"
#include "server/function/type_constructor.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

std::optional<duckdb::LogicalType> TypeNumbered(duckdb::ClientContext& context,
                                                catalog::Oid oid) {
  const auto& connection = ConnectionContext::Get(context);
  const auto other = connection.OtherCatalogHolding(oid);
  const auto& object =
    other ? other->Holding(oid) : connection.View().Holding(oid);
  return object ? std::optional{duckdb::TypeOf(*object, oid)} : std::nullopt;
}

std::string SerializeBoundExpression(
  const duckdb::Expression& expr,
  std::optional<duckdb::KnownType> known_type = {}) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer serializer{stream};
  serializer.known_type = known_type;
  serializer.Begin();
  expr.Serialize(serializer);
  serializer.End();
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
    auto& call = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
    call.IsOperatorMutable() = false;
    call.SetScope(nullptr);
  }
}

std::string IdentityOf(const duckdb::Expression& normalized,
                       duckdb::ClientContext& context) {
  std::string layouts;
  const auto has_object = [&](const duckdb::LogicalType& type) {
    if (catalog::IsBuiltin(type.Oid())) {
      return false;
    }
    const auto known = TypeNumbered(context, type.Oid());
    if (!known || !known->EqualsIncludingCollation(type)) {
      return false;
    }
    duckdb::TypeVisitor::Contains(
      type.WithBases(), [&](const duckdb::LogicalType& part) {
        if (part.id() == duckdb::LogicalTypeId::ENUM) {
          absl::StrAppend(&layouts, duckdb::EnumType::GetLayout(part), ",");
        }
        return false;
      });
    return true;
  };
  return SerializeBoundExpression(normalized, duckdb::KnownType{has_object}) +
         layouts;
}

std::optional<duckdb::LogicalType> WithCurrentLabels(
  duckdb::ClientContext& context, const duckdb::LogicalType& type) {
  if (catalog::IsBuiltin(type.Oid())) {
    return std::nullopt;
  }
  auto now = TypeNumbered(context, type.Oid());
  if (!now || now->id() != duckdb::LogicalTypeId::ENUM ||
      duckdb::EnumType::GetLayout(*now) != duckdb::EnumType::GetLayout(type)) {
    return std::nullopt;
  }
  return now;
}

const duckdb::TableIndex kRow{0};

std::unique_ptr<duckdb::Expression> NormalizeBoundExpression(
  const duckdb::Expression& expr, std::span<const ColumnId> col_index_to_id,
  duckdb::ClientContext& context) {
  std::vector<std::unique_ptr<duckdb::Expression>> rewritten;
  rewritten.push_back(expr.Copy());
  duckdb::Optimizer::RewriteExpressions(context, rewritten);
  auto copy = std::move(rewritten.front());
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
  catalog::Oid known = 0;
  std::optional<duckdb::LogicalType> now;
  const auto update = [&](const duckdb::LogicalType& type) {
    if (type.Oid() != known) {
      now = WithCurrentLabels(context, type);
      known = type.Oid();
    }
    return now ? *now : type;
  };
  deserializer.Set(duckdb::UpdateEnum{update});
  return deserializer.Deserialize<duckdb::Expression>();
}

IndexedExpression::Prepared::Prepared(
  duckdb::ClientContext& context,
  std::unique_ptr<duckdb::Expression> over_chunk)
  : expression{std::move(over_chunk)}, executor{context, *expression} {
  result.Initialize(context, {&expression->GetReturnType(), 1});
}

IndexedExpression::IndexedExpression(duckdb::ClientContext& context,
                                     std::string_view normalized,
                                     irs::field_id field)
  : _context{&context},
    _normalized{DeserializeBoundExpression(normalized, context)},
    _field{field} {}

duckdb::Vector& IndexedExpression::Evaluate(
  duckdb::DataChunk& chunk, std::span<const ColumnId> slot_to_col_id) {
  if (!_prepared) {
    _prepared = std::make_unique<Prepared>(
      *_context, ResolveOverChunk(*_normalized, chunk, slot_to_col_id));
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
    const auto column =
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(*expr)
        .Binding()
        .column_index;
    if (!column.IsValid()) {
      return;
    }
    if (const auto* stored = stored_expressions.StoredExpression(
          static_cast<ColumnId>(column.GetIndex()))) {
      expr =
        DeserializeBoundExpression(stored->Bound(context).expression, context);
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
  return IdentityOf(*normalized, context);
}

search::BoundKey BindKey(const duckdb::Expression& expr,
                         std::span<const ColumnId> col_index_to_id,
                         duckdb::ClientContext& context) {
  const auto normalized =
    NormalizeBoundExpression(expr, col_index_to_id, context);
  return {
    .expression = SerializeBoundExpression(*normalized),
    .identity = IdentityOf(*normalized, context),
  };
}

std::vector<std::unique_ptr<duckdb::Expression>> Conjuncts(
  std::unique_ptr<duckdb::Expression> condition,
  duckdb::ClientContext& context) {
  std::vector<std::unique_ptr<duckdb::Expression>> conjuncts;
  conjuncts.push_back(duckdb::BoundCastExpression::AddCastToType(
    context, std::move(condition), duckdb::LogicalType::BOOLEAN));
  duckdb::LogicalFilter::SplitPredicates(conjuncts);
  return conjuncts;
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

bool IsParallelUnsafe(duckdb::ClientContext& context,
                      const search::IndexConfig& config) {
  if (!config.uses_types) {
    return false;
  }
  const auto unsafe = [&](const search::BoundKey& key) {
    return DeserializeBoundExpression(key.expression, context)
      ->IsParallelUnsafe();
  };
  const auto unsafe_key = [&](const search::IndexKey& key) {
    return key.IsComputed() && unsafe(key.Bound(context));
  };
  const auto unsafe_predicate = [&](const search::ConstraintKey& key) {
    return key.has_predicate &&
           absl::c_any_of(key.expressions->Bound(context).predicate, unsafe);
  };
  return absl::c_any_of(config.keys, unsafe_key) ||
         absl::c_any_of(config.constraint_keys, unsafe_predicate);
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
  return duckdb::ExpressionIterator::AllChild(expr, ComputedFromRowAlone);
}

}  // namespace sdb::connector
