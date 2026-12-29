////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/expression/aggregate.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/types/hash.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/generic/common.hpp"
#include "server/function/serialization.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/cast.hpp"

namespace duckdb {

BoundAggregateExpression::BoundAggregateExpression(
  BoundAggregateFunction function,
  std::vector<std::unique_ptr<Expression>> children,
  std::unique_ptr<Expression> filter, std::unique_ptr<FunctionData> bind_info,
  AggregateType aggr_type)
  : Expression(ExpressionType::BOUND_AGGREGATE,
               ExpressionClass::BOUND_AGGREGATE, function.GetReturnType()),
    function(std::move(function)),
    children(std::move(children)),
    bind_info(std::move(bind_info)),
    aggr_type(aggr_type),
    state_export_mode(AggregateStateExportMode::NONE),
    filter(std::move(filter)) {
  D_ASSERT(!this->function.GetName().empty());
}

bool BoundAggregateExpression::IsNodeVolatile() const {
  return function.GetStability() == FunctionStability::VOLATILE;
}

std::string BoundAggregateExpression::ToString() const {
  // ordered aggregate
  const bool ordered = order_bys && !order_bys->orders.empty();
  return absl::StrCat(
    SQLIdentifier::ToString(function.GetName()),
    IsDistinct() ? "(DISTINCT " : "(",
    absl::StrJoin(children, ", ", ToStringFormatter()),
    ordered && children.empty() ? ") WITHIN GROUP (" : "",
    ordered ? " ORDER BY " : "",
    ordered ? absl::StrJoin(order_bys->orders, ", ", ToStringFormatter())
            : std::string(),
    ")",
    state_export_mode == AggregateStateExportMode::STATE_EXPORT
      ? " EXPORT_STATE"
      : "",
    filter ? " FILTER (WHERE " : "",
    filter ? filter->ToString() : std::string(), filter ? ")" : "");
}

void AggregateNameFormatter::operator()(
  std::string* out, const std::unique_ptr<Expression>& expression) const {
  auto& aggregate = downCast<BoundAggregateExpression>(*expression);
  absl::StrAppend(out, aggregate.GetName().GetIdentifierName());
  if (aggregate.GetFilter()) {
    absl::StrAppend(
      out, " Filter: ", aggregate.GetFilter()->GetName().GetIdentifierName());
  }
}

hash_t BoundAggregateExpression::NodeHash() const {
  hash_t result = Expression::NodeHash();
  result = CombineHash(result, function.Hash());
  result = CombineHash(result, duckdb::Hash(IsDistinct()));
  return result;
}

bool BoundAggregateExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundAggregateExpression>(other_p);
  if (other.aggr_type != aggr_type) {
    return false;
  }
  if (other.function != function) {
    return false;
  }
  if (children.size() != other.children.size()) {
    return false;
  }
  if (!Expression::Equals(other.filter, filter)) {
    return false;
  }
  for (idx_t i = 0; i < children.size(); i++) {
    if (!Expression::Equals(*children[i], *other.children[i])) {
      return false;
    }
  }
  if (state_export_mode != other.state_export_mode) {
    return false;
  }
  if (!FunctionData::Equals(bind_info.get(), other.BindInfo().get())) {
    return false;
  }
  if (!BoundOrderModifier::Equals(order_bys, other.order_bys)) {
    return false;
  }
  return true;
}

bool BoundAggregateExpression::IsNullWithoutRows() const {
  return function.GetNullHandling() != FunctionNullHandling::SPECIAL_HANDLING &&
         Expression::PropagatesNullValues();
}

bool BoundAggregateExpression::IgnoresDuplicates() const {
  return IsDistinct() ||
         (function.GetDistinctDependent() ==
            AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT &&
          function.GetOrderDependent() ==
            AggregateOrderDependent::NOT_ORDER_DEPENDENT);
}

bool BoundAggregateExpression::PropagatesNullValues() const {
  const auto type = GetReturnType().InternalType();
  return type != PhysicalType::LIST && type != PhysicalType::STRUCT &&
         type != PhysicalType::ARRAY && IsNullWithoutRows();
}

std::unique_ptr<Expression> BoundAggregateExpression::Copy() const {
  std::vector<std::unique_ptr<Expression>> new_children;
  new_children.reserve(children.size());
  for (auto& child : children) {
    new_children.push_back(child->Copy());
  }
  auto new_bind_info = bind_info ? bind_info->Copy() : nullptr;
  auto new_filter = filter ? filter->Copy() : nullptr;
  auto copy = std::make_unique<BoundAggregateExpression>(
    function, std::move(new_children), std::move(new_filter),
    std::move(new_bind_info), aggr_type);
  copy->CopyProperties(*this);
  copy->state_export_mode = state_export_mode;
  copy->order_bys = order_bys ? order_bys->Copy() : nullptr;
  return std::move(copy);
}

void BoundAggregateExpression::Serialize(Serializer& serializer) const {
  Expression::Serialize(serializer);
  serializer.WriteProperty(200, "return_type", return_type);
  serializer.WriteProperty(201, "children", children);
  WriteFunction(serializer, function, bind_info.get());
  serializer.WriteProperty(203, "aggregate_type", aggr_type);
  serializer.WritePropertyWithDefault(204, "filter", filter,
                                      std::unique_ptr<Expression>());
  serializer.WritePropertyWithDefault(205, "order_bys", order_bys,
                                      std::unique_ptr<BoundOrderModifier>());
  serializer.WritePropertyWithDefault(206, "state_export", state_export_mode,
                                      AggregateStateExportMode::NONE);
}

std::unique_ptr<Expression> BoundAggregateExpression::Deserialize(
  Deserializer& deserializer) {
  auto return_type = deserializer.ReadProperty<LogicalType>(200, "return_type");
  auto children =
    deserializer.ReadProperty<std::vector<std::unique_ptr<Expression>>>(
      201, "children");
  auto resolved = ReadAggregateFunction(deserializer, children, return_type);
  auto aggregate_type =
    deserializer.ReadProperty<AggregateType>(203, "aggregate_type");
  auto filter =
    deserializer.ReadPropertyWithExplicitDefault<std::unique_ptr<Expression>>(
      204, "filter", std::unique_ptr<Expression>());
  auto result = std::make_unique<BoundAggregateExpression>(
    std::move(resolved.function), std::move(children), std::move(filter),
    std::move(resolved.bind_data), aggregate_type);
  deserializer.ReadPropertyWithExplicitDefault(
    205, "order_bys", result->order_bys, std::unique_ptr<BoundOrderModifier>());
  deserializer.ReadPropertyWithExplicitDefault(206, "state_export",
                                               result->state_export_mode,
                                               AggregateStateExportMode::NONE);
  if (result->state_export_mode == AggregateStateExportMode::STATE_EXPORT) {
    if (!return_type.IsAggregateState()) {
      throw SerializationException(
        "Aggregate State export should return an aggregate state type");
    }
    ExportAggregateFunction::SetStateExport(*result, return_type);
  } else if (result->return_type != return_type) {
    // return type mismatch - push a cast
    auto& context = deserializer.Get<ClientContext&>();
    return BoundCastExpression::AddCastToType(context, std::move(result),
                                              return_type);
  }
  return Expression::PreserveReturnType(return_type, std::move(result));
}

}  // namespace duckdb
