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

#pragma once

#include <memory>

#include "server/function/aggregate_function.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class BoundAggregateExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE =
    ExpressionClass::BOUND_AGGREGATE;

 public:
  BoundAggregateExpression(BoundAggregateFunction function,
                           std::vector<std::unique_ptr<Expression>> children,
                           std::unique_ptr<Expression> filter,
                           std::unique_ptr<FunctionData> bind_info,
                           AggregateType aggr_type);

 public:
  bool IsDistinct() const { return aggr_type == AggregateType::DISTINCT; }

  const BoundAggregateFunction& Function() const { return function; }
  BoundAggregateFunction& FunctionMutable() { return function; }
  const std::vector<std::unique_ptr<Expression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<Expression>>& GetChildrenMutable() {
    return children;
  }
  const std::unique_ptr<FunctionData>& BindInfo() const { return bind_info; }
  std::unique_ptr<FunctionData>& BindInfoMutable() { return bind_info; }
  AggregateType GetAggregateType() const { return aggr_type; }
  AggregateType& GetAggregateTypeMutable() { return aggr_type; }
  const std::unique_ptr<Expression>& GetFilter() const { return filter; }
  std::unique_ptr<Expression>& GetFilterMutable() { return filter; }
  const std::unique_ptr<BoundOrderModifier>& GetOrderBys() const {
    return order_bys;
  }
  std::unique_ptr<BoundOrderModifier>& GetOrderBysMutable() {
    return order_bys;
  }
  AggregateStateExportMode StateExportMode() const { return state_export_mode; }
  AggregateStateExportMode& StateExportModeMutable() {
    return state_export_mode;
  }

  bool IsAggregate() const override { return true; }
  bool IsFoldable() const override { return false; }
  using Expression::IsVolatile;
  bool PropagatesNullValues() const override;
  bool IsNullWithoutRows() const;
  bool SortsItsInput() const {
    return order_bys && !order_bys->orders.empty() && !children.empty();
  }

  std::string ToString() const override;

  bool Equals(const BaseExpression& other) const override;
  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 protected:
  bool IsNodeVolatile() const override {
    return function.GetStability() == FunctionStability::VOLATILE;
  }
  hash_t NodeHash() const override;

 private:
  //! The bound function expression
  BoundAggregateFunction function;
  //! List of arguments to the function
  std::vector<std::unique_ptr<Expression>> children;
  //! The bound function data (if any)
  std::unique_ptr<FunctionData> bind_info;
  //! The aggregate type (distinct or non-distinct)
  AggregateType aggr_type;
  //! Whether or not we are exporting state in this aggregate
  AggregateStateExportMode state_export_mode{AggregateStateExportMode::NONE};

  //! Filter for this aggregate
  std::unique_ptr<Expression> filter;
  //! The order by expression for this aggregate - if any
  std::unique_ptr<BoundOrderModifier> order_bys;
};

struct AggregateNameFormatter {
  void operator()(std::string* out,
                  const std::unique_ptr<Expression>& expression) const;
};

}  // namespace duckdb
