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

#include <span>
#include <vector>

#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/function/aggregate/holistic/functions.hpp"

namespace duckdb {

// Avoid using naked Values in inner loops...
struct QuantileValue {
  explicit QuantileValue(const Value& v) : val(v), dbl(v.GetValue<double>()) {
    const auto& type = val.type();
    switch (type.id()) {
      case LogicalTypeId::DECIMAL: {
        integral = IntegralValue::Get(v);
        scaling = kPowersOfTen<hugeint_t>[DecimalType::GetScale(type)];
        break;
      }
      default:
        break;
    }
  }

  Value val;

  // DOUBLE
  double dbl;

  // DECIMAL
  hugeint_t integral;
  hugeint_t scaling;

  bool operator==(const QuantileValue& other) const { return val == other.val; }
};

struct QuantileBindData : public FunctionData {
  explicit QuantileBindData(ClientContext& context) : context(context) {}
  QuantileBindData(ClientContext& context, const Value& quantile_p);
  QuantileBindData(ClientContext& context, std::span<const Value> quantiles_p);
  QuantileBindData(const QuantileBindData& other) = default;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<QuantileBindData>(*this);
  }
  bool Equals(const FunctionData& other_p) const override;

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundAggregateFunction& function);

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function);

  ClientContext& context;
  std::vector<QuantileValue> quantiles;
  std::vector<idx_t> order;
  bool desc;
};

}  // namespace duckdb
