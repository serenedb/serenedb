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
#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/scalar/operator/interpolate.hpp"

namespace duckdb {

struct QuantileBindData : public FunctionData {
  explicit QuantileBindData(ClientContext& context) : context(context) {}
  QuantileBindData(ClientContext& context, std::span<const double> parameters);

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<QuantileBindData>(*this);
  }
  bool Equals(const FunctionData& other_p) const final;

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundAggregateFunction& function);

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function);

  ClientContext& context;
  std::vector<Share> quantiles;
  std::vector<idx_t> order;
  bool desc = false;
};

}  // namespace duckdb
