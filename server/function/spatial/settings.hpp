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

#include "server/function/scalar_function.hpp"
#include "server/function/spatial/geometry/allocator.hpp"

namespace duckdb {

struct AxisOrder final : FunctionData {
  explicit AxisOrder(bool always_xy) : always_xy(always_xy) {}

  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input);
  static const AxisOrder& Get(const ExpressionState& state);

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<AxisOrder>(always_xy);
  }
  bool Equals(const FunctionData& other) const final {
    return always_xy == downCast<AxisOrder>(other).always_xy;
  }

  sgl::vertex_xy ToLatLon(const sgl::vertex_xy& vertex) const {
    return always_xy ? sgl::vertex_xy{vertex.y, vertex.x} : vertex;
  }

  const bool always_xy;
};

}  // namespace duckdb
