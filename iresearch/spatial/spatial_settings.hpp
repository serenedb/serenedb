#pragma once

#include "iresearch/function/scalar_function.hpp"
#include "iresearch/spatial/geometry/sgl.hpp"

#include <memory>

namespace duckdb {

struct AxisOrder final : FunctionData {
	explicit AxisOrder(bool always_xy) : always_xy(always_xy) {
	}

	static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput &input);
	static const AxisOrder &Get(const ExpressionState &state);

	std::unique_ptr<FunctionData> Copy() const final;
	bool Equals(const FunctionData &other) const final;

	sgl::vertex_xy ToLatLon(const sgl::vertex_xy &vertex) const {
		return always_xy ? sgl::vertex_xy {vertex.y, vertex.x} : vertex;
	}

	const bool always_xy;
};

} // namespace duckdb
