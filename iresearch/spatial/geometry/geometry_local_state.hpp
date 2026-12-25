////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#pragma once

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/spatial/geometry/geometry_serialization.hpp"
#include "iresearch/spatial/geometry/sgl.hpp"

#include <memory>

namespace duckdb {

class GeometryLocalState final : public FunctionLocalState {
public:
	explicit GeometryLocalState(ClientContext &context);

	static std::unique_ptr<FunctionLocalState> Init(ExpressionState &state, const BoundFunctionExpression &expr,
	                                                FunctionData *bind_data);
	static std::unique_ptr<FunctionLocalState> InitCast(CastLocalStateParameters &parameters);

	static GeometryLocalState &ResetAndGet(ExpressionState &state);
	static GeometryLocalState &ResetAndGet(CastParameters &parameters);

	void Deserialize(const string_t &blob, sgl::geometry &geom) {
		Serde::Deserialize(geom, arena, blob.GetDataUnsafe(), blob.GetSize());
	}
	void Deserialize(const string_t &blob, sgl::prepared_geometry &geom) {
		Serde::DeserializePrepared(geom, arena, blob.GetDataUnsafe(), blob.GetSize());
	}
	sgl::geometry *DeserializeToHeap(const string_t &blob);

	static string_t Serialize(Vector &vector, const sgl::geometry &geom) {
		const auto size = Serde::GetRequiredSize(geom);
		auto blob = StringVector::EmptyString(vector, size);
		Serde::Serialize(geom, blob.GetDataWriteable(), size);
		blob.Finalize();
		return blob;
	}

	ArenaAllocator &GetArena() {
		return arena;
	}
	GeometryAllocator &GetAllocator() {
		return allocator;
	}

private:
	ArenaAllocator arena;
	GeometryAllocator allocator;
};

} // namespace duckdb
