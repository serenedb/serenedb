////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <vector>

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/spatial/geometry/geometry_serialization.hpp"
#include "iresearch/spatial/geometry/sgl.hpp"

namespace duckdb {

class GeometryLocalState final : public FunctionLocalState {
 public:
  explicit GeometryLocalState(ClientContext& context);

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data);
  static std::unique_ptr<FunctionLocalState> InitCast(
    CastLocalStateParameters& parameters);

  static GeometryLocalState& ResetAndGet(ExpressionState& state);
  static GeometryLocalState& ResetAndGet(CastParameters& parameters);

  void Deserialize(const string_t& blob, sgl::geometry& geom) {
    Serde::Deserialize(geom, arena, blob.GetDataUnsafe(), blob.GetSize());
  }
  void Deserialize(const string_t& blob, sgl::prepared_geometry& geom) {
    Serde::DeserializePrepared(geom, arena, blob.GetDataUnsafe(),
                               blob.GetSize());
  }
  sgl::geometry* DeserializeToHeap(const string_t& blob);

  static string_t Serialize(Vector& vector, const sgl::geometry& geom) {
    const auto size = Serde::GetRequiredSize(geom);
    auto blob = StringVector::EmptyString(vector, size);
    Serde::Serialize(geom, blob.GetDataWriteable(), size);
    blob.Finalize();
    return blob;
  }

  ArenaAllocator& GetArena() { return arena; }
  GeometryAllocator& GetAllocator() { return allocator; }
  std::vector<sgl::prepared_geometry::index_pair>& GetIndexPairs() {
    return index_pairs;
  }

 private:
  ArenaAllocator arena;
  GeometryAllocator allocator;
  std::vector<sgl::prepared_geometry::index_pair> index_pairs;
};

}  // namespace duckdb
