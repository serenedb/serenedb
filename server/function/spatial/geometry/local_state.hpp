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
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/function.hpp"
#include "server/function/spatial/geometry/allocator.hpp"
#include "server/function/spatial/geometry/serialization.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

class GeometryLocalState final : public FunctionLocalState {
 public:
  explicit GeometryLocalState(ClientContext& context);

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression&, FunctionData*) {
    return std::make_unique<GeometryLocalState>(state.GetContext());
  }
  static std::unique_ptr<FunctionLocalState> InitCast(
    CastLocalStateParameters& parameters) {
    return std::make_unique<GeometryLocalState>(*parameters.context);
  }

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
  irs::TrackedVector<sgl::prepared_geometry::index_pair>& GetIndexPairs() {
    return index_pairs;
  }

 private:
  ArenaAllocator arena;
  GeometryAllocator allocator;
  irs::TrackedVector<sgl::prepared_geometry::index_pair> index_pairs;
};

}  // namespace duckdb
