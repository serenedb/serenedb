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

#include <absl/functional/function_ref.h>

#include <span>

#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/partitioned_tuple_data.hpp"
#include "server/function/aggregate_state_layout.hpp"

namespace duckdb {

class ClientContext;

//! The immutable spill metadata of an aggregate layout: its state export
//! layouts and the types of the spillable columnar representation (the group
//! columns and hash, then one column per state)
struct AggregateStateSpillPlan {
  std::vector<AggregateStateLayout> state_layouts;
  std::vector<LogicalType> exported_types;
};

//! Converts native aggregate states to and from a spillable columnar
//! representation.
class AggregateStateSpilling {
 public:
  static bool MayUseArena(const BoundAggregateFunction& function,
                          FunctionData* bind_data);
  //! Returns a spill plan if the layout contains arena-backed states that can
  //! be serialized safely, or nullptr if the layout's states cannot or need not
  //! be spilled
  static std::unique_ptr<AggregateStateSpillPlan> TryCreateSpillPlan(
    const TupleDataLayout& layout);
  //! Serializes native rows into hash-partitioned column collections
  static void ExportStates(
    ClientContext& context, const TupleDataLayout& layout,
    const AggregateStateSpillPlan& plan,
    std::span<const std::unique_ptr<TupleDataCollection>> sources,
    std::span<std::unique_ptr<ColumnDataCollection>> exported,
    idx_t exported_radix_bits, ArenaAllocator& allocator);
  //! Imports and combines one chunk of exported states at a time
  static void ImportStates(
    ClientContext& context, const std::shared_ptr<TupleDataLayout>& layout,
    const AggregateStateSpillPlan& plan, ColumnDataCollection& exported,
    ArenaAllocator& allocator,
    absl::FunctionRef<void(TupleDataCollection&)> combine);
};

}  // namespace duckdb
