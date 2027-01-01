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

#include <algorithm>
#include <memory>
#include <optional>

#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/types/cast/local_state.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/scalar/tablefilter/helpers.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

struct BloomFilterLookup {
  using Data = BloomFilterFunctionData;

  static FilterPropagateResult Prune(const Data& data,
                                     const BaseStatistics& stats);

  idx_t Find(const BloomFilter& filter, const Vector& keys,
             optional_ptr<const SelectionVector> sel, SelectionVector& found,
             idx_t scan_count, idx_t count);

  Vector hashes{LogicalType::HASH};
  idx_t capacity = STANDARD_VECTOR_SIZE;
};

struct PrefixRangeLookup {
  using Data = PrefixRangeFunctionData;

  static FilterPropagateResult Prune(const Data& data,
                                     const BaseStatistics& stats);

  static idx_t Find(const PrefixRangeFilter& filter, Vector& keys,
                    optional_ptr<const SelectionVector> sel,
                    SelectionVector& found, idx_t scan_count, idx_t count) {
    return filter.LookupKeys(keys, sel, found, count);
  }
};

idx_t KeepNullRows(const VectorValidityIterator& keys,
                   const SelectionVector& sel, const SelectionVector& found,
                   idx_t found_count, SelectionVector& rows, idx_t count);

template<typename LOOKUP>
class RuntimeFilterExecutor final : public FilterExecutor {
 public:
  using Data = LOOKUP::Data;

  RuntimeFilterExecutor(const Data& data, bool adaptive)
    : filter(data.filter), filters_null_values(data.filters_null_values) {
    if (adaptive && data.n_vectors_to_check != 0) {
      stats.emplace(data.n_vectors_to_check, data.selectivity_threshold);
    }
  }

  bool CanCache() const final {
    return !stats && filter && filter->IsPublished();
  }
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                idx_t count) final {
    D_ASSERT(CanCache());
    return CreateBooleanCache(values, count);
  }

  bool PassesAll() {
    return !filter || !filter->IsPublished() ||
           (stats && stats->SkipIfPaused());
  }

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    const auto count = approved_tuple_count;
    if (count == 0 || PassesAll()) {
      return count;
    }
    if (found.Capacity() < count || found.data() == sel.data()) {
      found.Initialize(std::max(count, found.Capacity()));
    }
    const auto found_count = lookup.Find(
      *filter, vector, sel.IsSet() ? &sel : nullptr, found, scan_count, count);
    if (found_count != count) {
      approved_tuple_count = Narrow(sel, vector, found_count, count);
    }
    UpdateStats(approved_tuple_count, count);
    return approved_tuple_count;
  }

  idx_t Select(Vector& keys, SelectionVector& positions, idx_t count) {
    const auto kept = FindPositions(keys, positions, count);
    UpdateStats(kept, count);
    return kept;
  }

 private:
  void UpdateStats(idx_t accepted, idx_t processed) {
    if (stats) {
      stats->Update(accepted, processed);
    }
  }

  static void Reserve(SelectionVector& sel, idx_t count) {
    if (sel.Capacity() < count) {
      sel.Initialize(count);
    }
  }

  idx_t Narrow(SelectionVector& sel, const Vector& keys, idx_t found_count,
               idx_t count) {
    if (!filters_null_values) {
      const auto validity = keys.Validity();
      if (validity.CanHaveNull()) {
        Reserve(found_or_null, count);
        const auto kept =
          KeepNullRows(validity, sel, found, found_count, found_or_null, count);
        sel.Initialize(found_or_null);
        return kept;
      }
    }
    if (sel.IsSet()) {
      return sel.SliceInPlace(found, found_count);
    }
    sel.Initialize(found);
    return found_count;
  }

  idx_t FindPositions(Vector& keys, SelectionVector& positions, idx_t count) {
    if (!filters_null_values) {
      const auto validity = keys.Validity();
      if (validity.CanHaveNull()) {
        Reserve(found, count);
        const auto found_count =
          lookup.Find(*filter, keys, nullptr, found, count, count);
        return found_count == count
                 ? count
                 : KeepNullRows(validity,
                                *FlatVector::IncrementalSelectionVector(),
                                found, found_count, positions, count);
      }
    }
    return lookup.Find(*filter, keys, nullptr, positions, count, count);
  }

  decltype(Data::filter) filter;
  std::optional<SelectivityStats> stats;
  LOOKUP lookup;
  SelectionVector found;
  SelectionVector found_or_null;
  bool filters_null_values;
};

template<typename LOOKUP>
struct RuntimeFilterLocalState final : public FunctionLocalState {
  explicit RuntimeFilterLocalState(const LOOKUP::Data& data)
    : executor(data, true) {}

  RuntimeFilterExecutor<LOOKUP> executor;
  SelectionVector result_sel;
};

template<typename LOOKUP>
std::unique_ptr<FunctionLocalState> InitRuntimeFilter(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  return std::make_unique<RuntimeFilterLocalState<LOOKUP>>(
    downCast<typename LOOKUP::Data>(*bind_data));
}

template<typename LOOKUP>
idx_t SelectRuntimeFilter(DataChunk& args, ExpressionState& state,
                          optional_ptr<const SelectionVector> sel,
                          optional_ptr<SelectionVector> true_sel,
                          optional_ptr<SelectionVector> false_sel) {
  const auto count = args.size();
  auto& local_state = downCast<RuntimeFilterLocalState<LOOKUP>>(
    *ExecuteFunctionState::GetFunctionState(state));
  if (local_state.executor.PassesAll()) {
    return SetAllTrueSelection(count, sel, true_sel, false_sel);
  }
  return SelectFilteredRows(
    count, sel, true_sel, false_sel, local_state.result_sel,
    [&](SelectionVector& positions) {
      return local_state.executor.Select(args.data[0], positions, count);
    });
}

template<typename LOOKUP>
FilterPropagateResult PruneRuntimeFilter(
  const FunctionStatisticsPruneInput& input) {
  using Data = LOOKUP::Data;
  return PruneByColumn<Data>(
    input, [](const Data& data, const BaseStatistics& column_stats) {
      if (!data.filter || !data.filter->IsPublished() ||
          !data.filters_null_values) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      if (!column_stats.CanHaveNoNull()) {
        return FilterPropagateResult::FILTER_ALWAYS_FALSE;
      }
      return LOOKUP::Prune(data, column_stats);
    });
}

}  // namespace duckdb
