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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/column_binding_map.hpp"

namespace duckdb {

enum class DistinctCountSource : uint8_t {
  CARDINALITY,
  MIN_MAX,
  HLL,
  EXACT,
};

struct DistinctCount {
 public:
  DistinctCount(idx_t distinct_count, DistinctCountSource source)
    : distinct_count(distinct_count), source(source) {}

 public:
  idx_t distinct_count;
  DistinctCountSource source;
};

struct RelationColumnStats {
 public:
  RelationColumnStats(ColumnBinding binding, DistinctCount distinct_count,
                      Identifier name)
    : binding(binding), distinct_count(distinct_count), name(std::move(name)) {}

 public:
  ColumnBinding binding;
  DistinctCount distinct_count;
  Identifier name;
};

struct RelationStats {
 public:
  RelationStats() {}

 public:
  optional_idx FindColumn(ColumnBinding binding) const;
  optional_ptr<const RelationColumnStats> GetColumnStats(
    ColumnBinding binding) const;
  bool MatchesBindings(const std::vector<ColumnBinding>& bindings) const;
  void Verify(const std::vector<ColumnBinding>& bindings) const {
    D_ASSERT(!stats_initialized || MatchesBindings(bindings));
  }

 public:
  std::vector<RelationColumnStats> columns;
  idx_t cardinality{1};
  double filter_strength = 1;
  bool stats_initialized = false;
  Identifier table_name;
};

class RelationColumnLookup {
 public:
  explicit RelationColumnLookup(const RelationStats& stats);

  optional_ptr<const RelationColumnStats> GetColumnStats(
    ColumnBinding binding) const;

 private:
  const RelationStats& stats;
  column_binding_map_t<idx_t> positions;
};

}  // namespace duckdb
