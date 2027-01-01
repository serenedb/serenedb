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

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class NodeStatistics {
 public:
  NodeStatistics()
    : has_estimated_cardinality(false), has_max_cardinality(false) {}
  explicit NodeStatistics(idx_t estimated_cardinality)
    : has_estimated_cardinality(true),
      has_max_cardinality(false),
      estimated_cardinality(estimated_cardinality) {}
  NodeStatistics(idx_t estimated_cardinality, idx_t max_cardinality)
    : has_estimated_cardinality(true),
      has_max_cardinality(true),
      estimated_cardinality(estimated_cardinality),
      max_cardinality(max_cardinality) {}

  //! Whether or not the node has an estimated cardinality specified
  bool has_estimated_cardinality;
  //! Whether or not the node has a maximum cardinality specified
  bool has_max_cardinality;
  //! The estimated cardinality at the specified node
  idx_t estimated_cardinality;
  //! The max possible cardinality at the specified node
  idx_t max_cardinality;
};

}  // namespace duckdb
