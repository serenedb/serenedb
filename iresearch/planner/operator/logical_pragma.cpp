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

#include "iresearch/planner/operator/logical_pragma.hpp"

namespace duckdb {

idx_t LogicalPragma::EstimateCardinality(ClientContext& context) { return 1; }

}  // namespace duckdb
