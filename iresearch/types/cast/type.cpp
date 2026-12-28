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

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"

namespace duckdb {

BoundCastInfo DefaultCasts::TypeCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  // now switch on the result type
  if (target == LogicalType::VARCHAR) {
    // type to varchar
    return BoundCastInfo(
      &VectorCastHelpers::StringCast<string_t, duckdb::CastFromType>);
  }
  return nullptr;
}

}  // namespace duckdb
