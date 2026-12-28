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
#include "iresearch/types/operator/cast.hpp"

namespace duckdb {

BoundCastInfo DefaultCasts::UUIDCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  // now switch on the result type
  switch (target.id()) {
    case LogicalTypeId::VARCHAR:
      // uuid to varchar
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<hugeint_t, duckdb::CastFromUUID>);
    case LogicalTypeId::BLOB:
      // uuid to blob
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<hugeint_t, duckdb::CastFromUUIDToBlob>);
    case LogicalTypeId::UHUGEINT:
      // uuid to uhugeint
      return BoundCastInfo(
        &VectorCastHelpers::TemplatedCastLoop<hugeint_t, uhugeint_t,
                                              duckdb::CastFromUUIDToUHugeint>);
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
