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

BoundCastInfo DefaultCasts::BlobCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  // now switch on the result type
  switch (target.id()) {
    case LogicalTypeId::VARCHAR:
      // blob to varchar
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<string_t, duckdb::CastFromBlob>);
    case LogicalTypeId::UUID:
      // blob to uuid
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, hugeint_t,
                                              duckdb::TryCastBlobToUUID>);
    case LogicalTypeId::BIT:
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<string_t, duckdb::CastFromBlobToBit>);
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      return BlobToGeoCast(input, source, target);
    default:
      return DefaultCasts::TryVectorNullCast;
  }
}

}  // namespace duckdb
