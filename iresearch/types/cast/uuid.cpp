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

#include "iresearch/types/uuid.hpp"

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"

namespace duckdb {
namespace {

struct UUIDToText {
  static string_t Operation(hugeint_t input, StringHeap& heap) {
    string_t result = heap.EmptyString(36);
    UUID::ToString(input, result.GetDataWriteable());
    result.Finalize();
    return result;
  }
};

struct UUIDToBlob {
  static string_t Operation(hugeint_t input, StringHeap& heap) {
    string_t result = heap.EmptyString(sizeof(input));
    BaseUUID::ToBlob(input, data_ptr_cast(result.GetDataWriteable()));
    result.Finalize();
    return result;
  }
};

bool UUIDToUHugeint(Vector& source, Vector& result, idx_t count,
                    CastParameters&) {
  UnaryExecutor::Execute<hugeint_t, uhugeint_t>(
    source, result, count,
    [](hugeint_t input) { return BaseUUID::ToUHugeint(input); });
  return true;
}

}  // namespace

BoundCastInfo DefaultCasts::UUIDCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  // now switch on the result type
  switch (target.id()) {
    case LogicalTypeId::VARCHAR:
      // uuid to varchar
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<hugeint_t, UUIDToText>);
    case LogicalTypeId::BLOB:
      // uuid to blob
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<hugeint_t, UUIDToBlob>);
    case LogicalTypeId::UHUGEINT:
      // uuid to uhugeint
      return BoundCastInfo(&UUIDToUHugeint);
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
