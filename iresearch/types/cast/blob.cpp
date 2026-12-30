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

#include "iresearch/types/blob.hpp"

#include "iresearch/types/bit.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/errcodes.hpp"

namespace duckdb {
namespace {

struct BlobToText {
  static string_t Operation(string_t input, StringHeap& heap) {
    string_t result = heap.EmptyString(Blob::GetStringSize(input));
    Blob::ToString(input, result.GetDataWriteable());
    result.Finalize();
    return result;
  }
};

struct BlobToBit {
  static string_t Operation(string_t input, StringHeap& heap) {
    string_t result = heap.EmptyString(idx_t{input.GetSize()} + 1);
    Bit::BlobToBit(input, result);
    result.Finalize();
    return result;
  }
};

struct BlobToUUID {
  static bool Operation(string_t input, hugeint_t& result, Vector&,
                        CastParameters& parameters) {
    if (input.GetSize() != sizeof(hugeint_t)) {
      HandleCastError::AssignError(
        absl::StrCat(
          "invalid input length for type uuid: expected 16 bytes, got ",
          input.GetSize()),
        parameters, ERRCODE_INVALID_BINARY_REPRESENTATION);
      return false;
    }
    result = BaseUUID::FromBlob(const_data_ptr_cast(input.GetData()));
    return true;
  }
};

}  // namespace

BoundCastInfo DefaultCasts::BlobCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  // now switch on the result type
  switch (target.id()) {
    case LogicalTypeId::VARCHAR:
      // blob to varchar
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<string_t, BlobToText>);
    case LogicalTypeId::UUID:
      // blob to uuid
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, hugeint_t, BlobToUUID>);
    case LogicalTypeId::BIT:
      return BoundCastInfo(&VectorCastHelpers::StringCast<string_t, BlobToBit>);
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      return BlobToGeoCast(input, source, target);
    default:
      return DefaultCasts::TryVectorNullCast;
  }
}

}  // namespace duckdb
