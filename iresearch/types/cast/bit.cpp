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

#include "iresearch/types/bit.hpp"

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/logical_type_axis.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/errcodes.hpp"

namespace duckdb {
namespace {

struct BitToNumber {
  template<typename T>
  static bool Operation(string_t input, T& result, CastParameters& parameters) {
    // TODO: Allow conversion if the significant bytes of the bitstring can be
    // cast to the target type Currently only allows bitstring -> numeric if the
    // full bitstring fits inside the numeric type
    using Stored = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
    if (input.GetSize() - 1 > sizeof(Stored)) {
      HandleCastError::AssignError(
        absl::StrCat("Bitstring doesn't fit inside of ",
                     magic_enum::enum_name(GetTypeId<Stored>())),
        parameters, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
      return false;
    }
    result = Bit::BitToNumeric<Stored>(input);
    return true;
  }
};

struct BitToBlob {
  static string_t Operation(string_t input, StringHeap& heap) {
    string_t result = heap.EmptyString(input.GetSize() - 1);
    Bit::BitToBlob(input, result);
    result.Finalize();
    return result;
  }
};

struct BitToText {
  static string_t Operation(string_t input, StringHeap& heap) {
    string_t result = heap.EmptyString(Bit::BitLength(input));
    Bit::ToString(input, result.GetDataWriteable());
    result.Finalize();
    return result;
  }
};

}  // namespace

BoundCastInfo DefaultCasts::BitCastSwitch(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  return irs::ResolveOr<LogicalNumericAndBoolTypes>(
    target.id(),
    []<typename T> {
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, T, BitToNumber>);
    },
    [&] {
      switch (target.id()) {
        case LogicalTypeId::BLOB:
          return BoundCastInfo(
            &VectorCastHelpers::StringCast<string_t, BitToBlob>);
        case LogicalTypeId::VARCHAR:
          return BoundCastInfo(
            &VectorCastHelpers::StringCast<string_t, BitToText>);
        default:
          return BoundCastInfo(&TryVectorNullCast);
      }
    });
}

}  // namespace duckdb
