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

#include "iresearch/types/bignum.hpp"

#include <bit>
#include <vector>

#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/logical_type_axis.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/errcodes.hpp"

namespace duckdb {

// Varchar to Bignum
template<>
bool TryCastToBignum::Operation(string_t input_value, bignum_t& result_value,
                                Vector& result, CastParameters& parameters) {
  string_t encoded;
  if (!Bignum::TryVarcharToBignum(input_value, result, encoded)) {
    return false;
  }
  result_value = bignum_t(encoded);
  return true;
}

template<typename T>
static bool DoubleToBignum(T double_value, bignum_t& result_value,
                           Vector& result) {
  // Check if we can cast it
  if (!std::isfinite(double_value)) {
    // We can't cast inf -inf nan
    return false;
  }
  double_value = std::nearbyint(double_value);
  // Determine if the number is negative
  bool is_negative = double_value < 0;
  // Determine the number of data bytes
  double abs_value = std::abs(double_value);

  if (abs_value == 0) {
    // Return Value 0
    result_value = Bignum::InitializeBignumZero(result);
    return true;
  }
  std::vector<char> value;
  while (abs_value > 0) {
    double quotient = abs_value / 256;
    double truncated = floor(quotient);
    uint8_t byte = static_cast<uint8_t>(abs_value - truncated * 256);
    abs_value = truncated;
    if (is_negative) {
      value.push_back(static_cast<char>(~byte));
    } else {
      value.push_back(static_cast<char>(byte));
    }
  }
  uint32_t data_byte_size = static_cast<uint32_t>(value.size());
  uint32_t blob_size = data_byte_size + Bignum::BIGNUM_HEADER_SIZE;
  result_value.data = StringVector::EmptyString(result, blob_size);
  auto writable_blob = result_value.data.GetDataWriteable();
  Bignum::SetHeader(writable_blob, data_byte_size, is_negative);
  // Add data bytes to the blob, starting off after header bytes
  idx_t blob_string_idx = value.size() - 1;
  for (idx_t i = Bignum::BIGNUM_HEADER_SIZE; i < blob_size; i++) {
    writable_blob[i] = value[blob_string_idx--];
  }
  result_value.data.Finalize();
  return true;
}

template<>
bool TryCastToBignum::Operation(double double_value, bignum_t& result_value,
                                Vector& result, CastParameters& parameters) {
  return DoubleToBignum(double_value, result_value, result);
}

template<>
bool TryCastToBignum::Operation(float double_value, bignum_t& result_value,
                                Vector& result, CastParameters& parameters) {
  return DoubleToBignum(double_value, result_value, result);
}

namespace {

uint32_t MagnitudeBytes(uint64_t magnitude) {
  return (std::bit_width(magnitude | 1) + 7) / 8;
}

uint32_t MagnitudeBytes(absl::uint128 magnitude) {
  const auto upper = absl::Uint128High64(magnitude);
  return upper != 0 ? 8 + MagnitudeBytes(upper)
                    : MagnitudeBytes(absl::Uint128Low64(magnitude));
}

struct IntCastToBignum {
  template<typename SRC>
  static bignum_t Operation(SRC input, StringHeap& heap) {
    const bool is_negative = input < SRC(0);
    auto magnitude = [&] {
      if constexpr (Int128<SRC>) {
        return input.ToUint128();
      } else {
        return static_cast<uint64_t>(input);
      }
    }();
    if (is_negative) {
      magnitude = -magnitude;
    }

    const auto data_byte_size = MagnitudeBytes(magnitude);
    auto blob_size = data_byte_size + Bignum::BIGNUM_HEADER_SIZE;
    auto blob = heap.EmptyString(blob_size);
    auto writable_blob = blob.GetDataWriteable();
    Bignum::SetHeader(writable_blob, data_byte_size, is_negative);
    if (is_negative) {
      magnitude = ~magnitude;
    }
    // Add data bytes to the blob, starting off after header bytes
    for (; blob_size > Bignum::BIGNUM_HEADER_SIZE; magnitude >>= 8) {
      writable_blob[--blob_size] = static_cast<char>(magnitude);
    }
    blob.Finalize();
    return bignum_t(blob);
  }
};

bool DecimalToBignum(Vector& source, Vector& result, idx_t count,
                     CastParameters& parameters) {
  Vector rounded(LogicalType::HUGEINT, count);
  VectorOperations::DefaultCast(source, rounded, count);
  return VectorCastHelpers::StringCast<hugeint_t, IntCastToBignum, bignum_t>(
    rounded, result, count, parameters);
}

struct BignumToDecimalCast {
  template<typename SRC, typename DST>
  static bool Operation(const SRC& input, DST& result,
                        CastParameters& parameters, uint8_t width,
                        uint8_t scale) {
    hugeint_t value;
    if (Bignum::BignumToInt(input, value)) {
      return TryCastToDecimal::Operation(value, result, parameters, width,
                                         scale);
    }
    HandleCastError::AssignError(
      absl::StrCat("Could not cast value ", Bignum::BignumToVarchar(input),
                   " to DECIMAL(", width, ",", scale, ")"),
      parameters, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
    return false;
  }
};

}  // namespace

BoundCastInfo Bignum::NumericToBignumCastSwitch(const LogicalType& source) {
  return irs::ResolveOr<LogicalNumericTypes>(
    source.id(),
    []<typename T> {
      if constexpr (std::is_floating_point_v<T>) {
        return BoundCastInfo(
          &VectorCastHelpers::TryCastStringLoop<T, bignum_t, TryCastToBignum>);
      } else {
        return BoundCastInfo(
          &VectorCastHelpers::StringCast<T, IntCastToBignum, bignum_t>);
      }
    },
    [&] {
      return source.id() == LogicalTypeId::DECIMAL
               ? BoundCastInfo(&DecimalToBignum)
               : BoundCastInfo(&DefaultCasts::TryVectorNullCast);
    });
}

BoundCastInfo DefaultCasts::BignumCastSwitch(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target) {
  D_ASSERT(source.id() == LogicalTypeId::BIGNUM);
  return irs::ResolveOr<LogicalNumericTypes>(
    target.id(),
    []<typename T> {
      using Convert = std::conditional_t<std::is_floating_point_v<T>,
                                         BignumToFloatingCast, BignumToIntCast>;
      return BoundCastInfo(
        &VectorCastHelpers::TryCastLoop<bignum_t, T, Convert>);
    },
    [&] {
      switch (target.id()) {
        case LogicalTypeId::VARCHAR:
          return BoundCastInfo(
            &VectorCastHelpers::StringCast<bignum_t, BignumCastToVarchar>);
        case LogicalTypeId::DECIMAL:
          return BoundCastInfo(
            &VectorCastHelpers::ToDecimalCast<bignum_t, BignumToDecimalCast>);
        default:
          return BoundCastInfo(&TryVectorNullCast);
      }
    });
}

}  // namespace duckdb
