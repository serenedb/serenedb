////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/types/bignum.hpp"

#include <absl/strings/str_cat.h>

#include <cmath>
#include <type_traits>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/general_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {
namespace {

struct ToBignumData {
  ToBignumData(Vector& result, CastParameters& parameters)
    : cast_data{result, parameters},
      arena{StringVector::GetStringAllocator(result)},
      text{parameters.context.get()} {}

  VectorTryCastData cast_data;
  ArenaAllocator& arena;
  bignum::Text text;
};

IRS_NO_INLINE bignum_t FailedText(const string_t& input, TextFailure failure,
                                  ValidityMask& mask, idx_t idx,
                                  VectorTryCastData& cast_data) {
  if (failure == TextFailure::RANGE) {
    return HandleVectorCastError::Operation<bignum_t>(
      absl::StrCat("Could not convert a string of ", input.GetSize(),
                   " characters to BIGNUM: it can hold max ", bignum::kMaxBytes,
                   " data bytes"),
      mask, idx, cast_data, HandleCastError::NUMERIC_VALUE_OUT_OF_RANGE);
  }
  return VectorTryCastStringFailure<bignum_t>(input, mask, idx, cast_data);
}

struct IntegerToBignum {
  template<typename Src>
  static bignum_t Operation(Src input, StringHeap& heap) {
    if constexpr (sizeof(Src) <= sizeof(uint64_t)) {
      return bignum::FromSmall(bignum::ToSmall(input));
    } else {
      return bignum::FromSmall(heap.GetAllocator(), bignum::ToSmall(input));
    }
  }
};

struct FloatingToBignum {
  template<typename Src, typename Dst>
  static Dst Operation(Src input, ValidityMask& mask, idx_t idx,
                       ToBignumData& data) {
    Dst result;
    if (bignum::FromFloating(data.arena, input, result)) [[likely]] {
      return result;
    }
    return VectorTryCastStringFailure<Dst>(input, mask, idx, data.cast_data);
  }
};

struct TextToBignum {
  template<typename Src, typename Dst>
  static Dst Operation(const Src& input, ValidityMask& mask, idx_t idx,
                       ToBignumData& data) {
    Dst result;
    const auto failure = data.text.Read(input, data.arena, result);
    if (failure == TextFailure::NONE) [[likely]] {
      return result;
    }
    return FailedText(input, failure, mask, idx, data.cast_data);
  }
};

struct BignumToNumber {
  template<typename Src, typename Dst>
  static bool Operation(const Src& input, Dst& result) {
    if constexpr (std::is_floating_point_v<Dst>) {
      result = bignum::ToFloating<Dst>(input);
      return std::isfinite(result);
    } else {
      return bignum::ToInteger(input, result);
    }
  }
};

struct BignumToDecimal {
  template<typename Src, typename Dst>
  static bool Operation(const Src& input, Dst& result,
                        CastParameters& parameters, uint8_t width,
                        uint8_t scale) {
    hugeint_t value;
    if (bignum::ToInteger(input, value)) [[likely]] {
      return TryCastToDecimal::Operation(value, result, parameters, width,
                                         scale);
    }
    if (!parameters.error_message || parameters.error_message->empty()) {
      HandleCastError::AssignError(
        absl::StrCat("Could not cast value ", ConvertToString::Operation(input),
                     " to DECIMAL(", width, ",", scale, ")"),
        parameters, HandleCastError::NUMERIC_VALUE_OUT_OF_RANGE);
    }
    return false;
  }
};

template<typename Src, typename Op>
bool ToBignum(Vector& source, Vector& result, idx_t count,
              CastParameters& parameters) {
  ToBignumData data{result, parameters};
  UnaryExecutor::GenericExecute<Src, bignum_t, Op>(source, result, count, data,
                                                   parameters.error_message);
  return data.cast_data.all_converted;
}

template<typename Src>
constexpr cast_function_t kFromInteger =
  &VectorCastHelpers::StringCast<Src, IntegerToBignum, bignum_t>;

template<typename Dst>
constexpr cast_function_t kToNumber =
  &VectorCastHelpers::TryCastLoop<bignum_t, Dst, BignumToNumber>;

template<typename Rounded>
bool DecimalToBignum(Vector& source, Vector& result, idx_t count,
                     CastParameters& parameters) {
  Vector rounded(std::is_same_v<Rounded, hugeint_t> ? LogicalType::HUGEINT
                                                    : LogicalType::BIGINT,
                 count);
  VectorOperations::DefaultCast(source, rounded, count);
  return kFromInteger<Rounded>(rounded, result, count, parameters);
}

bool BignumToText(Vector& source, Vector& result, idx_t count,
                  CastParameters& parameters) {
  auto& arena = StringVector::GetStringAllocator(result);
  bignum::Text text{parameters.context.get()};
  UnaryExecutor::Execute<bignum_t, string_t>(
    source, result, count, [&](const bignum_t& input) {
      return StringVector::WriteToHeap(
        arena, bignum::Text::Bound(input), [&](char* out) {
          return static_cast<idx_t>(text.Write(input, out) - out);
        });
    });
  return true;
}

}  // namespace

BoundCastInfo DefaultCasts::ToBignumCastSwitch(const LogicalType& source) {
  switch (source.id()) {
    case LogicalTypeId::TINYINT:
      return kFromInteger<int8_t>;
    case LogicalTypeId::SMALLINT:
      return kFromInteger<int16_t>;
    case LogicalTypeId::INTEGER:
      return kFromInteger<int32_t>;
    case LogicalTypeId::BIGINT:
      return kFromInteger<int64_t>;
    case LogicalTypeId::HUGEINT:
      return kFromInteger<hugeint_t>;
    case LogicalTypeId::UTINYINT:
      return kFromInteger<uint8_t>;
    case LogicalTypeId::USMALLINT:
      return kFromInteger<uint16_t>;
    case LogicalTypeId::UINTEGER:
      return kFromInteger<uint32_t>;
    case LogicalTypeId::UBIGINT:
      return kFromInteger<uint64_t>;
    case LogicalTypeId::UHUGEINT:
      return kFromInteger<uhugeint_t>;
    case LogicalTypeId::FLOAT:
      return ToBignum<float, FloatingToBignum>;
    case LogicalTypeId::DOUBLE:
      return ToBignum<double, FloatingToBignum>;
    case LogicalTypeId::DECIMAL:
      return source.InternalType() == PhysicalType::INT128
               ? DecimalToBignum<hugeint_t>
               : DecimalToBignum<int64_t>;
    case LogicalTypeId::VARCHAR:
      return ToBignum<string_t, TextToBignum>;
    default:
      return TryVectorNullCast;
  }
}

BoundCastInfo DefaultCasts::BignumCastSwitch(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::TINYINT:
      return kToNumber<int8_t>;
    case LogicalTypeId::SMALLINT:
      return kToNumber<int16_t>;
    case LogicalTypeId::INTEGER:
      return kToNumber<int32_t>;
    case LogicalTypeId::BIGINT:
      return kToNumber<int64_t>;
    case LogicalTypeId::HUGEINT:
      return kToNumber<hugeint_t>;
    case LogicalTypeId::UTINYINT:
      return kToNumber<uint8_t>;
    case LogicalTypeId::USMALLINT:
      return kToNumber<uint16_t>;
    case LogicalTypeId::UINTEGER:
      return kToNumber<uint32_t>;
    case LogicalTypeId::UBIGINT:
      return kToNumber<uint64_t>;
    case LogicalTypeId::UHUGEINT:
      return kToNumber<uhugeint_t>;
    case LogicalTypeId::FLOAT:
      return kToNumber<float>;
    case LogicalTypeId::DOUBLE:
      return kToNumber<double>;
    case LogicalTypeId::DECIMAL:
      return VectorCastHelpers::ToDecimalCast<bignum_t, BignumToDecimal>;
    case LogicalTypeId::VARCHAR:
      return BignumToText;
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
