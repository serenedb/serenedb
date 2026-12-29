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

#include "iresearch/types/decimal.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/general_cast.hpp"

namespace duckdb {

template<typename T>
static bool FromDecimalCast(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
  auto& source_type = source.GetType();
  auto width = DecimalType::GetWidth(source_type);
  auto scale = DecimalType::GetScale(source_type);
  switch (source_type.InternalType()) {
    case PhysicalType::INT16:
      return VectorCastHelpers::TemplatedDecimalCast<int16_t, T,
                                                     TryCastFromDecimal>(
        source, result, count, parameters, width, scale);
    case PhysicalType::INT32:
      return VectorCastHelpers::TemplatedDecimalCast<int32_t, T,
                                                     TryCastFromDecimal>(
        source, result, count, parameters, width, scale);
    case PhysicalType::INT64:
      return VectorCastHelpers::TemplatedDecimalCast<int64_t, T,
                                                     TryCastFromDecimal>(
        source, result, count, parameters, width, scale);
    case PhysicalType::INT128:
      return VectorCastHelpers::TemplatedDecimalCast<hugeint_t, T,
                                                     TryCastFromDecimal>(
        source, result, count, parameters, width, scale);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented internal type for decimal"));
  }
}

template<typename LIMIT_TYPE, typename FACTOR_TYPE = LIMIT_TYPE>
struct DecimalScaleInput {
  DecimalScaleInput(Vector& result_p, FACTOR_TYPE factor_p,
                    CastParameters& parameters)
    : result(result_p),
      vector_cast_data(result, parameters),
      factor(factor_p) {}
  DecimalScaleInput(Vector& result_p, LIMIT_TYPE limit_p, FACTOR_TYPE factor_p,
                    CastParameters& parameters, uint8_t source_width_p,
                    uint8_t source_scale_p)
    : result(result_p),
      vector_cast_data(result, parameters),
      limit(limit_p),
      source_width(source_width_p),
      source_scale(source_scale_p),
      factor(factor_p) {}

  Vector& result;
  VectorTryCastData vector_cast_data;
  LIMIT_TYPE limit;
  uint8_t source_width;
  uint8_t source_scale;
  FACTOR_TYPE factor;
  FACTOR_TYPE half_factor = 0;
};

template<typename RESULT_TYPE, typename INPUT_TYPE, typename DATA>
[[gnu::noinline]] static RESULT_TYPE DecimalScaleOutOfRange(INPUT_TYPE input,
                                                            ValidityMask& mask,
                                                            idx_t idx,
                                                            DATA& data) {
  auto error = HandleVectorCastError::NeedsMessage(data.vector_cast_data)
                 ? absl::StrCat("Casting value \"",
                                Decimal::ToString(input, data.source_width,
                                                  data.source_scale),
                                "\" to type ", data.result.GetType().ToString(),
                                " failed: value is out of range!")
                 : std::string();
  return HandleVectorCastError::Operation<RESULT_TYPE>(
    std::move(error), mask, idx, data.vector_cast_data,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
}

struct DecimalScaleUpOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(
    INPUT_TYPE input, ValidityMask& mask, idx_t idx,
    DecimalScaleInput<INPUT_TYPE, RESULT_TYPE>& data) {
    return Cast::Operation<INPUT_TYPE, RESULT_TYPE>(input) * data.factor;
  }
};

struct DecimalScaleUpCheckOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(
    INPUT_TYPE input, ValidityMask& mask, idx_t idx,
    DecimalScaleInput<INPUT_TYPE, RESULT_TYPE>& data) {
    if (input >= data.limit || input <= -data.limit) {
      return DecimalScaleOutOfRange<RESULT_TYPE>(input, mask, idx, data);
    }
    return Cast::Operation<INPUT_TYPE, RESULT_TYPE>(input) * data.factor;
  }

  template<irs::casts::Integer INPUT_TYPE, irs::casts::Integer RESULT_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    DecimalScaleInput<INPUT_TYPE, RESULT_TYPE>& data) {
    return irs::casts::ScaleRows(input, count, data.factor, data.limit, result);
  }
};

template<typename SOURCE, typename DEST, typename POWERS_SOURCE,
         typename POWERS_DEST>
static bool TemplatedDecimalScaleUp(Vector& source, Vector& result, idx_t count,
                                    CastParameters& parameters) {
  auto source_scale = DecimalType::GetScale(source.GetType());
  auto source_width = DecimalType::GetWidth(source.GetType());
  auto result_scale = DecimalType::GetScale(result.GetType());
  auto result_width = DecimalType::GetWidth(result.GetType());
  D_ASSERT(result_scale >= source_scale);
  idx_t scale_difference = result_scale - source_scale;
  DEST multiply_factor =
    UnsafeNumericCast<DEST>(POWERS_DEST::POWERS_OF_TEN[scale_difference]);
  idx_t target_width = result_width - scale_difference;
  if (source_width < target_width) {
    DecimalScaleInput<SOURCE, DEST> input(result, multiply_factor, parameters);
    // type will always fit: no need to check limit
    UnaryExecutor::GenericExecute<SOURCE, DEST, DecimalScaleUpOperator>(
      source, result, count, input);
    return true;
  } else {
    // type might not fit: check limit
    auto limit =
      UnsafeNumericCast<SOURCE>(POWERS_SOURCE::POWERS_OF_TEN[target_width]);
    DecimalScaleInput<SOURCE, DEST> input(
      result, limit, multiply_factor, parameters, source_width, source_scale);
    UnaryExecutor::GenericExecute<SOURCE, DEST, DecimalScaleUpCheckOperator>(
      source, result, count, input, parameters.error_message);
    return input.vector_cast_data.all_converted;
  }
}

struct DecimalScaleDownOperator {
  template<typename INPUT_TYPE>
  static INPUT_TYPE RoundingNumerator(INPUT_TYPE input,
                                      DecimalScaleInput<INPUT_TYPE>& data) {
    return input < 0 ? input - data.half_factor : input + data.half_factor;
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               DecimalScaleInput<INPUT_TYPE>& data) {
    return Cast::Operation<INPUT_TYPE, RESULT_TYPE>(
      RoundingNumerator(input, data) / data.factor);
  }

  template<irs::casts::Integer INPUT_TYPE, irs::casts::Integer RESULT_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    DecimalScaleInput<INPUT_TYPE>& data) {
    return irs::casts::DivideRows(input, count, data.factor,
                                  NumericLimits<int64_t>::Maximum(), result);
  }
};

struct DecimalScaleDownCheckOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               DecimalScaleInput<INPUT_TYPE>& data) {
    const auto numerator =
      DecimalScaleDownOperator::RoundingNumerator(input, data);
    if (numerator >= data.limit || numerator <= -data.limit) {
      return DecimalScaleOutOfRange<RESULT_TYPE>(input, mask, idx, data);
    }
    return Cast::Operation<INPUT_TYPE, RESULT_TYPE>(numerator / data.factor);
  }

  template<irs::casts::Integer INPUT_TYPE, irs::casts::Integer RESULT_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    DecimalScaleInput<INPUT_TYPE>& data) {
    return irs::casts::DivideRows(input, count, data.factor, data.limit,
                                  result);
  }
};

template<typename SOURCE, typename DEST, typename POWERS_SOURCE>
static bool TemplatedDecimalScaleDown(Vector& source, Vector& result,
                                      idx_t count, CastParameters& parameters) {
  auto source_scale = DecimalType::GetScale(source.GetType());
  auto source_width = DecimalType::GetWidth(source.GetType());
  auto result_scale = DecimalType::GetScale(result.GetType());
  auto result_width = DecimalType::GetWidth(result.GetType());
  D_ASSERT(result_scale < source_scale);
  idx_t scale_difference = source_scale - result_scale;
  idx_t target_width = result_width + scale_difference;
  auto divide_factor =
    UnsafeNumericCast<SOURCE>(POWERS_SOURCE::POWERS_OF_TEN[scale_difference]);
  auto half_factor = UnsafeNumericCast<SOURCE>(divide_factor / 2);
  if constexpr (sizeof(DEST) <= sizeof(SOURCE)) {
    if (source_width >= target_width) {
      // type might not fit: check limit
      auto limit =
        UnsafeNumericCast<SOURCE>(POWERS_SOURCE::POWERS_OF_TEN[target_width]);
      DecimalScaleInput<SOURCE> input(result, limit, divide_factor, parameters,
                                      source_width, source_scale);
      input.half_factor = half_factor;
      UnaryExecutor::GenericExecute<SOURCE, DEST,
                                    DecimalScaleDownCheckOperator>(
        source, result, count, input, parameters.error_message);
      return input.vector_cast_data.all_converted;
    }
  }
  D_ASSERT(source_width < target_width);
  DecimalScaleInput<SOURCE> input(result, divide_factor, parameters);
  input.half_factor = half_factor;
  // type will always fit: no need to check limit
  UnaryExecutor::GenericExecute<SOURCE, DEST, DecimalScaleDownOperator>(
    source, result, count, input);
  return true;
}

template<typename SOURCE, typename POWERS_SOURCE>
static bool DecimalDecimalCastSwitch(Vector& source, Vector& result,
                                     idx_t count, CastParameters& parameters) {
  auto source_scale = DecimalType::GetScale(source.GetType());
  auto result_scale = DecimalType::GetScale(result.GetType());
  source.GetType().Verify();
  result.GetType().Verify();

  // we need to either multiply or divide by the difference in scales
  if (result_scale >= source_scale) {
    // multiply
    switch (result.GetType().InternalType()) {
      case PhysicalType::INT16:
        return TemplatedDecimalScaleUp<SOURCE, int16_t, POWERS_SOURCE,
                                       NumericHelper>(source, result, count,
                                                      parameters);
      case PhysicalType::INT32:
        return TemplatedDecimalScaleUp<SOURCE, int32_t, POWERS_SOURCE,
                                       NumericHelper>(source, result, count,
                                                      parameters);
      case PhysicalType::INT64:
        return TemplatedDecimalScaleUp<SOURCE, int64_t, POWERS_SOURCE,
                                       NumericHelper>(source, result, count,
                                                      parameters);
      case PhysicalType::INT128:
        return TemplatedDecimalScaleUp<SOURCE, hugeint_t, POWERS_SOURCE,
                                       Hugeint>(source, result, count,
                                                parameters);
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unimplemented internal type for decimal"));
    }
  } else {
    // divide
    switch (result.GetType().InternalType()) {
      case PhysicalType::INT16:
        return TemplatedDecimalScaleDown<SOURCE, int16_t, POWERS_SOURCE>(
          source, result, count, parameters);
      case PhysicalType::INT32:
        return TemplatedDecimalScaleDown<SOURCE, int32_t, POWERS_SOURCE>(
          source, result, count, parameters);
      case PhysicalType::INT64:
        return TemplatedDecimalScaleDown<SOURCE, int64_t, POWERS_SOURCE>(
          source, result, count, parameters);
      case PhysicalType::INT128:
        return TemplatedDecimalScaleDown<SOURCE, hugeint_t, POWERS_SOURCE>(
          source, result, count, parameters);
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unimplemented internal type for decimal"));
    }
  }
}

struct DecimalStringCastInput {
  DecimalStringCastInput(Vector& result_p, uint8_t width_p, uint8_t scale_p)
    : heap(StringVector::GetStringHeap(result_p)),
      width(width_p),
      scale(scale_p) {}

  StringHeap& heap;
  uint8_t width;
  uint8_t scale;
};

struct StringCastFromDecimalOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               DecimalStringCastInput& data) {
    return StringCastFromDecimal::Operation<INPUT_TYPE>(input, data.width,
                                                        data.scale, data.heap);
  }
};

template<typename SRC>
static bool DecimalToStringCast(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters) {
  auto& source_type = source.GetType();
  auto width = DecimalType::GetWidth(source_type);
  auto scale = DecimalType::GetScale(source_type);
  DecimalStringCastInput input(result, width, scale);

  UnaryExecutor::GenericExecute<SRC, string_t, StringCastFromDecimalOperator>(
    source, result, count, input);
  return true;
}

BoundCastInfo DefaultCasts::DecimalCastSwitch(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target) {
  // now switch on the result type
  switch (target.id()) {
    case LogicalTypeId::BOOLEAN:
      return FromDecimalCast<bool>;
    case LogicalTypeId::TINYINT:
      return FromDecimalCast<int8_t>;
    case LogicalTypeId::SMALLINT:
      return FromDecimalCast<int16_t>;
    case LogicalTypeId::INTEGER:
      return FromDecimalCast<int32_t>;
    case LogicalTypeId::BIGINT:
      return FromDecimalCast<int64_t>;
    case LogicalTypeId::UTINYINT:
      return FromDecimalCast<uint8_t>;
    case LogicalTypeId::USMALLINT:
      return FromDecimalCast<uint16_t>;
    case LogicalTypeId::UINTEGER:
      return FromDecimalCast<uint32_t>;
    case LogicalTypeId::UBIGINT:
      return FromDecimalCast<uint64_t>;
    case LogicalTypeId::HUGEINT:
      return FromDecimalCast<hugeint_t>;
    case LogicalTypeId::UHUGEINT:
      return FromDecimalCast<uhugeint_t>;
    case LogicalTypeId::BIGNUM:
      return Bignum::NumericToBignumCastSwitch(source);
    case LogicalTypeId::DECIMAL: {
      // decimal to decimal cast
      // first we need to figure out the source and target internal types
      switch (source.InternalType()) {
        case PhysicalType::INT16:
          return DecimalDecimalCastSwitch<int16_t, NumericHelper>;
        case PhysicalType::INT32:
          return DecimalDecimalCastSwitch<int32_t, NumericHelper>;
        case PhysicalType::INT64:
          return DecimalDecimalCastSwitch<int64_t, NumericHelper>;
        case PhysicalType::INT128:
          return DecimalDecimalCastSwitch<hugeint_t, Hugeint>;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("Unimplemented internal type for decimal in "
                                  "decimal_decimal cast"));
      }
    }
    case LogicalTypeId::FLOAT:
      return FromDecimalCast<float>;
    case LogicalTypeId::DOUBLE:
      return FromDecimalCast<double>;
    case LogicalTypeId::VARCHAR: {
      switch (source.InternalType()) {
        case PhysicalType::INT16:
          return DecimalToStringCast<int16_t>;
        case PhysicalType::INT32:
          return DecimalToStringCast<int32_t>;
        case PhysicalType::INT64:
          return DecimalToStringCast<int64_t>;
        case PhysicalType::INT128:
          return DecimalToStringCast<hugeint_t>;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Unimplemented internal decimal type"));
      }
    }
    default:
      return DefaultCasts::TryVectorNullCast;
  }
}

}  // namespace duckdb
