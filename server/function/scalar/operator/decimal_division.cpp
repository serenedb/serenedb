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

#include <cstdlib>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/operator/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Bind data
//===--------------------------------------------------------------------===//

struct DecimalDivBindData : public FunctionData {
  // scale_exp = s2 + result_scale - s1
  // >= 0: scale numerator up:   result_int = (a_int * 10^scale_exp) / b_int
  // <  0: scale divisor up:     result_int =  a_int / (b_int * 10^|scale_exp|)
  int32_t scale_exp;

  explicit DecimalDivBindData(int32_t scale_exp_p) : scale_exp(scale_exp_p) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<DecimalDivBindData>(scale_exp);
  }

  bool Equals(const FunctionData& other) const override {
    return scale_exp == downCast<DecimalDivBindData>(other).scale_exp;
  }
};

//===--------------------------------------------------------------------===//
// Execute functions
//
// COMPUTE_TYPE controls intermediate arithmetic:
//   int64_t   -- when input_max_width + |scale_exp| < CACHED_POWERS_OF_TEN
//   (product fits in int64_t) hugeint_t -- otherwise
//===--------------------------------------------------------------------===//

template<typename INPUT_TYPE, typename RESULT_TYPE, typename COMPUTE_TYPE>
static void DecimalDivExecute(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  auto& bind_data = downCast<DecimalDivBindData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());

  bool scale_divisor = bind_data.scale_exp < 0;
  uint8_t abs_exp = UnsafeNumericCast<uint8_t>(std::abs(bind_data.scale_exp));

  COMPUTE_TYPE scale_factor;
  if constexpr (std::is_same_v<COMPUTE_TYPE, int64_t>) {
    scale_factor = NumericHelper::POWERS_OF_TEN[abs_exp];
  } else {
    scale_factor = Hugeint::POWERS_OF_TEN[abs_exp];
  }
  auto result_width = DecimalType::GetWidth(result.GetType());

  BinaryExecutor::Execute<INPUT_TYPE, INPUT_TYPE, RESULT_TYPE>(
    args.data[0], args.data[1], result, args.size(),
    [&](INPUT_TYPE a, INPUT_TYPE b) -> RESULT_TYPE {
      if (b == INPUT_TYPE(0)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("decimal_division: division by zero"));
      }

      COMPUTE_TYPE numerator, divisor;
      if (scale_divisor) {
        numerator = COMPUTE_TYPE(a);
        if constexpr (std::is_same_v<COMPUTE_TYPE, int64_t>) {
          divisor = COMPUTE_TYPE(b) * scale_factor;
        } else {
          if (!Hugeint::TryMultiply(hugeint_t(b), scale_factor, divisor)) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
              ERR_MSG(
                "decimal_division: scaled divisor overflowed DECIMAL range"));
          }
        }
      } else {
        numerator = COMPUTE_TYPE(a) * scale_factor;
        divisor = COMPUTE_TYPE(b);
      }

      bool negative;
      COMPUTE_TYPE abs_num, abs_div;
      if constexpr (std::is_same_v<COMPUTE_TYPE, int64_t>) {
        negative = (numerator < 0) != (divisor < 0);
        abs_num = numerator < 0 ? -numerator : numerator;
        abs_div = divisor < 0 ? -divisor : divisor;
      } else {
        negative = (numerator.upper < 0) != (divisor.upper < 0);
        abs_num = numerator.upper < 0 ? -numerator : numerator;
        abs_div = divisor.upper < 0 ? -divisor : divisor;
      }

      COMPUTE_TYPE q, remainder;
      if constexpr (std::is_same_v<COMPUTE_TYPE, int64_t>) {
        q = abs_num / abs_div;
        remainder = abs_num % abs_div;
      } else {
        if (abs_div.upper == 0 &&
            abs_div.lower <= uint64_t(std::numeric_limits<int64_t>::max())) {
          uint64_t r64;
          q = Hugeint::DivModPositive(abs_num, abs_div.lower, r64);
          remainder = hugeint_t(int64_t(r64));
        } else {
          q = Hugeint::DivMod(abs_num, abs_div, remainder);
        }
      }

      auto distance_to_next = abs_div - remainder;
      bool quotient_is_odd;
      if constexpr (std::is_same_v<COMPUTE_TYPE, int64_t>) {
        quotient_is_odd = q % 2 != 0;
      } else {
        quotient_is_odd = q.lower % 2 != 0;
      }
      if (remainder > distance_to_next ||
          (remainder == distance_to_next && quotient_is_odd)) {
        if constexpr (std::is_same_v<COMPUTE_TYPE, int64_t>) {
          q++;
        } else if (!Hugeint::TryAddInPlace(q, hugeint_t(1))) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
            ERR_MSG("decimal_division: result out of range for result type"));
        }
      }

      bool result_out_of_range;
      if constexpr (std::is_same_v<COMPUTE_TYPE, int64_t>) {
        result_out_of_range = q >= NumericHelper::POWERS_OF_TEN[result_width];
      } else {
        result_out_of_range = q >= Hugeint::POWERS_OF_TEN[result_width];
      }
      if (result_out_of_range) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
          ERR_MSG("decimal_division: result out of range for result type"));
      }

      COMPUTE_TYPE final_val = negative ? -q : q;
      RESULT_TYPE out;
      if constexpr (std::is_same_v<COMPUTE_TYPE, int64_t>) {
        if (!TryCast::Operation<int64_t, RESULT_TYPE>(final_val, out)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
            ERR_MSG("decimal_division: result out of range for result type"));
        }
      } else {
        if (!Hugeint::TryCast(final_val, out)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
            ERR_MSG("decimal_division: result out of range for result type"));
        }
      }
      return out;
    });
}

template<typename INPUT_TYPE, typename COMPUTE_TYPE>
static scalar_function_t GetDecimalDivExecuteFunction(
  PhysicalType result_physical) {
  switch (result_physical) {
    case PhysicalType::INT16:
      return DecimalDivExecute<INPUT_TYPE, int16_t, COMPUTE_TYPE>;
    case PhysicalType::INT32:
      return DecimalDivExecute<INPUT_TYPE, int32_t, COMPUTE_TYPE>;
    case PhysicalType::INT64:
      return DecimalDivExecute<INPUT_TYPE, int64_t, COMPUTE_TYPE>;
    default:
      return DecimalDivExecute<INPUT_TYPE, hugeint_t, COMPUTE_TYPE>;
  }
}

//===--------------------------------------------------------------------===//
// Bind function
//===--------------------------------------------------------------------===//

// Result width and scale for e1 / e2 (SQL Server semantics):
//   result_scale = max(6, s1 + p2 + 1)
//   result_width = p1 - s1 + s2 + result_scale
// Both are capped at Decimal::MAX_WIDTH_DECIMAL (38).
static std::unique_ptr<FunctionData> DecimalDivisionBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  uint8_t p1, s1, p2, s2;
  if (!arguments[0]->GetReturnType().GetDecimalProperties(p1, s1) ||
      !arguments[1]->GetReturnType().GetDecimalProperties(p2, s2)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("decimal_division: both arguments must be DECIMAL"));
  }

  uint8_t result_scale;
  if (arguments.size() == 3) {
    auto scale_val = input.GetNonNullConstant(2);
    auto scale_i = scale_val.GetValue<int32_t>();
    if (scale_i < 0 || scale_i > Decimal::MAX_WIDTH_DECIMAL) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("decimal_division: scale must be between 0 and ",
                              Decimal::MAX_WIDTH_DECIMAL, ", got ", scale_i));
    }
    result_scale = UnsafeNumericCast<uint8_t>(scale_i);
  } else {
    result_scale = std::max<uint8_t>(6, s1 + p2 + 1);
  }
  // result_width uses signed arithmetic to catch underflow before casting.
  auto result_width_i = p1 - s1 + s2 + result_scale;
  if (result_width_i < 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("decimal_division: scale ", result_scale,
              " produces a zero-width result for these input types"));
  }
  uint8_t result_width = UnsafeNumericCast<uint8_t>(result_width_i);

  if (result_scale > Decimal::MAX_WIDTH_DECIMAL) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG(
        "Needed scale ", result_scale,
        " to accurately represent the division result, but this is out of "
        "range of the DECIMAL type. Max scale is ",
        Decimal::MAX_WIDTH_DECIMAL,
        "; could not perform an accurate division. Either add a cast to "
        "DOUBLE, or add an explicit cast to a decimal with a lower scale."));
  }
  if (result_width > Decimal::MAX_WIDTH_DECIMAL) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG(
        "Needed width ", result_width,
        " to accurately represent the division result, but this is out of "
        "range of the DECIMAL type. Max width is ",
        Decimal::MAX_WIDTH_DECIMAL,
        "; could not perform an accurate division. Either add a cast to "
        "DOUBLE, or add an explicit cast to a decimal with a lower scale."));
  }

  PhysicalType result_physical;
  if (result_width <= Decimal::MAX_WIDTH_INT16) {
    result_physical = PhysicalType::INT16;
  } else if (result_width <= Decimal::MAX_WIDTH_INT32) {
    result_physical = PhysicalType::INT32;
  } else if (result_width <= Decimal::MAX_WIDTH_INT64) {
    result_physical = PhysicalType::INT64;
  } else {
    result_physical = PhysicalType::INT128;
  }

  bound_function.SetReturnType(
    LogicalType::DECIMAL(result_width, result_scale));

  auto lhs_physical = arguments[0]->GetReturnType().InternalType();
  auto rhs_physical = arguments[1]->GetReturnType().InternalType();
  auto wider = std::max<PhysicalType>(lhs_physical, rhs_physical);

  int32_t scale_exp = s2 + result_scale - s1;
  int32_t abs_scale_exp = scale_exp < 0 ? -scale_exp : scale_exp;

  uint8_t input_max_width;
  switch (wider) {
    case PhysicalType::INT16:
      input_max_width = Decimal::MAX_WIDTH_INT16;
      break;
    case PhysicalType::INT32:
      input_max_width = Decimal::MAX_WIDTH_INT32;
      break;
    case PhysicalType::INT64:
      input_max_width = Decimal::MAX_WIDTH_INT64;
      break;
    case PhysicalType::INT128:
      input_max_width = Decimal::MAX_WIDTH_DECIMAL;
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("decimal_division: unexpected physical type"));
  }

  // For same-tier inputs, preserve the original argument type so bind is
  // idempotent during plan deserialization (bind is re-called with the stored
  // argument types, and changing p changes the result-width formula). For
  // cross-tier inputs, promote the narrower argument to the wider physical
  // tier.
  bound_function.GetArguments()[0] =
    (lhs_physical != wider) ? LogicalType::DECIMAL(input_max_width, s1)
                            : arguments[0]->GetReturnType();
  bound_function.GetArguments()[1] =
    (rhs_physical != wider) ? LogicalType::DECIMAL(input_max_width, s2)
                            : arguments[1]->GetReturnType();

  switch (wider) {
    case PhysicalType::INT16:
      if (Decimal::MAX_WIDTH_INT16 + abs_scale_exp <
          NumericHelper::CACHED_POWERS_OF_TEN) {
        bound_function.SetFunctionCallback(
          GetDecimalDivExecuteFunction<int16_t, int64_t>(result_physical));
      } else {
        bound_function.SetFunctionCallback(
          GetDecimalDivExecuteFunction<int16_t, hugeint_t>(result_physical));
      }
      break;
    case PhysicalType::INT32:
      if (Decimal::MAX_WIDTH_INT32 + abs_scale_exp <
          NumericHelper::CACHED_POWERS_OF_TEN) {
        bound_function.SetFunctionCallback(
          GetDecimalDivExecuteFunction<int32_t, int64_t>(result_physical));
      } else {
        bound_function.SetFunctionCallback(
          GetDecimalDivExecuteFunction<int32_t, hugeint_t>(result_physical));
      }
      break;
    case PhysicalType::INT64:
      if (Decimal::MAX_WIDTH_INT64 + abs_scale_exp <
          NumericHelper::CACHED_POWERS_OF_TEN) {
        bound_function.SetFunctionCallback(
          GetDecimalDivExecuteFunction<int64_t, int64_t>(result_physical));
      } else {
        bound_function.SetFunctionCallback(
          GetDecimalDivExecuteFunction<int64_t, hugeint_t>(result_physical));
      }
      break;
    default:
      bound_function.SetFunctionCallback(
        GetDecimalDivExecuteFunction<hugeint_t, hugeint_t>(result_physical));
      break;
  }

  return std::make_unique<DecimalDivBindData>(scale_exp);
}

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//

ScalarFunctionSet DecimalDivisionFun::GetFunctions() {
  auto decimal_type = LogicalType(LogicalTypeId::DECIMAL);
  ScalarFunctionSet set("decimal_division");

  ScalarFunction two_arg({}, decimal_type,
                         DecimalDivExecute<hugeint_t, hugeint_t, hugeint_t>,
                         DecimalDivisionBind);
  two_arg.GetSignature()
    .AddParameter("x", decimal_type)
    .AddParameter("y", decimal_type);
  two_arg.SetFallible();
  set.AddFunction(two_arg);

  ScalarFunction three_arg({}, decimal_type,
                           DecimalDivExecute<hugeint_t, hugeint_t, hugeint_t>,
                           DecimalDivisionBind);
  three_arg.GetSignature()
    .AddParameter("x", decimal_type)
    .AddParameter("y", decimal_type)
    .AddParameter("scale", LogicalType::INTEGER);
  three_arg.SetFallible();
  set.AddFunction(three_arg);

  return set;
}

}  // namespace duckdb
