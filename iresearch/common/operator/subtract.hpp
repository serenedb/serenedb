//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/operator/subtract.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/datetime.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/timestamp_base.hpp"
#include "iresearch/common/types/uhugeint.hpp"

namespace duckdb {

struct interval_t;
struct date_t;

struct SubtractOperator {
	template <class TA, class TB, class TR>
	static inline TR Operation(TA left, TB right) {
		return left - right;
	}
};

template <>
float SubtractOperator::Operation(float left, float right);
template <>
double SubtractOperator::Operation(double left, double right);
template <>
interval_t SubtractOperator::Operation(interval_t left, interval_t right);
template <>
int64_t SubtractOperator::Operation(date_t left, date_t right);
template <>
date_t SubtractOperator::Operation(date_t left, int32_t right);
template <>
timestamp_t SubtractOperator::Operation(date_t left, interval_t right);
template <>
timestamp_t SubtractOperator::Operation(timestamp_t left, interval_t right);
template <>
interval_t SubtractOperator::Operation(timestamp_t left, timestamp_t right);
template <>
int64_t SubtractOperator::Operation(timestamp_t left, timestamp_t right);

struct TrySubtractOperator {
	template <class TA, class TB, class TR>
	static inline bool Operation(TA left, TB right, TR &result) {
		static_assert(SAME_INTEGER_TYPE<TA, TB, TR>, "Unimplemented type for TrySubtractOperator");
		return !__builtin_sub_overflow(left, right, &result);
	}
};

template <>
inline bool TrySubtractOperator::Operation(hugeint_t left, hugeint_t right, hugeint_t &result) {
	result = left;
	return Hugeint::TrySubtractInPlace(result, right);
}

template <>
inline bool TrySubtractOperator::Operation(uhugeint_t left, uhugeint_t right, uhugeint_t &result) {
	result = left;
	return Uhugeint::TrySubtractInPlace(result, right);
}

struct SubtractOperatorOverflowCheck {
	template <class TA, class TB, class TR>
	static inline TR Operation(TA left, TB right) {
		TR result;
		if (!TrySubtractOperator::Operation(left, right, result)) {
			ThrowOverflow(left, right);
		}
		return result;
	}

	template <class TA, class TB>
	[[noreturn, gnu::noinline]] static void ThrowOverflow(TA left, TB right) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
		                ERR_MSG("Overflow in subtraction of ", magic_enum::enum_name(GetTypeId<TA>()), " (",
		                        NumericHelper::ToString(left), " - ", NumericHelper::ToString(right), ")!"));
	}
};

struct TryDecimalSubtract {
	template <class TA, class TB, class TR>
	static inline bool Operation(TA left, TB right, TR &result) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unimplemented type for TryDecimalSubtract"));
	}
};

template <>
bool TryDecimalSubtract::Operation(int16_t left, int16_t right, int16_t &result);
template <>
bool TryDecimalSubtract::Operation(int32_t left, int32_t right, int32_t &result);
template <>
bool TryDecimalSubtract::Operation(int64_t left, int64_t right, int64_t &result);
template <>
bool TryDecimalSubtract::Operation(hugeint_t left, hugeint_t right, hugeint_t &result);

struct DecimalSubtractOverflowCheck {
	template <class TA, class TB, class TR>
	static inline TR Operation(TA left, TB right) {
		TR result;
		if (!TryDecimalSubtract::Operation<TA, TB, TR>(left, right, result)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Overflow in subtract of DECIMAL(18) (", NumericHelper::ToString(left), " - ",
			                        NumericHelper::ToString(right),
			                        "). You might want to add an explicit cast to a bigger decimal."));
		}
		return result;
	}
};

template <>
hugeint_t DecimalSubtractOverflowCheck::Operation(hugeint_t left, hugeint_t right);

template <>
inline bool TrySubtractOperator::Operation(timestamp_t left, timestamp_t right, int64_t &result) {
	return TrySubtractOperator::Operation(left.value, right.value, result);
}

struct SubtractTimeOperator {
	template <class TA, class TB, class TR>
	static TR Operation(TA left, TB right);
};

template <>
dtime_t SubtractTimeOperator::Operation(dtime_t left, interval_t right);

template <>
dtime_tz_t SubtractTimeOperator::Operation(dtime_tz_t left, interval_t right);

} // namespace duckdb
