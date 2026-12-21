#pragma once

#include "iresearch/common/limits.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

struct NegateOperator {
	template <class T>
	static bool CanNegate(T input) {
		using Limits = NumericLimits<T>;
		if (!Limits::IsSigned()) {
			return input == T(0);
		}
		return Limits::Minimum() != input;
	}

	template <class TA, class TR>
	static inline TR Operation(TA input) {
		if (!CanNegate<TA>(input)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE), ERR_MSG("Overflow in negation of numeric value!"));
		}
		return static_cast<TR>(-static_cast<TR>(input));
	}
};

// Specialization for floating point (always negatable)
template <>
inline bool NegateOperator::CanNegate(float input) {
	return true;
}
template <>
inline bool NegateOperator::CanNegate(double input) {
	return true;
}

} // namespace duckdb
