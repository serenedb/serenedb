#include "iresearch/core_functions/scalar/date_functions.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/function/to_interval.hpp"

namespace duckdb {

template <>
bool TryMultiplyOperator::Operation(double left, int64_t right, int64_t &result) {
	return TryCast::Operation<double, int64_t>(left * double(right), result);
}

namespace {

struct ToMillenniaOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		int32_t iinput;
		interval_t result;
		result.days = 0;
		result.micros = 0;
		if (!TryCast::Operation<TA, int32_t>(input, iinput) ||
		    !TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(iinput, Interval::MONTHS_PER_MILLENIUM,
		                                                               result.months)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Interval value ", NumericHelper::ToString(input), " millennia out of range"));
		}
		return result;
	}
};

struct ToCenturiesOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		int32_t iinput;
		interval_t result;
		result.days = 0;
		result.micros = 0;
		if (!TryCast::Operation<TA, int32_t>(input, iinput) ||
		    !TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(iinput, Interval::MONTHS_PER_CENTURY,
		                                                               result.months)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Interval value ", NumericHelper::ToString(input), " centuries out of range"));
		}
		return result;
	}
};

struct ToDecadesOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		int32_t iinput;
		interval_t result;
		result.days = 0;
		result.micros = 0;
		if (!TryCast::Operation<TA, int32_t>(input, iinput) ||
		    !TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(iinput, Interval::MONTHS_PER_DECADE,
		                                                               result.months)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Interval value ", NumericHelper::ToString(input), " decades out of range"));
		}
		return result;
	}
};

struct ToYearsOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		int32_t iinput;
		interval_t result;
		result.days = 0;
		result.micros = 0;
		if (!TryCast::Operation<TA, int32_t>(input, iinput) ||
		    !TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(iinput, Interval::MONTHS_PER_YEAR,
		                                                               result.months)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Interval value ", input, " years out of range"));
		}
		return result;
	}
};

struct ToQuartersOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		int32_t iinput;
		interval_t result;
		if (!TryCast::Operation<TA, int32_t>(input, iinput) ||
		    !TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(iinput, Interval::MONTHS_PER_QUARTER,
		                                                               result.months)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Interval value ", input, " quarters out of range"));
		}
		result.days = 0;
		result.micros = 0;
		return result;
	}
};

struct ToMonthsOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		interval_t result;
		if (!TryCast::Operation<TA, int32_t>(input, result.months)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Interval value ", input, " months out of range"));
		}
		result.days = 0;
		result.micros = 0;
		return result;
	}
};

struct ToWeeksOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		int32_t iinput;
		interval_t result;
		result.months = 0;
		if (!TryCast::Operation<TA, int32_t>(input, iinput) ||
		    !TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(iinput, Interval::DAYS_PER_WEEK, result.days)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Interval value ", input, " weeks out of range"));
		}
		result.micros = 0;
		return result;
	}
};

struct ToDaysOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		interval_t result;
		result.months = 0;
		if (!TryCast::Operation<TA, int32_t>(input, result.days)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			                ERR_MSG("Interval value ", input, " days out of range"));
		}
		result.micros = 0;
		return result;
	}
};

struct ToHoursOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		interval_t result;
		result.months = 0;
		result.days = 0;
		if (!TryMultiplyOperator::Operation<TA, int64_t, int64_t>(input, Interval::MICROS_PER_HOUR, result.micros)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERVAL_FIELD_OVERFLOW),
			                ERR_MSG("Interval value ", NumericHelper::ToString(input), " hours out of range"));
		}
		return result;
	}
};

struct ToMinutesOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		interval_t result;
		result.months = 0;
		result.days = 0;
		if (!TryMultiplyOperator::Operation<TA, int64_t, int64_t>(input, Interval::MICROS_PER_MINUTE, result.micros)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERVAL_FIELD_OVERFLOW),
			                ERR_MSG("Interval value ", NumericHelper::ToString(input), " minutes out of range"));
		}
		return result;
	}
};

struct ToMilliSecondsOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		interval_t result;
		result.months = 0;
		result.days = 0;
		if (!TryMultiplyOperator::Operation<TA, int64_t, int64_t>(input, Interval::MICROS_PER_MSEC, result.micros)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERVAL_FIELD_OVERFLOW),
			                ERR_MSG("Interval value ", NumericHelper::ToString(input), " milliseconds out of range"));
		}
		return result;
	}
};

struct ToMicroSecondsOperator {
	template <class TA, class TR>
	static inline TR Operation(TA input) {
		interval_t result;
		result.months = 0;
		result.days = 0;
		result.micros = input;
		return result;
	}
};

template <typename OP>
ScalarFunctionSet GetIntegerIntervalFunctions() {
	ScalarFunctionSet function_set;
	ScalarFunction int32_fun({}, LogicalType::INTERVAL, ScalarFunction::UnaryFunction<int32_t, interval_t, OP>);
	int32_fun.GetSignature().AddParameter("integer", LogicalType::INTEGER);
	function_set.AddFunction(int32_fun);
	ScalarFunction int64_fun({}, LogicalType::INTERVAL, ScalarFunction::UnaryFunction<int64_t, interval_t, OP>);
	int64_fun.GetSignature().AddParameter("integer", LogicalType::BIGINT);
	function_set.AddFunction(int64_fun);
	function_set.SetFallible();
	return function_set;
}

} // namespace

ScalarFunctionSet ToMillenniaFun::GetFunctions() {
	return GetIntegerIntervalFunctions<ToMillenniaOperator>();
}

ScalarFunctionSet ToCenturiesFun::GetFunctions() {
	return GetIntegerIntervalFunctions<ToCenturiesOperator>();
}

ScalarFunctionSet ToDecadesFun::GetFunctions() {
	return GetIntegerIntervalFunctions<ToDecadesOperator>();
}

ScalarFunctionSet ToYearsFun::GetFunctions() {
	return GetIntegerIntervalFunctions<ToYearsOperator>();
}

ScalarFunctionSet ToQuartersFun::GetFunctions() {
	return GetIntegerIntervalFunctions<ToQuartersOperator>();
}

ScalarFunctionSet ToMonthsFun::GetFunctions() {
	return GetIntegerIntervalFunctions<ToMonthsOperator>();
}

ScalarFunctionSet ToWeeksFun::GetFunctions() {
	return GetIntegerIntervalFunctions<ToWeeksOperator>();
}

ScalarFunctionSet ToDaysFun::GetFunctions() {
	return GetIntegerIntervalFunctions<ToDaysOperator>();
}

ScalarFunction ToHoursFun::GetFunction() {
	ScalarFunction function({}, LogicalType::INTERVAL,
	                        ScalarFunction::UnaryFunction<int64_t, interval_t, ToHoursOperator>);
	function.GetSignature().AddParameter("integer", LogicalType::BIGINT);
	function.SetFallible();
	return function;
}

ScalarFunction ToMinutesFun::GetFunction() {
	ScalarFunction function({}, LogicalType::INTERVAL,
	                        ScalarFunction::UnaryFunction<int64_t, interval_t, ToMinutesOperator>);
	function.GetSignature().AddParameter("integer", LogicalType::BIGINT);
	function.SetFallible();
	return function;
}

ScalarFunction ToSecondsFun::GetFunction() {
	ScalarFunction function({}, LogicalType::INTERVAL,
	                        ScalarFunction::UnaryFunction<double, interval_t, ToSecondsOperator>);
	function.GetSignature().AddParameter("double", LogicalType::DOUBLE);
	function.SetFallible();
	return function;
}

ScalarFunction ToMillisecondsFun::GetFunction() {
	ScalarFunction function({}, LogicalType::INTERVAL,
	                        ScalarFunction::UnaryFunction<double, interval_t, ToMilliSecondsOperator>);
	function.GetSignature().AddParameter("double", LogicalType::DOUBLE);
	function.SetFallible();
	return function;
}

ScalarFunction ToMicrosecondsFun::GetFunction() {
	ScalarFunction function({}, LogicalType::INTERVAL,
	                        ScalarFunction::UnaryFunction<int64_t, interval_t, ToMicroSecondsOperator>);
	function.GetSignature().AddParameter("integer", LogicalType::BIGINT);
	function.SetFallible();
	return function;
}

} // namespace duckdb
