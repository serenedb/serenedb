#include "iresearch/core_functions/scalar/date_functions.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/vector_operations/ternary_executor.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"

#include <absl/strings/ascii.h>
#include <magic_enum/magic_enum.hpp>

namespace duckdb {
namespace {

constexpr int64_t MonthsPerPart(DatePartSpecifier part) {
	switch (part) {
	case DatePartSpecifier::MONTH:
		return 1;
	case DatePartSpecifier::QUARTER:
		return Interval::MONTHS_PER_QUARTER;
	case DatePartSpecifier::YEAR:
	case DatePartSpecifier::ISOYEAR:
		return Interval::MONTHS_PER_YEAR;
	case DatePartSpecifier::DECADE:
		return Interval::MONTHS_PER_DECADE;
	case DatePartSpecifier::CENTURY:
		return Interval::MONTHS_PER_CENTURY;
	case DatePartSpecifier::MILLENNIUM:
		return Interval::MONTHS_PER_MILLENIUM;
	default:
		return 0;
	}
}

constexpr int64_t MicrosPerPart(DatePartSpecifier part) {
	switch (part) {
	case DatePartSpecifier::MICROSECONDS:
		return 1;
	case DatePartSpecifier::MILLISECONDS:
		return Interval::MICROS_PER_MSEC;
	case DatePartSpecifier::SECOND:
	case DatePartSpecifier::EPOCH:
		return Interval::MICROS_PER_SEC;
	case DatePartSpecifier::MINUTE:
		return Interval::MICROS_PER_MINUTE;
	case DatePartSpecifier::HOUR:
		return Interval::MICROS_PER_HOUR;
	case DatePartSpecifier::DAY:
	case DatePartSpecifier::DOW:
	case DatePartSpecifier::ISODOW:
	case DatePartSpecifier::DOY:
	case DatePartSpecifier::JULIAN_DAY:
		return Interval::MICROS_PER_DAY;
	case DatePartSpecifier::WEEK:
	case DatePartSpecifier::YEARWEEK:
		return Interval::MICROS_PER_WEEK;
	default:
		return 0;
	}
}

int64_t Subtract(int64_t end, int64_t start) {
	return SubtractOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(end, start);
}

int64_t MonthNumber(date_t date) {
	int32_t year, month, day;
	Date::Convert(date, year, month, day);
	return year * Interval::MONTHS_PER_YEAR + month - 1;
}

int64_t MonthNumber(timestamp_t timestamp) {
	return MonthNumber(Timestamp::GetDate(timestamp));
}

// This function is an implementation of the "period-crossing" date difference function from T-SQL
// https://docs.microsoft.com/en-us/sql/t-sql/functions/datediff-transact-sql?view=sql-server-ver15
struct DateDiff {
	static constexpr auto NAME = "DATEDIFF";

	template <DatePartSpecifier PART>
	static int64_t Count(date_t start, date_t end) {
		constexpr auto months = MonthsPerPart(PART);
		constexpr auto micros = MicrosPerPart(PART);
		if constexpr (PART == DatePartSpecifier::ISOYEAR) {
			return Date::ExtractISOYearNumber(end) - Date::ExtractISOYearNumber(start);
		} else if constexpr (months >= Interval::MONTHS_PER_YEAR) {
			constexpr auto years = months / Interval::MONTHS_PER_YEAR;
			return Date::ExtractYear(end) / years - Date::ExtractYear(start) / years;
		} else if constexpr (months > 0) {
			return MonthNumber(end) / months - MonthNumber(start) / months;
		} else if constexpr (micros >= Interval::MICROS_PER_SEC) {
			const auto days = int64_t(end.days) - int64_t(start.days);
			if constexpr (PART == DatePartSpecifier::WEEK) {
				//	Weeks do not count Monday crossings, just distance
				return days / Interval::DAYS_PER_WEEK;
			} else {
				return days * (Interval::MICROS_PER_DAY / micros);
			}
		} else {
			return Subtract(Date::EpochMicroseconds(end) / micros, Date::EpochMicroseconds(start) / micros);
		}
	}

	template <DatePartSpecifier PART>
	static int64_t Count(timestamp_t start, timestamp_t end) {
		constexpr auto micros = MicrosPerPart(PART);
		if constexpr (PART == DatePartSpecifier::MICROSECONDS) {
			return Subtract(end.value, start.value);
		} else if constexpr (micros > 0 && micros < Interval::MICROS_PER_DAY) {
			return Truncate(end.value, micros) - Truncate(start.value, micros);
		} else {
			return Count<PART>(Timestamp::GetDate(start), Timestamp::GetDate(end));
		}
	}

	template <DatePartSpecifier PART>
	static int64_t Count(dtime_t start, dtime_t end) {
		constexpr auto micros = MicrosPerPart(PART);
		return end.value / micros - start.value / micros;
	}

private:
	//	We need to truncate down, not towards 0
	static int64_t Truncate(int64_t value, int64_t units) {
		return (value + (value < 0)) / units - (value < 0);
	}
};

struct DateSub {
	static constexpr auto NAME = "DATESUB";

	template <DatePartSpecifier PART>
	static int64_t Count(timestamp_t start, timestamp_t end) {
		if constexpr (MonthsPerPart(PART) > 0) {
			return CompleteMonths(start, end) / MonthsPerPart(PART);
		} else {
			return Subtract(end.value, start.value) / MicrosPerPart(PART);
		}
	}

	template <DatePartSpecifier PART>
	static int64_t Count(date_t start, date_t end) {
		return Count<PART>(Timestamp::FromDatetime(start, dtime_t(0)), Timestamp::FromDatetime(end, dtime_t(0)));
	}

	template <DatePartSpecifier PART>
	static int64_t Count(dtime_t start, dtime_t end) {
		return (end.value - start.value) / MicrosPerPart(PART);
	}

private:
	static int64_t CompleteMonths(timestamp_t start_ts, timestamp_t end_ts) {
		if (start_ts > end_ts) {
			return -CompleteMonths(end_ts, start_ts);
		}
		// The number of complete months depends on whether end_ts is on the last day of the month.
		date_t end_date;
		dtime_t end_time;
		Timestamp::Convert(end_ts, end_date, end_time);

		int32_t yyyy, mm, dd;
		Date::Convert(end_date, yyyy, mm, dd);
		const auto end_days = Date::MonthDays(yyyy, mm);
		if (end_days == dd) {
			// Now check whether the start day is after the end day
			date_t start_date;
			dtime_t start_time;
			Timestamp::Convert(start_ts, start_date, start_time);
			Date::Convert(start_date, yyyy, mm, dd);
			if (dd > end_days || (dd == end_days && start_time < end_time)) {
				// Move back to the same time on the last day of the (shorter) end month
				start_date = Date::FromDate(yyyy, mm, end_days);
				start_ts = Timestamp::FromDatetime(start_date, start_time);
			}
		}

		// Our interval difference will now give the correct result.
		// Note that PG gives different interval subtraction results,
		// so if we change this we will have to reimplement.
		return Interval::GetAge(end_ts, start_ts).months;
	}
};

template <typename Counter, DatePartSpecifier PART, typename T>
int64_t CountPart(T start, T end) {
	constexpr auto micros = MicrosPerPart(PART);
	if constexpr (std::is_same_v<T, dtime_t> && (micros == 0 || micros >= Interval::MICROS_PER_DAY)) {
		throw NotImplementedException("\"time\" units \"%s\" not recognized",
		                              absl::AsciiStrToLower(magic_enum::enum_name(PART)));
	} else {
		return Counter::template Count<PART>(start, end);
	}
}

template <typename Counter, typename Visitor>
auto VisitCountedPart(DatePartSpecifier part, Visitor &&visit) {
	using enum DatePartSpecifier;
	switch (part) {
	case YEAR:
		return visit(std::integral_constant<DatePartSpecifier, YEAR>());
	case MONTH:
		return visit(std::integral_constant<DatePartSpecifier, MONTH>());
	case DAY:
	case DOW:
	case ISODOW:
	case DOY:
	case JULIAN_DAY:
		return visit(std::integral_constant<DatePartSpecifier, DAY>());
	case DECADE:
		return visit(std::integral_constant<DatePartSpecifier, DECADE>());
	case CENTURY:
		return visit(std::integral_constant<DatePartSpecifier, CENTURY>());
	case MILLENNIUM:
		return visit(std::integral_constant<DatePartSpecifier, MILLENNIUM>());
	case QUARTER:
		return visit(std::integral_constant<DatePartSpecifier, QUARTER>());
	case WEEK:
	case YEARWEEK:
		return visit(std::integral_constant<DatePartSpecifier, WEEK>());
	case ISOYEAR:
		return visit(std::integral_constant<DatePartSpecifier, ISOYEAR>());
	case MICROSECONDS:
		return visit(std::integral_constant<DatePartSpecifier, MICROSECONDS>());
	case MILLISECONDS:
		return visit(std::integral_constant<DatePartSpecifier, MILLISECONDS>());
	case SECOND:
	case EPOCH:
		return visit(std::integral_constant<DatePartSpecifier, SECOND>());
	case MINUTE:
		return visit(std::integral_constant<DatePartSpecifier, MINUTE>());
	case HOUR:
		return visit(std::integral_constant<DatePartSpecifier, HOUR>());
	default:
		throw NotImplementedException("Specifier type not implemented for %s", Counter::NAME);
	}
}

template <typename Counter, typename T>
void CountPartsFunction(DataChunk &args, ExpressionState &, Vector &result) {
	D_ASSERT(args.ColumnCount() == 3);
	const auto &part_arg = args.data[0];
	const auto &start_arg = args.data[1];
	const auto &end_arg = args.data[2];

	if (part_arg.GetVectorType() != VectorType::CONSTANT_VECTOR) {
		TernaryExecutor::Execute<string_t, T, T, int64_t>(
		    part_arg, start_arg, end_arg, result, [](string_t name, T start, T end) -> std::optional<int64_t> {
			    if (!start.IsFinite() || !end.IsFinite()) {
				    return std::nullopt;
			    }
			    return VisitCountedPart<Counter>(GetDatePartSpecifier(name.AsView()), [&](auto part) {
				    return CountPart<Counter, decltype(part)::value>(start, end);
			    });
		    });
		return;
	}

	// Common case of constant part.
	if (ConstantVector::IsNull(part_arg)) {
		throw InternalException("%s called with constant NULL part", Counter::NAME);
	}
	const auto name = *ConstantVector::GetData<string_t>(part_arg);
	VisitCountedPart<Counter>(GetDatePartSpecifier(name.AsView()), [&](auto part) {
		BinaryExecutor::Execute<T, T, int64_t>(
		    start_arg, end_arg, result, [](T start, T end) -> std::optional<int64_t> {
			    if (!start.IsFinite() || !end.IsFinite()) {
				    return std::nullopt;
			    }
			    return CountPart<Counter, decltype(part)::value>(start, end);
		    });
	});
}

template <typename Function>
void SetDifferenceOrder(Function &function) {
	function.SetArgProperties(1, ArgProperties().NonIncreasing());
	function.SetArgProperties(2, ArgProperties().NonDecreasing());
}

template <typename T>
std::unique_ptr<BaseStatistics> CompleteMonthsStatistics(ClientContext &, FunctionStatisticsInput &input) {
	const auto &part = *input.expr.GetChildren()[0];
	const auto &starts = input.child_stats[1];
	const auto &ends = input.child_stats[2];
	if (part.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT || !NumericStats::HasMinMax(starts) ||
	    !NumericStats::HasMinMax(ends)) {
		return nullptr;
	}
	const auto first_start = NumericStats::GetMin<T>(starts);
	const auto last_start = NumericStats::GetMax<T>(starts);
	const auto first_end = NumericStats::GetMin<T>(ends);
	const auto last_end = NumericStats::GetMax<T>(ends);
	if (!first_start.IsFinite() || !last_start.IsFinite() || !first_end.IsFinite() || !last_end.IsFinite()) {
		return nullptr;
	}
	const auto fewest = MonthNumber(first_end) - MonthNumber(last_start);
	const auto most = MonthNumber(last_end) - MonthNumber(first_start);
	const auto months =
	    MonthsPerPart(GetDatePartSpecifier(StringValue::Get(part.Cast<BoundConstantExpression>().GetValue())));
	auto result = BaseStatistics::CreateUnknown(LogicalType::BIGINT);
	NumericStats::SetMin(result, Value::BIGINT((fewest - (fewest > 0)) / months));
	NumericStats::SetMax(result, Value::BIGINT((most + (most < 0)) / months));
	return result.ToUnique();
}

template <typename T>
std::unique_ptr<FunctionData> BindDateSub(BindScalarFunctionInput &input) {
	const auto name = input.TryGetConstant(0);
	DatePartSpecifier part;
	if (!name || name->IsNull() || !TryGetDatePartSpecifier(StringValue::Get(*name), part)) {
		return nullptr;
	}
	auto &function = input.GetBoundFunction();
	if (MicrosPerPart(part) > 0) {
		SetDifferenceOrder(function);
	} else if constexpr (!std::is_same_v<T, dtime_t>) {
		if (MonthsPerPart(part) > 0) {
			function.SetStatisticsCallback(CompleteMonthsStatistics<T>);
		}
	}
	return nullptr;
}

template <typename Counter, typename T>
ScalarFunction MakeCountFunction(const LogicalType &type) {
	ScalarFunction function({}, LogicalType::BIGINT, CountPartsFunction<Counter, T>);
	function.GetSignature()
	    .AddParameter("part", LogicalType::VARCHAR)
	    .AddParameter("startdate", type)
	    .AddParameter("enddate", type);
	if constexpr (std::is_same_v<Counter, DateSub>) {
		function.SetBindCallback(BindDateSub<T>);
	} else {
		SetDifferenceOrder(function);
	}
	return function;
}

template <typename Counter>
ScalarFunctionSet MakeCountFunctions(Identifier name) {
	ScalarFunctionSet functions(std::move(name));
	functions.AddFunction(MakeCountFunction<Counter, date_t>(LogicalType::DATE));
	functions.AddFunction(MakeCountFunction<Counter, timestamp_t>(LogicalType::TIMESTAMP));
	functions.AddFunction(MakeCountFunction<Counter, dtime_t>(LogicalType::TIME));
	// throws for unsupported date parts, and when the difference overflows
	functions.SetFallible();
	return functions;
}

} // namespace

ScalarFunctionSet DateDiffFun::GetFunctions() {
	return MakeCountFunctions<DateDiff>("date_diff");
}

ScalarFunctionSet DateSubFun::GetFunctions() {
	return MakeCountFunctions<DateSub>("date_sub");
}

} // namespace duckdb
