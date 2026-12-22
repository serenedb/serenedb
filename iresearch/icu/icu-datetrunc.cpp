#include "iresearch/icu/icu-datetrunc.hpp"
#include "iresearch/icu/icu-bucket.hpp"
#include "iresearch/icu/icu-constant-args.hpp"
#include "iresearch/icu/icu-datefunc.hpp"

#include "iresearch/common/operator/date_trunc_operators.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/core_functions/scalar/date_part_reader.hpp"
#include "iresearch/core_functions/scalar/zoned_timestamp.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/transaction/meta_transaction.hpp"

namespace duckdb {

struct ICUDateTrunc : public ICUDateFunc {
	static void PreserveOffsets(Calendar *calendar) {
		//	We have to extract _everything_ before setting anything
		//	Otherwise ICU will clear the fStamp fields
		//	This also means we must call this method first.

		//	Force reuse of offsets when reassembling truncated sub-hour times.
		const auto zone_offset = ExtractField(calendar, CAL_ZONE_OFFSET);
		const auto dst_offset = ExtractField(calendar, CAL_DST_OFFSET);

		calendar->Set(CAL_ZONE_OFFSET, zone_offset);
		calendar->Set(CAL_DST_OFFSET, dst_offset);
	}

	static void TruncMicrosecondInternal(Calendar *calendar, uint64_t &micros) {
	}

	static void TruncMicrosecond(Calendar *calendar, uint64_t &micros) {
		PreserveOffsets(calendar);
		TruncMicrosecondInternal(calendar, micros);
	}

	static void TruncMillisecondInternal(Calendar *calendar, uint64_t &micros) {
		TruncMicrosecondInternal(calendar, micros);
		micros = 0;
	}

	static void TruncMillisecond(Calendar *calendar, uint64_t &micros) {
		PreserveOffsets(calendar);
		TruncMillisecondInternal(calendar, micros);
	}

	static void TruncSecondInternal(Calendar *calendar, uint64_t &micros) {
		TruncMillisecondInternal(calendar, micros);
		calendar->Set(CAL_MILLISECOND, 0);
	}

	static void TruncSecond(Calendar *calendar, uint64_t &micros) {
		PreserveOffsets(calendar);
		TruncSecondInternal(calendar, micros);
	}

	static void TruncMinuteInternal(Calendar *calendar, uint64_t &micros) {
		TruncSecondInternal(calendar, micros);
		calendar->Set(CAL_SECOND, 0);
	}

	static void TruncMinute(Calendar *calendar, uint64_t &micros) {
		PreserveOffsets(calendar);
		TruncMinuteInternal(calendar, micros);
	}

	static void TruncHourInternal(Calendar *calendar, uint64_t &micros) {
		TruncMinuteInternal(calendar, micros);
		calendar->Set(CAL_MINUTE, 0);
	}

	static void TruncHour(Calendar *calendar, uint64_t &micros) {
		PreserveOffsets(calendar);
		TruncHourInternal(calendar, micros);
	}

	static void TruncDay(Calendar *calendar, uint64_t &micros) {
		TruncHourInternal(calendar, micros);
		calendar->Set(CAL_HOUR_OF_DAY, 0);
	}

	static void TruncWeek(Calendar *calendar, uint64_t &micros) {
		calendar->SetFirstDayOfWeek(CAL_MONDAY);
		calendar->SetMinimalDaysInFirstWeek(4);
		TruncDay(calendar, micros);
		calendar->Set(CAL_DAY_OF_WEEK, CAL_MONDAY);
	}

	static void TruncMonth(Calendar *calendar, uint64_t &micros) {
		TruncDay(calendar, micros);
		calendar->Set(CAL_DATE, 1);
	}

	static void TruncQuarter(Calendar *calendar, uint64_t &micros) {
		const auto mm = ExtractField(calendar, CAL_MONTH);
		TruncMonth(calendar, micros);
		calendar->Set(CAL_MONTH, (mm / 3) * 3);
	}

	static void TruncYear(Calendar *calendar, uint64_t &micros) {
		TruncMonth(calendar, micros);
		calendar->Set(CAL_MONTH, CAL_JANUARY);
	}

	static void TruncISOYear(Calendar *calendar, uint64_t &micros) {
		TruncWeek(calendar, micros);
		calendar->Set(CAL_WEEK_OF_YEAR, 1);
	}

	static void TruncDecade(Calendar *calendar, uint64_t &micros) {
		const auto yyyy = ExtractField(calendar, CAL_YEAR) / 10;
		TruncYear(calendar, micros);
		calendar->Set(CAL_YEAR, yyyy * 10);
	}

	static void TruncCentury(Calendar *calendar, uint64_t &micros) {
		const auto yyyy = ExtractField(calendar, CAL_YEAR) / 100;
		TruncYear(calendar, micros);
		calendar->Set(CAL_YEAR, yyyy * 100);
	}

	static void TruncMillenium(Calendar *calendar, uint64_t &micros) {
		const auto yyyy = ExtractField(calendar, CAL_YEAR) / 1000;
		TruncYear(calendar, micros);
		calendar->Set(CAL_YEAR, yyyy * 1000);
	}

	static void TruncEra(Calendar *calendar, uint64_t &micros) {
		const auto era = ExtractField(calendar, CAL_ERA);
		TruncYear(calendar, micros);
		calendar->Set(CAL_YEAR, 0);
		calendar->Set(CAL_ERA, era);
	}

	template <class OP>
	static constexpr bool TRUNCATES_DAYS = requires { OP::Days(int32_t()); };

	template <class OP>
	static constexpr bool TRUNCATES_INSTANTS =
	    std::is_same_v<OP, DateTrunc::SecondOperator> || std::is_same_v<OP, DateTrunc::MillisecondOperator> ||
	    std::is_same_v<OP, DateTrunc::MicrosecondOperator>;

	template <class OP>
	static constexpr int64_t UNIT_MICROS =
	    std::is_same_v<OP, DateTrunc::HourOperator> ? Interval::MICROS_PER_HOUR : Interval::MICROS_PER_MINUTE;

	template <class OP>
	[[gnu::always_inline]] static inline timestamp_tz_t TruncateLocal(const TimestampTzZone *zone,
	                                                                  timestamp_tz_t input) {
		if constexpr (TRUNCATES_INSTANTS<OP>) {
			return timestamp_tz_t(OP::template Operation<timestamp_t, timestamp_t>(timestamp_t(input)));
		} else {
			const ZonedTimestamp local(input, zone);
			if constexpr (TRUNCATES_DAYS<OP>) {
				timestamp_tz_t start;
				if (!ZonedTimestamp::TryDayStart(OP::Days(local.date.days), zone, start)) {
					DateTrunc::ThrowOutOfRange();
				}
				return start;
			} else {
				return timestamp_tz_t(local.UnitStart(UNIT_MICROS<OP>));
			}
		}
	}

	static void DateTruncFunction(DataChunk &args, ExpressionState &state, Vector &result) {
		D_ASSERT(args.ColumnCount() == 2);
		const auto &info = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<BindData>();
		const auto *zone = info.zone.get();
		DatePartSpecifier part;
		if (ICUConstantArgs::TryGetPart(args.data[0], part) && !IsCalendarUnit(zone, part)) {
			DateTrunc::Dispatch(part, [&](auto op) {
				UnaryExecutor::Execute<timestamp_tz_t, timestamp_tz_t>(
				    args.data[1], result, args.size(), [zone](timestamp_tz_t input) {
					    return input.IsFinite() ? TruncateLocal<decltype(op)>(zone, input) : input;
				    });
			});
			return;
		}
		CalendarPtr calendar(info.calendar->Copy());
		DatePartReader parts;
		BinaryExecutor::Execute<string_t, timestamp_tz_t, timestamp_tz_t>(
		    args.data[0], args.data[1], result, [&](string_t specifier, timestamp_tz_t input) {
			    return input.IsFinite() ? Truncate(zone, calendar.get(), parts.Read(specifier), input) : input;
		    });
	}

	template <class OP>
	static std::unique_ptr<BaseStatistics> PropagateStatistics(ClientContext &, FunctionStatisticsInput &input) {
		const auto *zone = input.bind_data->Cast<BindData>().zone.get();
		const auto range = LocalRange::TryGet<timestamp_tz_t>(input.child_stats[1], zone);
		if (!range) {
			return nullptr;
		}
		timestamp_tz_t min;
		timestamp_tz_t max;
		if constexpr (TRUNCATES_DAYS<OP>) {
			if (!ZonedTimestamp::TryDayStart(OP::Days(range->min.date.days), zone, min) ||
			    !ZonedTimestamp::TryDayStart(OP::Days(range->max.date.days), zone, max)) {
				return nullptr;
			}
		} else {
			min.value = range->MinUnitStart(UNIT_MICROS<OP>);
			max.value = range->MaxUnitStart(UNIT_MICROS<OP>);
		}
		auto result = NumericStats::CreateEmpty(LogicalType::TIMESTAMP_TZ);
		NumericStats::SetMin<int64_t>(result, min.value);
		NumericStats::SetMax<int64_t>(result, max.value);
		result.CombineValidity(input.child_stats[0], input.child_stats[1]);
		return result.ToUnique();
	}

	static function_statistics_t Statistics(DatePartSpecifier part) {
		return DateTrunc::Dispatch(part, [](auto op) -> function_statistics_t {
			if constexpr (TRUNCATES_INSTANTS<decltype(op)>) {
				return nullptr;
			} else {
				return PropagateStatistics<decltype(op)>;
			}
		});
	}

	static std::unique_ptr<FunctionData> BindDateTrunc(BindScalarFunctionInput &input) {
		auto &bound_function = input.GetBoundFunction();
		auto info = std::make_unique<BindData>(input.GetClientContext());
		const auto part_value = input.TryGetConstant(0);
		DatePartSpecifier part;
		if (!part_value || part_value->IsNull() || !TryGetDatePartSpecifier(StringValue::Get(*part_value), part) ||
		    IsCalendarUnit(info->zone.get(), part)) {
			bound_function.SetArgProperties({});
			return info;
		}
		if (DateTrunc::CoversMinutes(part)) {
			bound_function.SetArgProperties({});
			bound_function.SetStatisticsCallback(Statistics(part));
		}
		return info;
	}

	static void AddFunction(const Identifier &name, BuiltinFunctions &loader) {
		ScalarFunction fun({}, LogicalType::TIMESTAMP_TZ, DateTruncFunction, BindDateTrunc);
		fun.GetSignature()
		    .AddParameter("part", LogicalType::VARCHAR)
		    .AddParameter("timestamp", LogicalType::TIMESTAMP_TZ);
		fun.SetBucketRewriteCallback(ICUDateTruncBucketRewrite);
		ScalarFunctionSet set {name};
		set.AddFunction(fun);
		// throws for unrecognized part specifiers and for dates that overflow the timestamp range
		set.SetFallible();
		set.SetArgProperties(1, ArgProperties().NonDecreasing());
		loader.AddFunction(set);
	}
};

bool ICUDateFunc::IsCalendarUnit(const TimestampTzZone *zone, DatePartSpecifier part) {
	switch (part) {
	case DatePartSpecifier::ERA:
		return true;
	case DatePartSpecifier::MONTH:
	case DatePartSpecifier::QUARTER:
	case DatePartSpecifier::YEAR:
	case DatePartSpecifier::ISOYEAR:
	case DatePartSpecifier::DECADE:
	case DatePartSpecifier::CENTURY:
	case DatePartSpecifier::MILLENNIUM:
		return zone && !zone->Gregorian();
	default:
		return false;
	}
}

timestamp_tz_t ICUDateFunc::Truncate(const TimestampTzZone *zone, Calendar *calendar, DatePartSpecifier part,
                                     timestamp_tz_t input) {
	if (IsCalendarUnit(zone, part)) {
		auto micros = SetTime(calendar, input);
		TruncationFactory(part)(calendar, micros);
		return GetTimeUnsafe(calendar, micros);
	}
	return DateTrunc::Dispatch(part,
	                           [&](auto op) { return ICUDateTrunc::TruncateLocal<decltype(op)>(zone, input); });
}

ICUDateFunc::part_trunc_t ICUDateFunc::TruncationFactory(DatePartSpecifier type) {
	switch (type) {
	case DatePartSpecifier::ERA:
		return ICUDateTrunc::TruncEra;
	case DatePartSpecifier::MILLENNIUM:
		return ICUDateTrunc::TruncMillenium;
	case DatePartSpecifier::CENTURY:
		return ICUDateTrunc::TruncCentury;
	case DatePartSpecifier::DECADE:
		return ICUDateTrunc::TruncDecade;
	case DatePartSpecifier::YEAR:
		return ICUDateTrunc::TruncYear;
	case DatePartSpecifier::QUARTER:
		return ICUDateTrunc::TruncQuarter;
	case DatePartSpecifier::MONTH:
		return ICUDateTrunc::TruncMonth;
	case DatePartSpecifier::WEEK:
	case DatePartSpecifier::YEARWEEK:
		return ICUDateTrunc::TruncWeek;
	case DatePartSpecifier::ISOYEAR:
		return ICUDateTrunc::TruncISOYear;
	case DatePartSpecifier::DAY:
	case DatePartSpecifier::DOW:
	case DatePartSpecifier::ISODOW:
	case DatePartSpecifier::DOY:
	case DatePartSpecifier::JULIAN_DAY:
		return ICUDateTrunc::TruncDay;
	case DatePartSpecifier::HOUR:
		return ICUDateTrunc::TruncHour;
	case DatePartSpecifier::MINUTE:
		return ICUDateTrunc::TruncMinute;
	case DatePartSpecifier::SECOND:
	case DatePartSpecifier::EPOCH:
		return ICUDateTrunc::TruncSecond;
	case DatePartSpecifier::MILLISECONDS:
		return ICUDateTrunc::TruncMillisecond;
	case DatePartSpecifier::MICROSECONDS:
		return ICUDateTrunc::TruncMicrosecond;
	default:
		throw NotImplementedException("Specifier type not implemented for ICU DATETRUNC");
	}
}

timestamp_tz_t ICUDateFunc::CurrentMidnight(Calendar *calendar, ExpressionState &state) {
	const timestamp_tz_t current_timestamp(MetaTransaction::Get(state.GetContext()).start_timestamp);
	auto current_micros = SetTime(calendar, current_timestamp);
	ICUDateTrunc::TruncDay(calendar, current_micros);
	return GetTime(calendar);
}

void RegisterICUDateTruncFunctions(BuiltinFunctions &loader) {
	ICUDateTrunc::AddFunction("date_trunc", loader);
	ICUDateTrunc::AddFunction("datetrunc", loader);
	RegisterICUBucketFunctions(loader);
}

} // namespace duckdb
