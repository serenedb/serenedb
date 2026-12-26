#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/operator/numeric_cast.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <ranges>
#include <string_view>
#include <utility>

namespace duckdb {

namespace {
constexpr idx_t MICROSECOND_DIGITS = 6;

void AssignFieldOverflowErrorOrThrow(std::string_view input, std::string *error_message) {
	HandleCastError::AssignError(absl::StrCat("interval field value out of range: \"", input, "\""),
	                             error_message, nullptr, QueryLocation(), "INTERVAL_FIELD_OVERFLOW");
}
} // namespace

bool Interval::FromString(const std::string &str, interval_t &result) {
	std::string error_message;
	return Interval::FromCString(str.c_str(), str.size(), result, &error_message, false);
}

template <class T>
bool IntervalTryAddition(std::string_view input, T &target, int64_t value, int64_t multiplier, std::string *error_message,
                         double fraction = 0) {
	int64_t addition;
	T addition_base;
	if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(value, multiplier, addition) ||
	    !NumericTryCast::Operation<int64_t, T>(addition, addition_base) ||
	    !TryAddOperator::Operation<T, T, T>(target, addition_base, target)) {
		AssignFieldOverflowErrorOrThrow(input, error_message);
		return false;
	}
	if (fraction != 0) {
		const double scaled = fraction * static_cast<double>(multiplier);
		if constexpr (std::is_same_v<T, int64_t>) {
			addition = static_cast<int64_t>(scaled);
			const double rest = scaled - static_cast<double>(addition);
			addition += (rest > 0.5) - (rest < -0.5);
		} else {
			addition = std::llrint(scaled);
		}
		if (!TryAddOperator::Operation<T, T, T>(target, UnsafeNumericCast<T>(addition), target)) {
			AssignFieldOverflowErrorOrThrow(input, error_message);
			return false;
		}
	}
	return true;
}

static bool AddIntervalPart(std::string_view input, interval_t &result, DatePartSpecifier specifier,
                            std::string_view specifier_str, int64_t number, double fraction, std::string *error_message) {
	switch (specifier) {
	case DatePartSpecifier::MILLENNIUM:
		if (!IntervalTryAddition<int32_t>(input, result.months, number, Interval::MONTHS_PER_MILLENIUM, error_message,
		                                  fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::CENTURY:
		if (!IntervalTryAddition<int32_t>(input, result.months, number, Interval::MONTHS_PER_CENTURY, error_message,
		                                  fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::DECADE:
		if (!IntervalTryAddition<int32_t>(input, result.months, number, Interval::MONTHS_PER_DECADE, error_message,
		                                  fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::YEAR:
		if (!IntervalTryAddition<int32_t>(input, result.months, number, Interval::MONTHS_PER_YEAR, error_message,
		                                  fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::QUARTER: {
		if (!IntervalTryAddition<int32_t>(input, result.months, number, Interval::MONTHS_PER_QUARTER, error_message)) {
			return false;
		}
		// Reduce to fraction of a month
		int32_t month = static_cast<int32_t>(fraction * Interval::MONTHS_PER_QUARTER);
		if (!IntervalTryAddition<int32_t>(input, result.months, month, 1, error_message)) {
			return false;
		}
		fraction = fraction * Interval::MONTHS_PER_QUARTER - month;
		if (!IntervalTryAddition<int32_t>(input, result.days, 0, Interval::DAYS_PER_MONTH, error_message, fraction)) {
			return false;
		}
		break;
	}
	case DatePartSpecifier::MONTH: {
		if (!IntervalTryAddition<int32_t>(input, result.months, number, 1, error_message)) {
			return false;
		}
		int32_t day = static_cast<int32_t>(fraction * Interval::DAYS_PER_MONTH);
		if (!IntervalTryAddition<int32_t>(input, result.days, day, 1, error_message)) {
			return false;
		}
		fraction = fraction * Interval::DAYS_PER_MONTH - day;
		if (!IntervalTryAddition<int64_t>(input, result.micros, 0, Interval::MICROS_PER_DAY, error_message, fraction)) {
			return false;
		}
		break;
	}
	case DatePartSpecifier::DAY:
		if (!IntervalTryAddition<int32_t>(input, result.days, number, 1, error_message) ||
		    !IntervalTryAddition<int64_t>(input, result.micros, 0, Interval::MICROS_PER_DAY, error_message, fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::WEEK: {
		if (!IntervalTryAddition<int32_t>(input, result.days, number, Interval::DAYS_PER_WEEK, error_message)) {
			return false;
		}
		// Reduce to fraction of a day
		int32_t day = static_cast<int32_t>(fraction * Interval::DAYS_PER_WEEK);
		if (!IntervalTryAddition<int32_t>(input, result.days, day, 1, error_message)) {
			return false;
		}
		fraction = fraction * Interval::DAYS_PER_WEEK - day;
		if (!IntervalTryAddition<int64_t>(input, result.micros, 0, Interval::MICROS_PER_DAY, error_message, fraction)) {
			return false;
		}
		break;
	}
	case DatePartSpecifier::MICROSECONDS:
		if (!IntervalTryAddition<int64_t>(input, result.micros, number, 1, error_message, fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::MILLISECONDS:
		if (!IntervalTryAddition<int64_t>(input, result.micros, number, Interval::MICROS_PER_MSEC, error_message,
		                                  fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::SECOND:
		if (!IntervalTryAddition<int64_t>(input, result.micros, number, Interval::MICROS_PER_SEC, error_message,
		                                  fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::MINUTE:
		if (!IntervalTryAddition<int64_t>(input, result.micros, number, Interval::MICROS_PER_MINUTE, error_message,
		                                  fraction)) {
			return false;
		}
		break;
	case DatePartSpecifier::HOUR:
		if (!IntervalTryAddition<int64_t>(input, result.micros, number, Interval::MICROS_PER_HOUR, error_message,
		                                  fraction)) {
			return false;
		}
		break;
	default:
		HandleCastError::AssignError(
		    absl::StrCat("extract specifier \"", specifier_str, "\" not supported for interval"), error_message);
		return false;
	}
	return true;
}

namespace {

using IntervalFields = absl::InlinedVector<std::string_view, 8>;

idx_t CountDigits(std::string_view text) {
	return NumericCast<idx_t>(std::ranges::find_if_not(text, absl::ascii_isdigit) - text.begin());
}

std::string_view TakeFirst(std::string_view &text, idx_t size) {
	const auto first = text.substr(0, size);
	text.remove_prefix(size);
	return first;
}

bool TakeSign(std::string_view &text) {
	if (text.empty() || (text[0] != '-' && text[0] != '+')) {
		return false;
	}
	return TakeFirst(text, 1) == "-";
}

double ParseFraction(std::string_view digits) {
	return Cast::Operation<string_t, double>(absl::StrCat(".", digits));
}

bool ParseWhole(std::string_view input, std::string_view digits, int64_t &whole, std::string *error_message) {
	whole = 0;
	if (digits.empty() || absl::SimpleAtoi(digits, &whole)) {
		return true;
	}
	AssignFieldOverflowErrorOrThrow(input, error_message);
	return false;
}

bool SplitInterval(std::string_view text, IntervalFields &fields) {
	while (!text.empty()) {
		const char first = text[0];
		idx_t size = 1;
		if (absl::ascii_isalpha(first)) {
			while (size < text.size() && absl::ascii_isalpha(text[size])) {
				size++;
			}
		} else if (absl::ascii_isdigit(first) || absl::StrContains(".+-", first)) {
			while ((first == '+' || first == '-') && size < text.size() && absl::ascii_isspace(text[size])) {
				size++;
			}
			while (size < text.size() && (absl::ascii_isdigit(text[size]) || absl::StrContains(".:-", text[size]))) {
				size++;
			}
		} else if (absl::ascii_isspace(first) || absl::ascii_ispunct(first)) {
			text.remove_prefix(1);
			continue;
		} else {
			return false;
		}
		fields.push_back(TakeFirst(text, size));
	}
	return true;
}

bool AddIntervalTime(std::string_view input, std::string_view field, interval_t &result, std::string *error_message) {
	const bool negative = TakeSign(field);
	dtime_t time;
	idx_t pos;
	return Time::TryConvertInterval(field.data(), field.size(), pos, time) && pos == field.size() &&
	       IntervalTryAddition<int64_t>(input, result.micros, negative ? -time.value : time.value, 1, error_message);
}

bool AddIntervalNumber(std::string_view input, std::string_view field, std::optional<DatePartSpecifier> unit,
                       std::string_view name, interval_t &result, std::string *error_message) {
	const bool negative = TakeSign(field);
	field = absl::StripLeadingAsciiWhitespace(field);
	const auto digits = TakeFirst(field, CountDigits(field));
	int64_t whole;
	if (!ParseWhole(input, digits, whole, error_message)) {
		return false;
	}
	double fraction = 0;
	if (!digits.empty() && absl::ConsumePrefix(&field, "-")) {
		int64_t months;
		if (!absl::SimpleAtoi(TakeFirst(field, CountDigits(field)), &months) || months >= Interval::MONTHS_PER_YEAR) {
			return false;
		}
		unit = DatePartSpecifier::MONTH;
		if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(whole, Interval::MONTHS_PER_YEAR, whole) ||
		    !TryAddOperator::Operation<int64_t, int64_t, int64_t>(whole, months, whole)) {
			AssignFieldOverflowErrorOrThrow(input, error_message);
			return false;
		}
	} else if (absl::ConsumePrefix(&field, ".")) {
		const auto fraction_digits = TakeFirst(field, CountDigits(field));
		if (!fraction_digits.empty()) {
			fraction = ParseFraction(fraction_digits);
		} else if (digits.empty()) {
			return false;
		}
	} else if (digits.empty()) {
		return false;
	}
	return field.empty() && unit &&
	       AddIntervalPart(input, result, *unit, name, negative ? -whole : whole, negative ? -fraction : fraction,
	                       error_message);
}

bool NegateInterval(std::string_view input, interval_t &result, std::string *error_message) {
	if (result.months == std::numeric_limits<int32_t>::min() || result.days == std::numeric_limits<int32_t>::min() ||
	    result.micros == std::numeric_limits<int64_t>::min()) {
		AssignFieldOverflowErrorOrThrow(input, error_message);
		return false;
	}
	result.months = -result.months;
	result.days = -result.days;
	result.micros = -result.micros;
	return true;
}

bool ReadIntervalWords(std::string_view input, interval_t &result, std::string *error_message) {
	IntervalFields fields;
	if (!SplitInterval(input, fields)) {
		return false;
	}
	const bool ago = !fields.empty() && absl::EqualsIgnoreCase(fields.back(), "ago");
	if (ago) {
		fields.pop_back();
	}
	std::optional<DatePartSpecifier> unit = DatePartSpecifier::SECOND;
	std::string_view name;
	bool found = false;
	bool found_seconds = false;
	for (const auto field : std::views::reverse(fields)) {
		if (absl::ascii_isalpha(field[0])) {
			if (!name.empty()) {
				return false;
			}
			name = field;
			if (!TryGetDatePartSpecifier(name, unit.emplace())) {
				unit.reset();
			}
			continue;
		}
		if (!unit && !name.empty()) {
			HandleCastError::AssignError(absl::StrCat("extract specifier \"", name, "\" not recognized"), error_message);
			return false;
		}
		if (absl::StrContains(field, ':')) {
			if (found_seconds || !AddIntervalTime(input, field, result, error_message)) {
				return false;
			}
			unit = DatePartSpecifier::DAY;
		} else {
			if (!AddIntervalNumber(input, field, unit, name, result, error_message)) {
				return false;
			}
			found_seconds = !found && name.empty();
			unit = unit == DatePartSpecifier::HOUR ? std::optional(DatePartSpecifier::DAY) : std::nullopt;
		}
		name = {};
		found = true;
	}
	return found && name.empty() && (!ago || NegateInterval(input, result, error_message));
}

struct IsoNumber {
	int64_t whole = 0;
	double fraction = 0;
	int64_t exact_fraction = 0;
	idx_t fraction_digits = 0;
	idx_t whole_digits = 0;
};

class IsoIntervalReader {
public:
	IsoIntervalReader(std::string_view input_p, interval_t &result_p, std::string *error_message_p)
	    : input(input_p), rest(input_p.substr(1)), result(result_p), error_message(error_message_p) {
	}

	bool Read() {
		if (rest.empty()) {
			return false;
		}
		bool in_time = false;
		bool found = false;
		while (!rest.empty()) {
			if (Next() == 'T') {
				rest.remove_prefix(1);
				in_time = true;
				found = false;
				continue;
			}
			IsoNumber number;
			if (!Take(number)) {
				return false;
			}
			const auto designator = Next();
			if (designator == '\0' || designator == 'T' || designator == '-' || designator == ':') {
				if (found || !(in_time ? AddTime(number) : AddDate(number))) {
					return false;
				}
				continue;
			}
			rest.remove_prefix(1);
			const auto part = PartOf(designator, in_time);
			if (!part || !Add(*part, number)) {
				return false;
			}
			found = true;
		}
		return true;
	}

private:
	char Next() const {
		return rest.empty() ? '\0' : absl::ascii_toupper(rest[0]);
	}

	static std::optional<DatePartSpecifier> PartOf(char designator, bool in_time) {
		switch (designator) {
		case 'Y':
			return in_time ? std::nullopt : std::optional(DatePartSpecifier::YEAR);
		case 'M':
			return in_time ? DatePartSpecifier::MINUTE : DatePartSpecifier::MONTH;
		case 'W':
			return in_time ? std::nullopt : std::optional(DatePartSpecifier::WEEK);
		case 'D':
			return in_time ? std::nullopt : std::optional(DatePartSpecifier::DAY);
		case 'H':
			return in_time ? std::optional(DatePartSpecifier::HOUR) : std::nullopt;
		case 'S':
			return in_time ? std::optional(DatePartSpecifier::SECOND) : std::nullopt;
		default:
			return std::nullopt;
		}
	}

	static int64_t SecondsOf(DatePartSpecifier part) {
		switch (part) {
		case DatePartSpecifier::DAY:
			return Interval::SECS_PER_DAY;
		case DatePartSpecifier::HOUR:
			return Interval::SECS_PER_HOUR;
		case DatePartSpecifier::MINUTE:
			return Interval::SECS_PER_MINUTE;
		case DatePartSpecifier::SECOND:
			return 1;
		default:
			return 0;
		}
	}

	bool Take(IsoNumber &number) {
		const auto text = rest;
		const bool negative = TakeSign(rest);
		const auto whole = TakeFirst(rest, CountDigits(rest));
		const auto fraction =
		    absl::ConsumePrefix(&rest, ".") ? TakeFirst(rest, CountDigits(rest)) : std::string_view();
		if (whole.empty() && fraction.empty()) {
			return false;
		}
		number.whole_digits = whole.size();
		if (Next() == 'E') {
			rest.remove_prefix(1);
			TakeSign(rest);
			TakeFirst(rest, CountDigits(rest));
			return TakeScientific(text.substr(0, text.size() - rest.size()), number);
		}
		if (!ParseWhole(input, whole, number.whole, error_message)) {
			return false;
		}
		if (!fraction.empty()) {
			number.fraction = ParseFraction(fraction);
			number.fraction_digits = fraction.size();
			if (fraction.size() <= MICROSECOND_DIGITS && absl::SimpleAtoi(fraction, &number.exact_fraction)) {
				number.exact_fraction *= NumericHelper::POWERS_OF_TEN[MICROSECOND_DIGITS - fraction.size()];
			}
		}
		if (negative) {
			number.whole = -number.whole;
			number.fraction = -number.fraction;
			number.exact_fraction = -number.exact_fraction;
		}
		return true;
	}

	bool TakeScientific(std::string_view text, IsoNumber &number) {
		double value;
		if (!absl::SimpleAtod(text, &value)) {
			return false;
		}
		if (!(std::fabs(value) <= MAX_SCIENTIFIC)) {
			AssignFieldOverflowErrorOrThrow(input, error_message);
			return false;
		}
		number.whole = static_cast<int64_t>(value);
		number.fraction = value - static_cast<double>(number.whole);
		number.fraction_digits = MICROSECOND_DIGITS + 1;
		return true;
	}

	bool Add(DatePartSpecifier part, const IsoNumber &number) {
		const auto seconds = number.fraction_digits <= MICROSECOND_DIGITS ? SecondsOf(part) : 0;
		return AddIntervalPart(input, result, part, {}, number.whole, seconds == 0 ? number.fraction : 0,
		                       error_message) &&
		       IntervalTryAddition<int64_t>(input, result.micros, number.exact_fraction, seconds, error_message);
	}

	bool Add(DatePartSpecifier part, int64_t whole) {
		return AddIntervalPart(input, result, part, {}, whole, 0, error_message);
	}

	bool AddParts(DatePartSpecifier first, DatePartSpecifier second, DatePartSpecifier third, const IsoNumber &number,
	              std::string_view separator) {
		if (!Add(first, number)) {
			return false;
		}
		for (const auto part : {second, third}) {
			IsoNumber next;
			if (absl::ConsumePrefix(&rest, separator) && !(Take(next) && Add(part, next))) {
				return false;
			}
		}
		return true;
	}

	bool AddDate(IsoNumber number) {
		if (number.whole_digits == 8 && Next() != '-') {
			const auto date = std::exchange(number.whole, number.whole % 100);
			return Add(DatePartSpecifier::YEAR, date / 10000) && Add(DatePartSpecifier::MONTH, date / 100 % 100) &&
			       Add(DatePartSpecifier::DAY, number);
		}
		return AddParts(DatePartSpecifier::YEAR, DatePartSpecifier::MONTH, DatePartSpecifier::DAY, number, "-") &&
		       (rest.empty() || Next() == 'T');
	}

	bool AddTime(IsoNumber number) {
		if (number.whole_digits == 6 && rest.empty()) {
			const auto time = std::exchange(number.whole, number.whole % 100);
			return Add(DatePartSpecifier::HOUR, time / 10000) && Add(DatePartSpecifier::MINUTE, time / 100 % 100) &&
			       Add(DatePartSpecifier::SECOND, number);
		}
		return AddParts(DatePartSpecifier::HOUR, DatePartSpecifier::MINUTE, DatePartSpecifier::SECOND, number, ":") &&
		       rest.empty();
	}

	static constexpr double MAX_SCIENTIFIC = 1e15;

	const std::string_view input;
	std::string_view rest;
	interval_t &result;
	std::string *error_message;
};

} // namespace

bool Interval::FromCString(const char *str, idx_t len, interval_t &result, std::string *error_message, bool strict) {
	const std::string_view input(str, len);
	result.days = 0;
	result.micros = 0;
	result.months = 0;
	if (input.starts_with('P') || input.starts_with('p')) {
		return IsoIntervalReader(input, result, error_message).Read();
	}
	return ReadIntervalWords(input, result, error_message);
}

std::string Interval::ToString(const interval_t &interval) {
	char buffer[IntervalToStringCast::MAX_LENGTH];
	idx_t length = IntervalToStringCast::Format(interval, buffer);
	return std::string(buffer, length);
}

int64_t Interval::GetMilli(const interval_t &val) {
	int64_t milli_month, milli_day, milli;
	if (!TryMultiplyOperator::Operation((int64_t)val.months, Interval::MICROS_PER_MONTH / 1000, milli_month)) {
		throw ConversionException("Could not convert Interval to Milliseconds");
	}
	if (!TryMultiplyOperator::Operation((int64_t)val.days, Interval::MICROS_PER_DAY / 1000, milli_day)) {
		throw ConversionException("Could not convert Interval to Milliseconds");
	}
	milli = val.micros / 1000;
	if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(milli, milli_month, milli)) {
		throw ConversionException("Could not convert Interval to Milliseconds");
	}
	if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(milli, milli_day, milli)) {
		throw ConversionException("Could not convert Interval to Milliseconds");
	}
	return milli;
}

bool Interval::TryGetMicro(const interval_t &val, int64_t &micro_total) {
	int64_t micro_month, micro_day;
	micro_total = val.micros;
	if (!TryMultiplyOperator::Operation((int64_t)val.months, Interval::MICROS_PER_MONTH, micro_month)) {
		return false;
	}
	if (!TryMultiplyOperator::Operation((int64_t)val.days, Interval::MICROS_PER_DAY, micro_day)) {
		return false;
	}
	if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(micro_total, micro_month, micro_total)) {
		return false;
	}
	if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(micro_total, micro_day, micro_total)) {
		return false;
	}

	return true;
}

int64_t Interval::GetMicro(const interval_t &val) {
	int64_t micro_month, micro_day, micro_total;
	micro_total = val.micros;
	if (!TryMultiplyOperator::Operation((int64_t)val.months, MICROS_PER_MONTH, micro_month)) {
		throw ConversionException("Could not convert Month to Microseconds");
	}
	if (!TryMultiplyOperator::Operation((int64_t)val.days, MICROS_PER_DAY, micro_day)) {
		throw ConversionException("Could not convert Day to Microseconds");
	}
	if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(micro_total, micro_month, micro_total)) {
		throw ConversionException("Could not convert Interval to Microseconds");
	}
	if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(micro_total, micro_day, micro_total)) {
		throw ConversionException("Could not convert Interval to Microseconds");
	}

	return micro_total;
}

int64_t Interval::GetNanoseconds(const interval_t &val) {
	int64_t nano;
	const auto micro_total = GetMicro(val);
	if (!TryMultiplyOperator::Operation(micro_total, NANOS_PER_MICRO, nano)) {
		throw ConversionException("Could not convert Interval to Nanoseconds");
	}

	return nano;
}

interval_t Interval::GetAge(TimestampComponents ts1, TimestampComponents ts2, bool is_negative) {
	// perform the differences
	auto year_diff = ts1.year - ts2.year;
	auto month_diff = ts1.month - ts2.month;
	auto day_diff = ts1.day - ts2.day;

	auto hour_diff = ts1.hour - ts2.hour;
	auto min_diff = ts1.minute - ts2.minute;
	auto sec_diff = ts1.second - ts2.second;
	auto micros_diff = ts1.microsecond - ts2.microsecond;

	// flip sign if necessary
	bool sign_flipped = false;
	if (is_negative) {
		year_diff = -year_diff;
		month_diff = -month_diff;
		day_diff = -day_diff;
		hour_diff = -hour_diff;
		min_diff = -min_diff;
		sec_diff = -sec_diff;
		micros_diff = -micros_diff;
		sign_flipped = true;
	}
	// now propagate any negative field into the next higher field
	while (micros_diff < 0) {
		micros_diff += MICROS_PER_SEC;
		sec_diff--;
	}
	while (sec_diff < 0) {
		sec_diff += SECS_PER_MINUTE;
		min_diff--;
	}
	while (min_diff < 0) {
		min_diff += MINS_PER_HOUR;
		hour_diff--;
	}
	while (hour_diff < 0) {
		hour_diff += HOURS_PER_DAY;
		day_diff--;
	}
	while (day_diff < 0) {
		if (is_negative) {
			day_diff += Date::IsLeapYear(ts1.year) ? Date::LEAP_DAYS[ts1.month] : Date::NORMAL_DAYS[ts1.month];
			month_diff--;
		} else {
			day_diff += Date::IsLeapYear(ts2.year) ? Date::LEAP_DAYS[ts2.month] : Date::NORMAL_DAYS[ts2.month];
			month_diff--;
		}
	}
	while (month_diff < 0) {
		month_diff += MONTHS_PER_YEAR;
		year_diff--;
	}

	// recover sign if necessary
	if (sign_flipped) {
		year_diff = -year_diff;
		month_diff = -month_diff;
		day_diff = -day_diff;
		hour_diff = -hour_diff;
		min_diff = -min_diff;
		sec_diff = -sec_diff;
		micros_diff = -micros_diff;
	}
	interval_t interval;
	interval.months = year_diff * MONTHS_PER_YEAR + month_diff;
	interval.days = day_diff;
	interval.micros = Time::FromTime(hour_diff, min_diff, sec_diff, micros_diff).value;

	return interval;
}

interval_t Interval::GetAge(timestamp_t timestamp_1, timestamp_t timestamp_2) {
	D_ASSERT(timestamp_1.IsFinite() && timestamp_2.IsFinite());

	auto ts_component1 = Timestamp::GetComponents(timestamp_1);
	auto ts_component2 = Timestamp::GetComponents(timestamp_2);

	return Interval::GetAge(ts_component1, ts_component2, timestamp_1 < timestamp_2);
}

[[noreturn, gnu::noinline]] void Interval::ThrowInfiniteDifference() {
	throw InvalidInputException("Cannot subtract infinite timestamps");
}

[[noreturn, gnu::noinline]] void Interval::ThrowDifferenceRange() {
	throw ConversionException("Timestamp difference is out of bounds");
}

[[noreturn, gnu::noinline]] void Interval::ThrowMonthDayMillisRange() {
	throw InvalidInputException("a duration is out of range");
}

[[noreturn, gnu::noinline]] void Interval::ThrowInvertRange(interval_t interval) {
	if (interval.days == std::numeric_limits<int32_t>::min()) {
		throw OutOfRangeException("Interval days value out of range");
	}
	if (interval.micros == std::numeric_limits<int64_t>::min()) {
		throw OutOfRangeException("Interval micros value out of range");
	}
	throw OutOfRangeException("Interval months value out of range");
}

date_t Interval::Add(date_t left, interval_t right) {
	if (!left.IsFinite()) {
		return left;
	}
	date_t result;
	if (right.months != 0) {
		int32_t year, month, day;
		Date::Convert(left, year, month, day);
		int32_t year_diff = right.months / Interval::MONTHS_PER_YEAR;
		year += year_diff;
		month += right.months - year_diff * Interval::MONTHS_PER_YEAR;
		if (month > Interval::MONTHS_PER_YEAR) {
			year++;
			month -= Interval::MONTHS_PER_YEAR;
		} else if (month <= 0) {
			year--;
			month += Interval::MONTHS_PER_YEAR;
		}
		day = std::min<int32_t>(day, Date::MonthDays(year, month));
		result = Date::FromDate(year, month, day);
	} else {
		result = left;
	}
	if (right.days != 0) {
		if (!TryAddOperator::Operation(result.days, right.days, result.days)) {
			throw OutOfRangeException("Date out of range");
		}
	}
	if (right.micros != 0) {
		if (!TryAddOperator::Operation(result.days, int32_t(right.micros / Interval::MICROS_PER_DAY), result.days)) {
			throw OutOfRangeException("Date out of range");
		}
	}
	if (!result.IsFinite()) {
		throw OutOfRangeException("Date out of range");
	}
	return result;
}

dtime_t Interval::Add(dtime_t left, interval_t right, date_t &date) {
	int64_t diff = right.micros - ((right.micros / Interval::MICROS_PER_DAY) * Interval::MICROS_PER_DAY);
	left += diff;
	if (left.value >= Interval::MICROS_PER_DAY) {
		left.value -= Interval::MICROS_PER_DAY;
		date.days++;
	} else if (left.value < 0) {
		left.value += Interval::MICROS_PER_DAY;
		date.days--;
	}
	return left;
}

dtime_tz_t Interval::Add(dtime_tz_t left, interval_t right, date_t &date) {
	return dtime_tz_t(Interval::Add(left.time(), right, date), left.offset());
}

timestamp_t Interval::AddCalendar(timestamp_t left, interval_t right) {
	date_t date;
	dtime_t time;
	Timestamp::Convert(left, date, time);
	auto new_date = Interval::Add(date, right);
	auto new_time = Interval::Add(time, right, new_date);
	return Timestamp::FromDatetime(new_date, new_time);
}

} // namespace duckdb
