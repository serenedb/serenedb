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

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <limits>
#include <optional>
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
		if (fraction == 0) {
			break;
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
		if (fraction == 0) {
			break;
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
		    (fraction != 0 &&
		     !IntervalTryAddition<int64_t>(input, result.micros, 0, Interval::MICROS_PER_DAY, error_message, fraction))) {
			return false;
		}
		break;
	case DatePartSpecifier::WEEK: {
		if (!IntervalTryAddition<int32_t>(input, result.days, number, Interval::DAYS_PER_WEEK, error_message)) {
			return false;
		}
		if (fraction == 0) {
			break;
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

class IntervalReader {
public:
	IntervalReader(std::string_view input_p, interval_t &result_p, std::string *error_message_p)
	    : input(input_p), rest(input_p), result(result_p), error_message(error_message_p) {
	}

	bool Read() {
		if (Next() != 'P') {
			return ReadWords();
		}
		rest.remove_prefix(1);
		return !rest.empty() && ReadDesignators();
	}

private:
	struct Number {
		int64_t whole = 0;
		double fraction = 0;
	};

	struct IsoNumber {
		int64_t whole = 0;
		idx_t whole_digits = 0;
		idx_t fraction_digits = 0;
		int64_t exact_fraction = 0;
		double fraction = 0;
	};

	enum class Field : uint8_t { NONE, NUMBER, VALUE, UNIT };

	char Next() const {
		return rest.empty() ? '\0' : absl::ascii_toupper(rest[0]);
	}

	std::string_view TakeFirst(idx_t size) {
		const auto first = rest.substr(0, size);
		rest.remove_prefix(size);
		return first;
	}

	bool TakeSign() {
		if (rest.empty() || (rest[0] != '-' && rest[0] != '+')) {
			return false;
		}
		return TakeFirst(1) == "-";
	}

	bool TakeDigits(int64_t &value, idx_t &count) {
		value = 0;
		for (count = 0; count < rest.size() && absl::ascii_isdigit(rest[count]); count++) {
			const int64_t digit = rest[count] - '0';
			if (count >= std::numeric_limits<int64_t>::digits10 &&
			    value > (std::numeric_limits<int64_t>::max() - digit) / 10) {
				AssignFieldOverflowErrorOrThrow(input, error_message);
				return false;
			}
			value = value * 10 + digit;
		}
		rest.remove_prefix(count);
		return true;
	}

	std::string_view TakeFraction() {
		idx_t size = 1;
		while (size < rest.size() && absl::ascii_isdigit(rest[size])) {
			size++;
		}
		return TakeFirst(size);
	}

	static double FractionOf(std::string_view point_and_digits) {
		return point_and_digits.size() > 1 ? Cast::Operation<string_t, double>(point_and_digits) : 0;
	}

	static bool IsNumberPart(char c) {
		return absl::ascii_isdigit(c) || c == '.' || c == ':' || c == '-';
	}

	bool AddPart(DatePartSpecifier part, int64_t whole, double fraction = 0, std::string_view name = {}) {
		return AddIntervalPart(input, result, part, name, whole, fraction, error_message);
	}

	bool ReadWords() {
		while (SkipSeparators()) {
			if (IsNumberPart(rest[0]) || rest[0] == '+') {
				if (!ReadNumber()) {
					return false;
				}
				continue;
			}
			idx_t size = 0;
			while (size < rest.size() && absl::ascii_isalpha(rest[size])) {
				size++;
			}
			if (size == 0) {
				return false;
			}
			const auto word = TakeFirst(size);
			if (absl::EqualsIgnoreCase(word, "ago")) {
				return (last == Field::VALUE || last == Field::UNIT) && !SkipSeparators() && Negate();
			}
			if (!ReadUnit(word)) {
				return false;
			}
		}
		if (last == Field::NUMBER) {
			return !has_time && !number_before && AddPart(DatePartSpecifier::SECOND, number.whole, number.fraction);
		}
		return last != Field::NONE;
	}

	bool SkipSeparators() {
		idx_t size = 0;
		while (size < rest.size() && (absl::ascii_isspace(rest[size]) || IsSeparator(rest[size]))) {
			size++;
		}
		rest.remove_prefix(size);
		return !rest.empty();
	}

	static bool IsSeparator(char c) {
		return absl::ascii_ispunct(c) && c != '.' && c != '+' && c != '-';
	}

	bool ReadNumber() {
		const auto signed_text = rest;
		const bool negative = TakeSign();
		if (rest.size() < signed_text.size()) {
			rest = absl::StripLeadingAsciiWhitespace(rest);
		}
		const auto text = rest;
		Number next;
		idx_t digits;
		if (!TakeDigits(next.whole, digits)) {
			return false;
		}
		const char end = rest.empty() ? '\0' : rest[0];
		if (end == ':') {
			rest = text;
			return ReadTime(negative);
		}
		if (end == '-' && digits != 0) {
			return ReadMonths(next.whole, negative);
		}
		if (end == '.') {
			const auto fraction = TakeFraction();
			digits += fraction.size();
			next.fraction = FractionOf(fraction);
		}
		if (digits == 0 || (!rest.empty() && IsNumberPart(rest[0])) || number_before) {
			return false;
		}
		if (negative) {
			next.whole = -next.whole;
			next.fraction = -next.fraction;
		}
		if (last == Field::NUMBER) {
			number_before = number;
		}
		number = next;
		last = Field::NUMBER;
		return true;
	}

	bool ReadTime(bool negative) {
		dtime_t time;
		if (!ConvertTime(rest, time)) {
			idx_t size = 0;
			while (size < rest.size() && IsNumberPart(rest[size])) {
				size++;
			}
			if (size == rest.size() || !ConvertTime(TakeFirst(size), time)) {
				return false;
			}
		} else {
			rest = {};
		}
		if (!FinishNumber(DatePartSpecifier::DAY)) {
			return false;
		}
		has_time = true;
		last = Field::VALUE;
		return IntervalTryAddition<int64_t>(input, result.micros, negative ? -time.value : time.value, 1, error_message);
	}

	static bool ConvertTime(std::string_view text, dtime_t &time) {
		idx_t pos;
		return Time::TryConvertInterval(text.data(), text.size(), pos, time) && pos == text.size();
	}

	bool ReadMonths(int64_t years, bool negative) {
		rest.remove_prefix(1);
		int64_t months;
		idx_t digits;
		if (last == Field::NUMBER || !TakeDigits(months, digits) || months >= Interval::MONTHS_PER_YEAR ||
		    (!rest.empty() && IsNumberPart(rest[0]))) {
			return false;
		}
		last = Field::VALUE;
		return AddPart(DatePartSpecifier::YEAR, negative ? -years : years) &&
		       AddPart(DatePartSpecifier::MONTH, negative ? -months : months);
	}

	bool ReadUnit(std::string_view word) {
		if (last == Field::NONE || last == Field::UNIT) {
			return false;
		}
		DatePartSpecifier unit;
		if (!TryGetDatePartSpecifier(word, unit)) {
			if (last == Field::NUMBER) {
				HandleCastError::AssignError(absl::StrCat("extract specifier \"", word, "\" not recognized"),
				                             error_message);
			}
			return false;
		}
		const bool added = FinishNumber(unit, word);
		last = Field::UNIT;
		return added;
	}

	bool FinishNumber(DatePartSpecifier unit, std::string_view name = {}) {
		if (last != Field::NUMBER) {
			return true;
		}
		if (number_before) {
			if (unit != DatePartSpecifier::HOUR ||
			    !AddPart(DatePartSpecifier::DAY, number_before->whole, number_before->fraction)) {
				return false;
			}
			number_before.reset();
		}
		const auto micros = result.micros;
		if (!AddPart(unit, number.whole, number.fraction, name)) {
			return false;
		}
		if (has_time && !IsTimeUnit(unit)) {
			result.micros = micros;
		}
		return true;
	}

	static bool IsTimeUnit(DatePartSpecifier unit) {
		switch (unit) {
		case DatePartSpecifier::HOUR:
		case DatePartSpecifier::MINUTE:
		case DatePartSpecifier::SECOND:
		case DatePartSpecifier::MILLISECONDS:
		case DatePartSpecifier::MICROSECONDS:
			return true;
		default:
			return false;
		}
	}

	bool Negate() {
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

	bool ReadDesignators() {
		bool in_time = false;
		bool found = false;
		while (!rest.empty()) {
			if (Next() == 'T') {
				rest.remove_prefix(1);
				in_time = true;
				found = false;
				continue;
			}
			const auto text = rest;
			const bool negative = TakeSign();
			int64_t whole;
			idx_t digits;
			if (!TakeDigits(whole, digits)) {
				return false;
			}
			auto part = PartOf(Next(), in_time);
			if (part && digits != 0) {
				if (!AddPart(*part, negative ? -whole : whole)) {
					return false;
				}
			} else {
				rest = text;
				IsoNumber next;
				if (!TakeIsoNumber(next)) {
					return false;
				}
				part = PartOf(Next(), in_time);
				if (!part) {
					if (found || !(in_time ? AddIsoTime(next) : AddIsoDate(next))) {
						return false;
					}
					continue;
				}
				if (!AddIso(*part, next)) {
					return false;
				}
			}
			rest.remove_prefix(1);
			found = true;
		}
		return true;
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

	bool TakeIsoNumber(IsoNumber &next) {
		const auto text = rest;
		const bool negative = TakeSign();
		if (!TakeDigits(next.whole, next.whole_digits)) {
			return false;
		}
		if (Next() == '.') {
			const auto fraction = TakeFraction();
			next.fraction_digits = fraction.size() - 1;
			next.fraction = FractionOf(fraction);
			if (next.fraction_digits != 0 && next.fraction_digits <= MICROSECOND_DIGITS &&
			    absl::SimpleAtoi(fraction.substr(1), &next.exact_fraction)) {
				next.exact_fraction *= NumericHelper::POWERS_OF_TEN[MICROSECOND_DIGITS - next.fraction_digits];
			}
		}
		if (next.whole_digits + next.fraction_digits == 0) {
			return false;
		}
		if (Next() == 'E') {
			rest.remove_prefix(1);
			TakeSign();
			while (!rest.empty() && absl::ascii_isdigit(rest[0])) {
				rest.remove_prefix(1);
			}
			return ReadScientific(text.substr(0, text.size() - rest.size()), next);
		}
		if (negative) {
			next.whole = -next.whole;
			next.fraction = -next.fraction;
			next.exact_fraction = -next.exact_fraction;
		}
		return true;
	}

	bool ReadScientific(std::string_view text, IsoNumber &next) {
		double value;
		if (!absl::SimpleAtod(text, &value)) {
			return false;
		}
		if (!(std::fabs(value) <= MAX_SCIENTIFIC)) {
			AssignFieldOverflowErrorOrThrow(input, error_message);
			return false;
		}
		next.whole = static_cast<int64_t>(value);
		next.fraction = value - static_cast<double>(next.whole);
		next.fraction_digits = MICROSECOND_DIGITS + 1;
		return true;
	}

	bool AddIso(DatePartSpecifier part, const IsoNumber &next) {
		if (next.fraction_digits == 0) {
			return AddPart(part, next.whole);
		}
		const auto seconds = next.fraction_digits <= MICROSECOND_DIGITS ? SecondsOf(part) : 0;
		return AddPart(part, next.whole, seconds == 0 ? next.fraction : 0) &&
		       IntervalTryAddition<int64_t>(input, result.micros, next.exact_fraction, seconds, error_message);
	}

	bool AddIsoParts(DatePartSpecifier first, DatePartSpecifier second, DatePartSpecifier third, const IsoNumber &next,
	                 char separator) {
		if (!AddIso(first, next)) {
			return false;
		}
		for (const auto part : {second, third}) {
			if (Next() != separator) {
				break;
			}
			rest.remove_prefix(1);
			IsoNumber following;
			if (!TakeIsoNumber(following) || !AddIso(part, following)) {
				return false;
			}
		}
		return true;
	}

	bool AddIsoDate(IsoNumber next) {
		if (next.whole_digits == 8 && Next() != '-') {
			const auto date = std::exchange(next.whole, next.whole % 100);
			return AddPart(DatePartSpecifier::YEAR, date / 10000) &&
			       AddPart(DatePartSpecifier::MONTH, date / 100 % 100) && AddIso(DatePartSpecifier::DAY, next);
		}
		return AddIsoParts(DatePartSpecifier::YEAR, DatePartSpecifier::MONTH, DatePartSpecifier::DAY, next, '-') &&
		       (rest.empty() || Next() == 'T');
	}

	bool AddIsoTime(IsoNumber next) {
		if (next.whole_digits == 6 && rest.empty()) {
			const auto time = std::exchange(next.whole, next.whole % 100);
			return AddPart(DatePartSpecifier::HOUR, time / 10000) &&
			       AddPart(DatePartSpecifier::MINUTE, time / 100 % 100) && AddIso(DatePartSpecifier::SECOND, next);
		}
		return AddIsoParts(DatePartSpecifier::HOUR, DatePartSpecifier::MINUTE, DatePartSpecifier::SECOND, next, ':') &&
		       rest.empty();
	}

	static constexpr double MAX_SCIENTIFIC = 1e15;

	const std::string_view input;
	std::string_view rest;
	interval_t &result;
	std::string *error_message;
	Number number;
	std::optional<Number> number_before;
	Field last = Field::NONE;
	bool has_time = false;
};

} // namespace

bool Interval::FromCString(const char *str, idx_t len, interval_t &result, std::string *error_message, bool strict) {
	result.days = 0;
	result.micros = 0;
	result.months = 0;
	return IntervalReader(std::string_view(str, len), result, error_message).Read();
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
