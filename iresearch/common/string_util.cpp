#include "iresearch/common/string_util.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/pair.hpp"
#include "iresearch/common/stack.hpp"
#include "iresearch/common/to_string.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/original/std/sstream.hpp"
#include "fast_float/fast_float.h"
#include "jaro_winkler.hpp"
#include "utf8proc_wrapper.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/operator/cast_operators.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/internal/memutil.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>
#include <algorithm>
#include <cctype>
#include <cstdint>
#include <iomanip>
#include <memory>
#include <stdarg.h>
#include <string.h>
#include <stack>

#include "iresearch/common/json_document.hpp"

namespace duckdb {

namespace {

static constexpr uint8_t hex_lookup[103] = {
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    255, 255, 255, 255, 255, 255, 0,   1,   2,   3,   4,   5,   6,   7,   8,   9,   255, 255, 255, 255, 255,
    255, 255, 10,  11,  12,  13,  14,  15,  255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 10,  11,  12,  13,  14,  15};

}

string StringUtil::GenerateRandomName(idx_t length) {
	RandomEngine engine;
	duckdb::stringstream ss;
	for (idx_t i = 0; i < length; i++) {
		ss << "0123456789abcdef"[engine.NextRandomInteger(0, 15)];
	}
	return ss.str();
}

uint8_t StringUtil::GetHexValue(char c) {
	auto index = static_cast<uint8_t>(c);
	uint8_t value = index > 102 ? 255 : hex_lookup[index];
	if (value == 255) {
		throw InvalidInputException("Invalid input for hex digit: %s", string(1, c));
	}
	return value;
}

bool StringUtil::CharacterIsHex(char c) {
	auto index = static_cast<uint8_t>(c);
	return index <= 102 && hex_lookup[index] != 255;
}

bool StringUtil::Equals(std::string_view s1, const char *s2) {
	if (!s2) {
		return false;
	}
	for (size_t i = 0; i < s1.size(); i++) {
		if (s1[i] != s2[i] || s2[i] == '\0') {
			return false;
		}
	}
	return s2[s1.size()] == '\0';
}

bool StringUtil::Equals(const string_t &s1, const char *s2) {
	return Equals(std::string_view(s1.GetData(), s1.GetSize()), s2);
}

bool StringUtil::Contains(std::string_view haystack, std::string_view needle) {
	return Find(haystack, needle).IsValid();
}

optional_idx StringUtil::Find(std::string_view haystack, std::string_view needle) {
	auto index = haystack.find(needle);
	if (index == string::npos) {
		return optional_idx();
	}
	return optional_idx(index);
}

bool StringUtil::Contains(std::string_view haystack, char needle_char) {
	return (haystack.find(needle_char) != string::npos);
}

idx_t StringUtil::ToUnsigned(std::string_view str) {
	uint64_t result;
	auto res = duckdb_fast_float::from_chars(str.data(), str.data() + str.size(), result);
	if (res.ec != std::errc()) {
		throw InternalException("Could not parse '%s' as an unsigned integer", str);
	}
	return result;
}

int64_t StringUtil::ToSigned(std::string_view str) {
	int64_t result;
	auto res = duckdb_fast_float::from_chars(str.data(), str.data() + str.size(), result);
	if (res.ec != std::errc()) {
		throw InternalException("Could not parse '%s' as a signed integer", str);
	}
	return result;
}

double StringUtil::ToDouble(std::string_view str) {
	double result;
	auto res = duckdb_fast_float::from_chars(str.data(), str.data() + str.size(), result);
	if (res.ec != std::errc()) {
		throw InternalException("Could not parse '%s' as a double", str);
	}
	return result;
}

void StringUtil::LTrim(string &str) {
	absl::StripLeadingAsciiWhitespace(&str);
}

void StringUtil::RTrim(string &str) {
	absl::StripTrailingAsciiWhitespace(&str);
}

void StringUtil::RTrim(string &str, std::string_view chars_to_trim) {
	str.erase(
	    find_if(str.rbegin(), str.rend(), [&chars_to_trim](char ch) { return chars_to_trim.find(ch) == string::npos; })
	        .base(),
	    str.end());
}

void StringUtil::Trim(string &str) {
	absl::StripAsciiWhitespace(&str);
}

bool StringUtil::StartsWith(std::string_view str, std::string_view prefix) {
	return str.starts_with(prefix);
}

bool StringUtil::EndsWith(std::string_view str, std::string_view suffix) {
	return str.ends_with(suffix);
}

idx_t StringUtil::GetCommonPrefixSize(std::string_view left, std::string_view right) {
	auto common_size = MinValue<idx_t>(left.size(), right.size());
	idx_t prefix_size = 0;
	while (prefix_size < common_size && left[prefix_size] == right[prefix_size]) {
		prefix_size++;
	}
	return prefix_size;
}

bool StringUtil::FindNextPrefix(string &prefix) {
	for (idx_t idx = prefix.size(); idx > 0; idx--) {
		auto byte = static_cast<uint8_t>(prefix[idx - 1]);
		if (byte == 0xFF) {
			continue;
		}
		prefix[idx - 1] = static_cast<char>(byte + 1);
		prefix.resize(idx);
		return true;
	}
	return false;
}

string StringUtil::Repeat(std::string_view str, idx_t n) {
	std::ostringstream os;
	for (idx_t i = 0; i < n; i++) {
		os << str;
	}
	return (os.str());
}

namespace string_util_internal {

inline void SkipSpaces(std::string_view str, idx_t &index) {
	while (index < str.size() && StringUtil::CharacterIsSpace(str[index])) {
		index++;
	}
}

inline void ConsumeLetter(std::string_view str, idx_t &index, char expected) {
	if (index >= str.size() || str[index] != expected) {
		throw ParserException("Invalid quoted list: %s", str);
	}

	index++;
}

template <typename F>
inline void TakeWhile(std::string_view str, idx_t &index, const F &cond, string &taker) {
	while (index < str.size() && cond(str[index])) {
		taker.push_back(str[index]);
		index++;
	}
}

inline string TakePossiblyQuotedItem(std::string_view str, idx_t &index, char delimiter, char quote) {
	string entry;

	if (str[index] == quote) {
		index++;
		TakeWhile(
		    str, index, [quote](char c) { return c != quote; }, entry);
		ConsumeLetter(str, index, quote);
	} else {
		TakeWhile(
		    str, index,
		    [delimiter, quote](char c) { return c != delimiter && c != quote && !StringUtil::CharacterIsSpace(c); },
		    entry);
	}

	return entry;
}

} // namespace string_util_internal

bool StringUtil::TryParseQuotedString(std::string_view str, idx_t &pos, string &result, char quote) {
	if (pos >= str.size() || str[pos] != quote) {
		return false;
	}
	string value;
	for (idx_t i = pos + 1; i < str.size(); i++) {
		if (str[i] != quote) {
			value += str[i];
		} else if (i + 1 < str.size() && str[i + 1] == quote) {
			value += quote;
			i++;
		} else {
			pos = i + 1;
			result = std::move(value);
			return true;
		}
	}
	return false;
}

vector<string> StringUtil::SplitWithQuote(std::string_view str, char delimiter, char quote) {
	vector<string> entries;
	idx_t i = 0;

	string_util_internal::SkipSpaces(str, i);
	while (i < str.size()) {
		if (!entries.empty()) {
			string_util_internal::ConsumeLetter(str, i, delimiter);
		}

		entries.emplace_back(string_util_internal::TakePossiblyQuotedItem(str, i, delimiter, quote));
		string_util_internal::SkipSpaces(str, i);
	}

	return entries;
}

vector<string> StringUtil::SplitWithParentheses(std::string_view str, char delimiter, char par_open, char par_close) {
	vector<string> result;
	string current;
	stack<char> parentheses;

	for (size_t i = 0; i < str.size(); ++i) {
		char ch = str[i];

		// stack to keep track if we are within parentheses
		if (ch == par_open) {
			parentheses.push(ch);
		}
		if (ch == par_close) {
			if (!parentheses.empty()) {
				parentheses.pop();
			} else {
				throw InvalidInputException("Incongruent parentheses in string: '%s'", str);
			}
		}
		// split if not within parentheses
		if (parentheses.empty() && ch == delimiter) {
			result.push_back(current);
			current.clear();
		} else {
			current += ch;
		}
	}
	// Add the last segment
	if (!current.empty()) {
		result.push_back(current);
	}
	if (!parentheses.empty()) {
		throw InvalidInputException("Incongruent parentheses in string: '%s'", str);
	}
	return result;
}

string StringUtil::Join(const vector<Identifier> &input, const string &separator) {
	return StringUtil::Join(input, input.size(), separator,
	                        [](const Identifier &id) { return id.GetIdentifierName(); });
}

string StringUtil::Join(const vector<string> &input, std::string_view separator) {
	return StringUtil::Join(input, input.size(), separator, [](std::string_view s) { return s; });
}

string StringUtil::Join(const set<string> &input, std::string_view separator) {
	// The result
	std::string result;

	auto it = input.begin();
	while (it != input.end()) {
		result += *it;
		it++;
		if (it == input.end()) {
			break;
		}
		result += separator;
	}
	return result;
}

string StringUtil::BytesToHumanReadableString(idx_t bytes, idx_t multiplier) {
	D_ASSERT(multiplier == 1000 || multiplier == 1024);
	idx_t array[6] = {};
	const char *unit[2][6] = {{"bytes", "KiB", "MiB", "GiB", "TiB", "PiB"}, {"bytes", "kB", "MB", "GB", "TB", "PB"}};

	const int sel = (multiplier == 1000);

	array[0] = bytes;
	for (idx_t i = 1; i < 6; i++) {
		array[i] = array[i - 1] / multiplier;
		array[i - 1] %= multiplier;
	}

	for (idx_t i = 5; i >= 1; i--) {
		if (array[i]) {
			// Map 0 -> 0 and (multiplier-1) -> 9
			idx_t fractional_part = (array[i - 1] * 10) / multiplier;
			return to_string(array[i]) + "." + to_string(fractional_part) + " " + unit[sel][i];
		}
	}

	return to_string(array[0]) + (bytes == 1 ? " byte" : " bytes");
}

string StringUtil::FormatTiming(double seconds) {
	if (seconds >= 1.0) {
		return StringUtil::Format("%.2fs", seconds);
	}
	if (seconds >= 0.001) {
		return StringUtil::Format("%.1fms", seconds * 1000.0);
	}
	return StringUtil::Format("%.0fµs", seconds * 1000000.0);
}

string StringUtil::StripOuterParens(string text) {
	while (text.size() >= 2 && text.front() == '(' && text.back() == ')') {
		idx_t depth = 0;
		bool in_quote = false;
		bool wraps = true;
		for (idx_t i = 0; i < text.size(); i++) {
			char c = text[i];
			if (c == '\'') {
				in_quote = !in_quote;
				continue;
			}
			if (in_quote) {
				continue;
			}
			if (c == '(') {
				depth++;
			} else if (c == ')') {
				depth--;
				if (depth == 0 && i + 1 != text.size()) {
					wraps = false;
					break;
				}
			}
		}
		if (!wraps || depth != 0 || in_quote) {
			break;
		}
		text = text.substr(1, text.size() - 2);
	}
	return text;
}

string StringUtil::TryParseFormattedBytes(const string &arg, idx_t &result) {
	// split based on the number/non-number
	idx_t idx = 0;
	while (StringUtil::CharacterIsSpace(arg[idx])) {
		idx++;
	}
	idx_t num_start = idx;
	while ((arg[idx] >= '0' && arg[idx] <= '9') || arg[idx] == '.' || arg[idx] == 'e' || arg[idx] == 'E' ||
	       arg[idx] == '-') {
		idx++;
	}
	if (idx == num_start) {
		return "Memory must have a number (e.g. 1GB)";
	}
	auto number = arg.substr(num_start, idx - num_start);

	// try to parse the number
	double limit;
	bool success = TryCast::Operation<string_t, double>(string_t(number.data(), number.size()), limit);
	if (!success) {
		return StringUtil::Format("Invalid memory limit: '%s'", number);
	}

	// now parse the memory limit unit (e.g. bytes, gb, etc)
	while (StringUtil::CharacterIsSpace(arg[idx])) {
		idx++;
	}
	idx_t start = idx;
	while (idx < arg.size() && !StringUtil::CharacterIsSpace(arg[idx])) {
		idx++;
	}

	if (limit < 0) {
		return "Memory cannot be negative";
	}

	string unit = StringUtil::Lower(arg.substr(start, idx - start));
	idx_t multiplier;
	if (unit == "byte" || unit == "bytes" || unit == "b") {
		multiplier = 1;
	} else if (unit == "kilobyte" || unit == "kilobytes" || unit == "kb" || unit == "k") {
		multiplier = 1000LL;
	} else if (unit == "megabyte" || unit == "megabytes" || unit == "mb" || unit == "m") {
		multiplier = 1000LL * 1000LL;
	} else if (unit == "gigabyte" || unit == "gigabytes" || unit == "gb" || unit == "g") {
		multiplier = 1000LL * 1000LL * 1000LL;
	} else if (unit == "terabyte" || unit == "terabytes" || unit == "tb" || unit == "t") {
		multiplier = 1000LL * 1000LL * 1000LL * 1000LL;
	} else if (unit == "kib") {
		multiplier = 1024LL;
	} else if (unit == "mib") {
		multiplier = 1024LL * 1024LL;
	} else if (unit == "gib") {
		multiplier = 1024LL * 1024LL * 1024LL;
	} else if (unit == "tib") {
		multiplier = 1024LL * 1024LL * 1024LL * 1024LL;
	} else {
		return StringUtil::Format("Unknown unit for memory: '%s' (expected: KB, MB, GB, TB for 1000^i units or KiB, "
		                          "MiB, GiB, TiB for 1024^i units)",
		                          unit);
	}

	// Make sure the result is not greater than `idx_t` max value
	constexpr double max_value = static_cast<double>(NumericLimits<idx_t>::Maximum());
	const double double_multiplier = static_cast<double>(multiplier);

	// double(idx_max) rounds up to 2^64, so the product itself has to be strictly below it
	const double bytes = double_multiplier * limit;
	if (!(bytes < max_value)) {
		return "Memory value out of range: value is too large";
	}

	result = LossyNumericCast<idx_t>(bytes);
	return string();
}

idx_t StringUtil::ParseFormattedBytes(const string &arg) {
	idx_t result;
	const string error = TryParseFormattedBytes(arg, result);
	if (!error.empty()) {
		throw InvalidInputException(error);
	}
	return result;
}

string StringUtil::Upper(std::string_view str) {
	return absl::AsciiStrToUpper(str);
}

string StringUtil::Lower(std::string_view str) {
	return absl::AsciiStrToLower(str);
}

string StringUtil::Title(std::string_view str) {
	string copy;
	bool first_character = true;
	for (auto c : str) {
		bool is_alpha = StringUtil::CharacterIsAlpha(c);
		if (is_alpha) {
			if (first_character) {
				copy += StringUtil::CharacterToUpper(c);
				first_character = false;
			} else {
				copy += StringUtil::CharacterToLower(c);
			}
		} else {
			first_character = true;
			copy += c;
		}
	}
	return copy;
}

bool StringUtil::IsLower(std::string_view str) {
	return absl::c_none_of(str, absl::ascii_isupper);
}

bool StringUtil::IsUpper(std::string_view str) {
	return absl::c_none_of(str, absl::ascii_islower);
}

bool StringUtil::CILessThan(std::string_view s1, std::string_view s2) {
	const auto size = std::min(s1.size(), s2.size());
	const auto r = absl::strings_internal::memcasecmp(s1.data(), s2.data(), size);
	return r != 0 ? r < 0 : s1.size() < s2.size();
}

idx_t StringUtil::CIFind(const vector<Identifier> &vector, const Identifier &search_string) {
	for (idx_t i = 0; i < vector.size(); i++) {
		if (vector[i] == search_string) {
			return i;
		}
	}
	return DConstants::INVALID_INDEX;
}

idx_t StringUtil::CIFind(const vector<string> &vector, std::string_view search_string) {
	for (idx_t i = 0; i < vector.size(); i++) {
		const auto &string = vector[i];
		if (CIEquals(string, search_string)) {
			return i;
		}
	}
	return DConstants::INVALID_INDEX;
}

vector<string> StringUtil::Split(std::string_view str, char delimiter) {
	vector<string> result = absl::StrSplit(str, delimiter);
	// getline semantics: interior empty fields are kept, but an empty input yields no field at all and a
	// trailing delimiter does not add one
	if (!result.empty() && result.back().empty()) {
		result.pop_back();
	}
	return result;
}

vector<string> StringUtil::Split(std::string_view input, std::string_view split) {
	vector<string> result = absl::StrSplit(input, split, absl::SkipEmpty());
	if (result.empty()) {
		result.emplace_back(input);
	}
	return result;
}

string StringUtil::Replace(string source, std::string_view from, std::string_view to) {
	if (from.empty()) {
		throw InternalException("Invalid argument to StringUtil::Replace - empty FROM");
	}
	if (source.empty() || from == to) {
		return source;
	}

	const auto from_length = from.length();
	const auto to_length = to.length();

	idx_t match_count = 0;
	idx_t start_pos = 0;
	while ((start_pos = source.find(from, start_pos)) != string::npos) {
		match_count++;
		start_pos += from_length;
	}
	if (match_count == 0) {
		return source;
	}

	string result;
	result.reserve(source.length() - match_count * from_length + match_count * to_length);

	idx_t last_pos = 0;
	start_pos = 0;
	while ((start_pos = source.find(from, start_pos)) != string::npos) {
		result.append(source, last_pos, start_pos - last_pos);
		result += to;
		start_pos += from_length;
		last_pos = start_pos;
	}
	result.append(source, last_pos, string::npos);
	return result;
}

vector<string> StringUtil::TopNStrings(vector<pair<string, double>> scores, idx_t n, double threshold) {
	if (scores.empty()) {
		return vector<string>();
	}
	sort(scores.begin(), scores.end(), [](const pair<string, double> &a, const pair<string, double> &b) -> bool {
		if (a.second != b.second) {
			return a.second > b.second;
		}
		return StringUtil::CILessThan(a.first, b.first);
	});
	vector<string> result;
	result.push_back(scores[0].first);
	for (idx_t i = 1; i < MinValue<idx_t>(scores.size(), n); i++) {
		if (scores[i].second < threshold) {
			break;
		}
		result.push_back(scores[i].first);
	}
	return result;
}

static double NormalizeScore(idx_t score, idx_t max_score) {
	return 1.0 - static_cast<double>(score) / static_cast<double>(max_score);
}

vector<string> StringUtil::TopNStrings(const vector<pair<string, idx_t>> &scores, idx_t n, idx_t threshold) {
	// obtain the max score to normalize
	idx_t max_score = threshold;
	for (auto &score : scores) {
		if (score.second > max_score) {
			max_score = score.second;
		}
	}

	// normalize
	vector<pair<string, double>> normalized_scores;
	for (auto &score : scores) {
		normalized_scores.push_back(make_pair(score.first, NormalizeScore(score.second, max_score)));
	}
	return TopNStrings(std::move(normalized_scores), n, NormalizeScore(threshold, max_score));
}

struct LevenshteinArray {
	LevenshteinArray(idx_t len1, idx_t len2) : len1(len1) {
		dist = make_unsafe_uniq_array<idx_t>(len1 * len2);
	}

	idx_t &Score(idx_t i, idx_t j) {
		return dist[GetIndex(i, j)];
	}

private:
	idx_t len1;
	unsafe_unique_array<idx_t> dist;

	idx_t GetIndex(idx_t i, idx_t j) {
		return j * len1 + i;
	}
};

// adapted from https://en.wikibooks.org/wiki/Algorithm_Implementation/Strings/Levenshtein_distance#C++
idx_t StringUtil::LevenshteinDistance(std::string_view s1_p, std::string_view s2_p, idx_t not_equal_penalty) {
	auto s1 = StringUtil::Lower(s1_p);
	auto s2 = StringUtil::Lower(s2_p);
	idx_t len1 = s1.size();
	idx_t len2 = s2.size();
	if (len1 == 0) {
		return len2;
	}
	if (len2 == 0) {
		return len1;
	}
	LevenshteinArray array(len1 + 1, len2 + 1);
	array.Score(0, 0) = 0;
	for (idx_t i = 0; i <= len1; i++) {
		array.Score(i, 0) = i;
	}
	for (idx_t j = 0; j <= len2; j++) {
		array.Score(0, j) = j;
	}
	for (idx_t i = 1; i <= len1; i++) {
		for (idx_t j = 1; j <= len2; j++) {
			// d[i][j] = std::min({ d[i - 1][j] + 1,
			//                      d[i][j - 1] + 1,
			//                      d[i - 1][j - 1] + (s1[i - 1] == s2[j - 1] ? 0 : 1) });
			auto equal = s1[i - 1] == s2[j - 1] ? 0 : not_equal_penalty;
			idx_t adjacent_score1 = array.Score(i - 1, j) + 1;
			idx_t adjacent_score2 = array.Score(i, j - 1) + 1;
			idx_t adjacent_score3 = array.Score(i - 1, j - 1) + equal;

			idx_t t = MinValue<idx_t>(adjacent_score1, adjacent_score2);
			array.Score(i, j) = MinValue<idx_t>(t, adjacent_score3);
		}
	}
	return array.Score(len1, len2);
}

idx_t StringUtil::SimilarityScore(std::string_view s1, std::string_view s2) {
	return LevenshteinDistance(s1, s2, 3);
}

double StringUtil::SimilarityRating(const Identifier &s1, const Identifier &s2) {
	return SimilarityRating(s1.GetIdentifierName(), s2.GetIdentifierName());
}

double StringUtil::SimilarityRating(std::string_view s1, std::string_view s2) {
	return duckdb_jaro_winkler::jaro_winkler_similarity(s1.data(), s1.data() + s1.size(), s2.data(),
	                                                    s2.data() + s2.size());
}

vector<string> StringUtil::TopNLevenshtein(const vector<string> &strings, std::string_view target, idx_t n,
                                           idx_t threshold) {
	vector<pair<string, idx_t>> scores;
	scores.reserve(strings.size());
	for (auto &str : strings) {
		if (target.size() < str.size()) {
			scores.emplace_back(str, SimilarityScore(str.substr(0, target.size()), target));
		} else {
			scores.emplace_back(str, SimilarityScore(str, target));
		}
	}
	return TopNStrings(scores, n, threshold);
}

vector<string> StringUtil::TopNJaroWinkler(const vector<string> &strings, const Identifier &target, idx_t n,
                                           double threshold) {
	return TopNJaroWinkler(strings, StringUtil::Lower(target.GetIdentifierName()), n, threshold);
}

vector<string> StringUtil::TopNJaroWinkler(const vector<string> &strings, std::string_view target, idx_t n,
                                           double threshold) {
	vector<pair<string, double>> scores;
	scores.reserve(strings.size());
	for (auto &str : strings) {
		scores.emplace_back(str, SimilarityRating(str, target));
	}
	return TopNStrings(scores, n, threshold);
}

string StringUtil::CandidatesMessage(const vector<string> &candidates, std::string_view candidate) {
	string result_str;
	if (!candidates.empty()) {
		result_str = absl::StrCat("\n", candidate, ": ");
		for (idx_t i = 0; i < candidates.size(); i++) {
			if (i > 0) {
				result_str += ", ";
			}
			result_str += "\"" + candidates[i] + "\"";
		}
	}
	return result_str;
}

string StringUtil::CandidatesErrorMessage(const vector<string> &strings, std::string_view target,
                                          std::string_view message_prefix, idx_t n) {
	auto closest_strings = StringUtil::TopNLevenshtein(strings, target, n);
	return StringUtil::CandidatesMessage(closest_strings, message_prefix);
}

//! Converts a single JSON value to its string representation: scalars become their literal value, nested
//! objects/arrays are re-serialized as a JSON string.
static string JSONValueToString(std::string_view json, JSONValue value) {
	switch (value.GetType()) {
	case JSONValueType::STRING:
		return value.GetString();
	case JSONValueType::BOOLEAN:
		return value.GetBoolean() ? "true" : "false";
	case JSONValueType::UNSIGNED_INTEGER:
		return to_string(value.GetUnsignedInteger());
	case JSONValueType::SIGNED_INTEGER:
		return to_string(value.GetSignedInteger());
	case JSONValueType::DOUBLE:
	case JSONValueType::RAW:
		return to_string(value.GetDouble());
	case JSONValueType::JSON_NULL:
		return "null";
	case JSONValueType::OBJECT:
	case JSONValueType::ARRAY:
		return value.ToString(JSONWriteFlags::ALLOW_INVALID_UNICODE);
	default:
		throw SerializationException("Failed to parse JSON string: %s", json);
	}
}

unordered_map<string, string> StringUtil::ParseJSONMap(std::string_view json, bool ignore_errors) {
	unordered_map<string, string> result;
	if (json.empty()) {
		return result;
	}
	JSONParseError error;
	auto doc = JSONDocument::TryParse(json.data(), json.size(), error, JSONReadFlags::ALLOW_INVALID_UNICODE);
	if (!doc) {
		if (ignore_errors) {
			return result;
		}
		throw SerializationException("Failed to parse JSON string: %s", json);
	}
	auto root = doc->GetRoot();
	if (!root.IsObject()) {
		if (ignore_errors) {
			return result;
		}
		throw SerializationException("Failed to parse JSON string: %s", json);
	}
	root.IterateObject([&](const string &key, JSONValue value) { result[key] = JSONValueToString(json, value); });
	return result;
}

string StringUtil::ToJSONMap(const unordered_map<string, string> &map) {
	JSONStringWriter writer(JSONWriteFlags::ALLOW_INVALID_UNICODE);
	writer.StartObject();
	for (auto &entry : map) {
		writer.Key(entry.first);
		writer.String(entry.second);
	}
	writer.EndObject();
	return writer.ToString();
}

string StringUtil::ValidateJSON(const char *data, const idx_t &len) {
	thread_local JSONTreeParser parser(JSON_TYPE_READ_FLAGS);
	JSONParseError error;
	if (!parser.IsValid(data, len, error)) {
		return StringUtil::Format("Malformed JSON at byte %lld of input: %s. Input: \"%s\"", error.position,
		                          error.message, string(data, len));
	}
	return string();
}

string StringUtil::ExceptionToJSONMap(ExceptionType type, std::string_view message,
                                      const unordered_map<string, string> &map) {
	D_ASSERT(map.find("exception_type") == map.end());
	D_ASSERT(map.find("exception_message") == map.end());

	JSONStringWriter writer(JSONWriteFlags::ALLOW_INVALID_UNICODE);
	writer.StartObject();
	writer.Key("exception_type");
	writer.String(Exception::ExceptionTypeToString(type));
	writer.Key("exception_message");
	writer.String(message);
	for (auto &entry : map) {
		writer.Key(entry.first);
		writer.String(entry.second);
	}
	writer.EndObject();
	return writer.ToString();
}

string StringUtil::GetFileName(std::string_view file_path) {
	idx_t pos = file_path.find_last_of("/\\");
	if (pos == string::npos) {
		return string(file_path);
	}
	auto end = file_path.size() - 1;

	// If the rest of the string is just slashes or dots, trim them
	if (file_path.find_first_not_of("/\\.", pos) == string::npos) {
		// Trim the trailing slashes and dots
		while (end > 0 && (file_path[end] == '/' || file_path[end] == '.' || file_path[end] == '\\')) {
			end--;
		}

		// Now find the next slash
		pos = file_path.find_last_of("/\\", end);
		if (pos == string::npos) {
			return string(file_path.substr(0, end + 1));
		}
	}

	return string(file_path.substr(pos + 1, end - pos));
}

string StringUtil::GetFileExtension(std::string_view file_name) {
	auto name = GetFileName(file_name);
	idx_t pos = name.find_last_of('.');
	// We dont consider e.g. `.gitignore` to have an extension
	if (pos == string::npos || pos == 0) {
		return "";
	}
	return name.substr(pos + 1);
}

string StringUtil::GetFileStem(std::string_view file_name) {
	auto name = GetFileName(file_name);
	if (name.size() > 1 && name[0] == '.') {
		return name;
	}
	idx_t pos = name.find_last_of('.');
	if (pos == string::npos) {
		return name;
	}
	return name.substr(0, pos);
}

string StringUtil::GetFilePath(std::string_view file_path) {
	// Trim the trailing slashes
	auto end = file_path.size() - 1;
	while (end > 0 && (file_path[end] == '/' || file_path[end] == '\\')) {
		end--;
	}

	auto pos = file_path.find_last_of("/\\", end);
	if (pos == string::npos) {
		return "";
	}

	while (pos > 0 && (file_path[pos] == '/' || file_path[pos] == '\\')) {
		pos--;
	}

	return string(file_path.substr(0, pos + 1));
}

struct URLEncodeLength {
	using RESULT_TYPE = idx_t;

	static void ProcessCharacter(idx_t &result, char) {
		result++;
	}

	static void ProcessHex(idx_t &result, const char *, idx_t) {
		result++;
	}
};

struct URLEncodeWrite {
	using RESULT_TYPE = char *;

	static void ProcessCharacter(char *&result, char c) {
		*result = c;
		result++;
	}

	static void ProcessHex(char *&result, const char *input, idx_t idx) {
		uint32_t hex_first = StringUtil::GetHexValue(input[idx + 1]);
		uint32_t hex_second = StringUtil::GetHexValue(input[idx + 2]);
		uint32_t hex_value = (hex_first << 4) + hex_second;
		ProcessCharacter(result, static_cast<char>(hex_value));
	}
};

template <class OP>
void URLEncodeInternal(const char *input, idx_t input_size, typename OP::RESULT_TYPE &result, bool encode_slash) {
	// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
	static const char *HEX_DIGIT = "0123456789ABCDEF";
	for (idx_t i = 0; i < input_size; i++) {
		char ch = input[i];
		if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' ||
		    ch == '-' || ch == '~' || ch == '.') {
			OP::ProcessCharacter(result, ch);
		} else if (ch == '/' && !encode_slash) {
			OP::ProcessCharacter(result, ch);
		} else {
			OP::ProcessCharacter(result, '%');
			OP::ProcessCharacter(result, HEX_DIGIT[static_cast<unsigned char>(ch) >> 4]);
			OP::ProcessCharacter(result, HEX_DIGIT[static_cast<unsigned char>(ch) & 15]);
		}
	}
}

idx_t StringUtil::URLEncodeSize(const char *input, idx_t input_size, bool encode_slash) {
	idx_t result_length = 0;
	URLEncodeInternal<URLEncodeLength>(input, input_size, result_length, encode_slash);
	return result_length;
}

void StringUtil::URLEncodeBuffer(const char *input, idx_t input_size, char *output, bool encode_slash) {
	URLEncodeInternal<URLEncodeWrite>(input, input_size, output, encode_slash);
}

string StringUtil::URLEncode(std::string_view input, bool encode_slash) {
	idx_t result_size = URLEncodeSize(input.data(), input.size(), encode_slash);
	auto result_data = make_uniq_array<char>(result_size);
	URLEncodeBuffer(input.data(), input.size(), result_data.get(), encode_slash);
	return string(result_data.get(), result_size);
}

template <class OP>
void URLDecodeInternal(const char *input, idx_t input_size, typename OP::RESULT_TYPE &result, bool plus_to_space) {
	for (idx_t i = 0; i < input_size; i++) {
		char ch = input[i];
		if (plus_to_space && ch == '+') {
			OP::ProcessCharacter(result, ' ');
		} else if (ch == '%' && i + 2 < input_size && StringUtil::CharacterIsHex(input[i + 1]) &&
		           StringUtil::CharacterIsHex(input[i + 2])) {
			OP::ProcessHex(result, input, i);
			i += 2;
		} else {
			OP::ProcessCharacter(result, ch);
		}
	}
}

idx_t StringUtil::URLDecodeSize(const char *input, idx_t input_size, bool plus_to_space) {
	idx_t result_length = 0;
	URLDecodeInternal<URLEncodeLength>(input, input_size, result_length, plus_to_space);
	return result_length;
}

void StringUtil::URLDecodeBuffer(const char *input, idx_t input_size, char *output, bool plus_to_space) {
	char *output_start = output;
	URLDecodeInternal<URLEncodeWrite>(input, input_size, output, plus_to_space);
	if (!Utf8Proc::IsValid(output_start, NumericCast<idx_t>(output - output_start))) {
		throw InvalidInputException("Failed to decode string \"%s\" using URL decoding - decoded value is invalid UTF8",
		                            string(input, input_size));
	}
}

void StringUtil::SkipBOM(const char *buffer_ptr, const idx_t &buffer_size, idx_t &buffer_pos) {
	if (buffer_pos == 0 && StartsWithBOM(std::string_view(buffer_ptr, buffer_size))) {
		buffer_pos = 3;
	}
}

string StringUtil::URLDecode(std::string_view input, bool plus_to_space) {
	idx_t result_size = URLDecodeSize(input.data(), input.size(), plus_to_space);
	auto result_data = make_uniq_array<char>(result_size);
	URLDecodeBuffer(input.data(), input.size(), result_data.get(), plus_to_space);
	return string(result_data.get(), result_size);
}

uint32_t StringUtil::StringToEnum(const EnumStringLiteral enum_list[], idx_t enum_count, const char *enum_name,
                                  std::string_view str_value) {
	for (idx_t i = 0; i < enum_count; i++) {
		if (CIEquals(enum_list[i].string, str_value)) {
			return enum_list[i].number;
		}
	}
	// string to enum conversion failed - generate candidates
	vector<string> candidates;
	for (idx_t i = 0; i < enum_count; i++) {
		candidates.push_back(enum_list[i].string);
	}
	auto closest_values = TopNJaroWinkler(candidates, str_value);
	auto message = CandidatesMessage(closest_values, "Candidates");
	throw NotImplementedException("Enum value: unrecognized value \"%s\" for enum \"%s\"\n%s", str_value, enum_name,
	                              message);
}

const char *StringUtil::EnumToString(const EnumStringLiteral enum_list[], idx_t enum_count, const char *enum_name,
                                     uint32_t enum_value) {
	for (idx_t i = 0; i < enum_count; i++) {
		if (enum_list[i].number == enum_value) {
			return enum_list[i].string;
		}
	}
	throw NotImplementedException("Enum value: unrecognized enum value \"%d\" for enum \"%s\"", enum_value, enum_name);
}

} // namespace duckdb
