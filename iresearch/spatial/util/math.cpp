#include "iresearch/spatial/util/math.hpp"
#include "iresearch/common/assert.hpp"
#include "iresearch/common/number_text.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

#if SPATIAL_USE_GEOS
// We've got this exposed upstream, we just need to wait for the next release
extern "C" int geos_d2sfixed_buffered_n(double f, uint32_t precision, char *result);

template <class T>
static void FormatDouble(T &buffer, double d, int32_t precision) {
	D_ASSERT(precision >= 0 && precision <= 15);
	char buf[512];
	auto len = geos_d2sfixed_buffered_n(d, 15, buf);
	buffer.insert(buffer.end(), buf, buf + len);
}

void MathUtil::format_coord(double x, double y, std::vector<char> &buffer, int32_t precision) {
	D_ASSERT(precision >= 0 && precision <= 15);
	FormatDouble(buffer, x, precision);
	buffer.push_back(' ');
	FormatDouble(buffer, y, precision);
}

void MathUtil::format_coord(double d, std::vector<char> &buffer, int32_t precision) {
	FormatDouble(buffer, d, precision);
}

std::string MathUtil::format_coord(double d) {
	std::string result;
	FormatDouble(result, d, 15);
	return result;
}

std::string MathUtil::format_coord(double x, double y) {
	std::string result;
	FormatDouble(result, x, 15);
	result.push_back(' ');
	FormatDouble(result, y, 15);
	return result;
}

std::string MathUtil::format_coord(double x, double y, double zm) {
	std::string result;
	FormatDouble(result, x, 15);
	result.push_back(' ');
	FormatDouble(result, y, 15);
	result.push_back(' ');
	FormatDouble(result, zm, 15);
	return result;
}

std::string MathUtil::format_coord(double x, double y, double z, double m) {
	std::string result;
	FormatDouble(result, x, 15);
	result.push_back(' ');
	FormatDouble(result, y, 15);
	result.push_back(' ');
	FormatDouble(result, z, 15);
	result.push_back(' ');
	FormatDouble(result, m, 15);
	return result;
}

#else

static std::string FormatTrimmed(double d, int32_t precision) {
	if (d == 0) {
		d = 0;
	}
	char buf[NumberText::FixedSize(15)];
	std::string str(buf, NumberText::WriteFixed(d, precision, buf) - buf);
	const auto dot = str.find('.');
	if (dot == std::string::npos) {
		return str;
	}
	auto last = str.find_last_not_of('0');
	if (last == dot) {
		last--;
	}
	str.erase(last + 1);
	return str;
}

void MathUtil::format_coord(double x, double y, std::vector<char> &buffer, int32_t precision) {
	format_coord(x, buffer, precision);
	buffer.push_back(' ');
	format_coord(y, buffer, precision);
}

void MathUtil::format_coord(double d, std::vector<char> &buffer, int32_t precision) {
	D_ASSERT(precision >= 0 && precision <= 15);
	const auto str = FormatTrimmed(d, precision);
	buffer.insert(buffer.end(), str.c_str(), str.c_str() + str.size());
}

static std::string FormatShortest(double d) {
	if (d == 0) {
		d = 0;
	}
	char buf[NumberText::SLACK];
	const std::string_view str(buf, NumberText::WriteFloat<NumberText::DuckDB>(d, buf) - buf);
	const auto dot = str.find('.');
	if (dot != std::string_view::npos && str.find('e') == std::string_view::npos && str.size() - dot - 1 > 15) {
		return FormatTrimmed(d, 15);
	}
	return std::string(str);
}

std::string MathUtil::format_coord(double d) {
	return FormatShortest(d);
}

std::string MathUtil::format_coord(double x, double y) {
	return absl::StrCat(FormatShortest(x), " ", FormatShortest(y));
}

std::string MathUtil::format_coord(double x, double y, double zm) {
	return absl::StrCat(FormatShortest(x), " ", FormatShortest(y), " ", FormatShortest(zm));
}

std::string MathUtil::format_coord(double x, double y, double z, double m) {
	return absl::StrCat(FormatShortest(x), " ", FormatShortest(y), " ", FormatShortest(z), " ", FormatShortest(m));
}

#endif

} // namespace duckdb
