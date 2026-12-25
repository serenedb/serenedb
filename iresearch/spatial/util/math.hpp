#pragma once

#include <limits>
#include <cmath>
#include <string>
#include <vector>

namespace duckdb {

struct MathUtil {

	static std::string format_coord(double d);
	static std::string format_coord(double x, double y);
	static std::string format_coord(double x, double y, double z);
	static std::string format_coord(double x, double y, double z, double m);
	static void format_coord(double d, std::vector<char> &buffer, int32_t precision = 15);
	static void format_coord(double x, double y, std::vector<char> &buffer, int32_t precision = 15);

	static inline float DoubleToFloatDown(double d) {
		if (d > static_cast<double>(std::numeric_limits<float>::max())) {
			return std::numeric_limits<float>::max();
		}
		if (d <= static_cast<double>(std::numeric_limits<float>::lowest())) {
			return std::numeric_limits<float>::lowest();
		}

		auto f = static_cast<float>(d);
		if (static_cast<double>(f) <= d) {
			return f;
		}
		return std::nextafter(f, std::numeric_limits<float>::lowest());
	}

	static inline float DoubleToFloatUp(double d) {
		if (d >= static_cast<double>(std::numeric_limits<float>::max())) {
			return std::numeric_limits<float>::max();
		}
		if (d < static_cast<double>(std::numeric_limits<float>::lowest())) {
			return std::numeric_limits<float>::lowest();
		}

		auto f = static_cast<float>(d);
		if (static_cast<double>(f) >= d) {
			return f;
		}
		return std::nextafter(f, std::numeric_limits<float>::max());
	}
};

} // namespace duckdb