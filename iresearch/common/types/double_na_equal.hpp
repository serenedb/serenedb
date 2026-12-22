//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/double_na_equal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/hash.hpp"
#include <cmath>
#include <utility>

namespace duckdb {

// special double/float class to deal with dictionary encoding and NaN equality
struct double_na_equal {
	double_na_equal() : val(0) {
	}
	explicit double_na_equal(const double val_p) : val(val_p) {
	}
	// NOLINTNEXTLINE: allow implicit conversion to double
	operator double() const {
		return val;
	}

	bool operator==(const double &right) const {
		if (std::isnan(val) && std::isnan(right)) {
			return true;
		}
		return val == right;
	}

	bool operator!=(const double &right) const {
		return !(*this == right);
	}

	template <typename H>
	friend H AbslHashValue(H state, const double_na_equal &value) {
		return H::combine(std::move(state), WordOf(value.val));
	}

	double val;
};

struct float_na_equal {
	float_na_equal() : val(0) {
	}
	explicit float_na_equal(const float val_p) : val(val_p) {
	}
	// NOLINTNEXTLINE: allow implicit conversion to float
	operator float() const {
		return val;
	}

	bool operator==(const float &right) const {
		if (std::isnan(val) && std::isnan(right)) {
			return true;
		}
		return val == right;
	}

	bool operator!=(const float &right) const {
		return !(*this == right);
	}

	template <typename H>
	friend H AbslHashValue(H state, const float_na_equal &value) {
		return H::combine(std::move(state), WordOf(value.val));
	}

	float val;
};

} // namespace duckdb
