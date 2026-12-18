//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/bswap.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <bit>
#include <cstdint>
#include <type_traits>

namespace duckdb {

static_assert(std::endian::native == std::endian::little, "SereneDB builds only for little-endian platforms");

template <class T>
inline T BSwap(T x) {
	if constexpr (std::is_floating_point_v<T>) {
		using Bits = std::conditional_t<sizeof(T) == sizeof(uint32_t), uint32_t, uint64_t>;
		return std::bit_cast<T>(std::byteswap(std::bit_cast<Bits>(x)));
	} else {
		return std::byteswap(x);
	}
}

template <class T>
inline T BSwapIfLE(T x) {
	if constexpr (std::endian::native == std::endian::little) {
		return BSwap(x);
	} else {
		return x;
	}
}

template <class T>
inline T BSwapIfBE(T x) {
	if constexpr (std::endian::native == std::endian::big) {
		return BSwap(x);
	} else {
		return x;
	}
}

} // namespace duckdb
