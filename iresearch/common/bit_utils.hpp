//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/bit_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/typedefs.hpp"

#include <array>
#include <cstdint>

namespace duckdb {

static constexpr auto SET_BIT_POSITIONS = [] {
	std::array<std::array<uint8_t, 8>, 256> positions {};
	for (idx_t byte = 0; byte < 256; byte++) {
		idx_t count = 0;
		for (uint8_t bit = 0; bit < 8; bit++) {
			if ((byte >> bit) & 1) {
				positions[byte][count++] = bit;
			}
		}
	}
	return positions;
}();

} // namespace duckdb
