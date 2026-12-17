#include "iresearch/formats/byte_escaper.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

ByteSet::ByteSet(std::string_view bytes) {
	for (const char byte : bytes) {
		Add(byte);
	}
}

void ByteSet::Add(char byte) {
	AddRange(byte, byte);
}

void ByteSet::AddRange(char first, char last) {
	Members next = members;
	for (unsigned value = static_cast<uint8_t>(first); value <= static_cast<uint8_t>(last); value++) {
		next[value >> 4] = static_cast<uint16_t>(next[value >> 4] | (1U << (value & 0x0F)));
	}
	Build(next);
	members = next;
}

void ByteSet::Build(const Members &next) {
	uint16_t groups[8];
	idx_t count = 0;
	uint8_t next_low[16] = {};
	uint8_t next_high[16] = {};
	for (idx_t nibble = 0; nibble < 16; nibble++) {
		const uint16_t lows = next[nibble];
		if (!lows) {
			continue;
		}
		idx_t group = 0;
		while (group < count && groups[group] != lows) {
			group++;
		}
		if (group == count) {
			if (count == 8) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
				                ERR_MSG("ByteSet holds at most eight different low-nibble patterns"));
			}
			groups[count++] = lows;
			for (idx_t value = 0; value < 16; value++) {
				if ((lows >> value) & 1) {
					next_low[value] = static_cast<uint8_t>(next_low[value] | (1U << group));
				}
			}
		}
		next_high[nibble] = static_cast<uint8_t>(1U << group);
	}
	memcpy(low, next_low, sizeof(low));
	memcpy(high, next_high, sizeof(high));
}

idx_t ByteSet::Find(std::string_view field, idx_t from) const {
	return FindSpecial(field, from, *this);
}

} // namespace duckdb
