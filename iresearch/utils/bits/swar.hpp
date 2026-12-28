////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/internal/endian.h>

#include <bit>
#include <string_view>

#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

//! SWAR primitives over the eight bytes of a uint64_t, the masks flag a byte by
//! setting its high bit
struct SwarWord {
  static constexpr idx_t SIZE = sizeof(uint64_t);
  static constexpr uint64_t LSB = 0x0101010101010101ULL;
  static constexpr uint64_t MSB = 0x8080808080808080ULL;
  static constexpr uint64_t LOW7 = 0x7F7F7F7F7F7F7F7FULL;

  //! A word with every byte set to `byte`
  static inline uint64_t Repeat(uint8_t byte) { return LSB * byte; }

  //! Flags every byte of `word` that is zero, exact for all byte values
  static inline uint64_t ZeroBytes(uint64_t word) {
    return ~(((word & LOW7) + LOW7) | word) & MSB;
  }

  //! Flags every zero byte of `word` and possibly bytes above one, cheaper than
  //! ZeroBytes for callers that verify
  static inline uint64_t MaybeZeroBytes(uint64_t word) {
    return (word - LSB) & ~word & MSB;
  }

  //! Whether no byte of `word` has its high bit set
  static inline bool IsAscii(uint64_t word) { return (word & MSB) == 0; }

  //! Sums up the individual bytes of `word`, only valid if the sum does not
  //! exceed 255
  static inline idx_t SumBytes(uint64_t word) {
    return static_cast<idx_t>((word * LSB) >> 56);
  }

  //! The number of flagged bytes in a mask
  static inline idx_t CountFlagged(uint64_t mask) {
    // every flagged byte has its high bit set, shifted down each byte is a zero
    // or a one
    return SumBytes(mask >> 7);
  }

  //! The index (in memory order) of the first flagged byte in a mask
  static inline idx_t FirstFlagged(uint64_t mask) {
    if constexpr (std::endian::native == std::endian::big) {
      return std::countl_zero(mask) / 8;
    } else {
      return std::countr_zero(mask) / 8;
    }
  }

  //! Packs the flags of a mask into the low eight bits, byte i (in memory
  //! order) to bit i
  static inline uint64_t PackFlags(uint64_t mask) {
    return ((absl::little_endian::ToHost64(mask) >> 7) * PACK_MULTIPLIER) >> 56;
  }

 private:
  //! Moves the flag of byte i to bit 56 + i
  static constexpr uint64_t PACK_MULTIPLIER = 0x0102040810204080ULL;
};

struct SwarEnds {
  static constexpr idx_t MAX_TEXT_SIZE = 2 * SwarWord::SIZE;

  explicit SwarEnds(std::string_view text) {
    if (text.size() >= sizeof(uint64_t)) {
      LoadEnds<uint64_t>(text);
    } else if (text.size() >= sizeof(uint32_t)) {
      LoadEnds<uint32_t>(text);
    } else if (text.size() >= sizeof(uint16_t)) {
      LoadEnds<uint16_t>(text);
    } else if (!text.empty()) {
      LoadEnds<uint8_t>(text);
    }
  }

  uint64_t head = 0;
  uint64_t tail = 0;

 private:
  template<typename T>
  void LoadEnds(std::string_view text) {
    const auto begin = const_data_ptr_cast(text.data());
    head = Load<T>(begin);
    tail = Load<T>(begin + text.size() - sizeof(T));
  }
};

}  // namespace duckdb
