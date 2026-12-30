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

#include <stdint.h>

#include <string>

#include "iresearch/types/string_type.hpp"

namespace duckdb {

class StringHeap;
class ArenaAllocator;

struct bignum_t {
  string_t data;

  bignum_t() : data() {}

  explicit bignum_t(const string_t& data) : data(data) {}

  bignum_t(const bignum_t& rhs) = default;
  bignum_t(bignum_t&& other) = default;
  bignum_t& operator=(const bignum_t& rhs) = default;
  bignum_t& operator=(bignum_t&& rhs) = default;
};

enum AbsoluteNumberComparison : uint8_t {
  // If number is equal
  EQUAL = 0,
  // If compared number is greater
  GREATER = 1,
  // If compared number is smaller
  SMALLER = 2,
};

struct BignumIntermediate {
  BignumIntermediate() : is_negative(false), size(0), data(nullptr) {}
  explicit BignumIntermediate(const bignum_t& value);
  //! Information on the header
  bool is_negative;
  uint32_t size;
  //! The actual data
  data_ptr_t data;
  //! If the absolute number is  bigger than the absolute rhs
  //! 1 = true, 0 = equal, -1 = false
  AbsoluteNumberComparison IsAbsoluteBigger(
    const BignumIntermediate& rhs) const;
  //! Get the absolute value of a byte
  uint8_t GetAbsoluteByte(int64_t index) const;
  //! Initializes our bignum to 0 and 1 byte
  void Initialize(ArenaAllocator& allocator);
  //! If necessary, we reallocate our intermediate to the next power of 2.
  void Reallocate(ArenaAllocator& allocator, idx_t min_size);
  static uint32_t GetStartDataPos(data_ptr_t data, idx_t size,
                                  bool is_negative);
  uint32_t GetStartDataPos() const {
    return GetStartDataPos(data, size, is_negative);
  }
  //! In case we have unnecessary extra 0's or 1's in our bignum we trim them
  static idx_t Trim(data_ptr_t data, uint32_t& size, bool is_negative);
  //! Add a BignumIntermediate to another BignumIntermediate, equivalent of a +=
  void AddInPlace(ArenaAllocator& allocator, const BignumIntermediate& rhs);
  //! Adds two BignumIntermediates and returns a string_t result, equivalent of
  //! a +
  static string_t Add(StringHeap& heap, const BignumIntermediate& lhs,
                      const BignumIntermediate& rhs);
  //! Negates a value, e.g., -x
  string_t Negate(StringHeap& heap) const;
  void NegateInPlace();
  //! Exports to a bignum, either arena allocated
  bignum_t ToBignum(ArenaAllocator& allocator) const;
  //! Check if an over/underflow has occurred
  static bool OverOrUnderflow(data_ptr_t data, idx_t size, bool is_negative);
  bool OverOrUnderflow() const {
    return OverOrUnderflow(data, size, is_negative);
  }
};

}  // namespace duckdb
