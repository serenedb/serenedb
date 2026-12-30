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

#include <cstdint>

namespace duckdb {

//! a saner size_t for loop indices etc
using idx_t = uint64_t;

//! The type used for row identifiers
using row_t = int64_t;

//! The type used for hashes
using hash_t = uint64_t;

//! data pointers
using data_t = uint8_t;
using data_ptr_t = data_t*;
using const_data_ptr_t = const data_t*;

//! Type used for the selection vector
using sel_t = uint32_t;

//! Type used to identify connections
using connection_t = idx_t;

//! Type used for column identifiers
using column_t = idx_t;
//! Type used for storage (column) identifiers
using storage_t = idx_t;

template<typename SRC>
data_ptr_t data_ptr_cast(SRC* src) {  // NOLINT: naming
  return reinterpret_cast<data_ptr_t>(src);
}

template<typename SRC>
const_data_ptr_t const_data_ptr_cast(const SRC* src) {  // NOLINT: naming
  return reinterpret_cast<const_data_ptr_t>(src);
}

template<typename SRC>
char* char_ptr_cast(SRC* src) {  // NOLINT: naming
  return reinterpret_cast<char*>(src);
}

template<typename SRC>
const char* const_char_ptr_cast(const SRC* src) {  // NOLINT: naming
  return reinterpret_cast<const char*>(src);
}

template<typename SRC>
const unsigned char* const_uchar_ptr_cast(const SRC* src) {  // NOLINT: naming
  return reinterpret_cast<const unsigned char*>(src);
}

template<typename SRC>
uintptr_t CastPointerToValue(SRC* src) {
  return reinterpret_cast<uintptr_t>(src);
}

template<typename SRC>
uint64_t cast_pointer_to_uint64(SRC* src) {
  return static_cast<uint64_t>(reinterpret_cast<uintptr_t>(src));
}

template<typename SRC = data_t>
SRC* cast_uint64_to_pointer(uint64_t value) {
  return reinterpret_cast<SRC*>(static_cast<uintptr_t>(value));
}

}  // namespace duckdb
