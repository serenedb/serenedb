////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/projection_index.hpp"
#include "iresearch/common/table_index.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/datetime.hpp"

namespace duckdb {

struct string_t;
struct interval_t;  // NOLINT

//! Combine two hashes by XORing them
inline hash_t CombineHash(hash_t left, hash_t right) { return left ^ right; }

#ifdef DUCKDB_HASH_ZERO
template<typename T>
hash_t Hash(T value) {
  return 0;
}

hash_t Hash(const char* val, size_t size);
hash_t Hash(uint8_t* val, size_t size);
#else
//! Efficient hash function that maximizes the avalanche effect and minimizes
//! bias See: https://nullprogram.com/blog/2018/07/31/
inline hash_t MurmurHash64(uint64_t x) {
  x ^= x >> 32;
  x *= 0xd6e8feb86659fd93U;
  x ^= x >> 32;
  x *= 0xd6e8feb86659fd93U;
  x ^= x >> 32;
  return x;
}

inline hash_t MurmurHash32(uint32_t x) { return MurmurHash64(x); }

template<typename T>
hash_t Hash(T value) {
  return MurmurHash32(static_cast<uint32_t>(value));
}

template<>
inline hash_t Hash(uint64_t val) {
  return MurmurHash64(val);
}
template<>
inline hash_t Hash(int64_t val) {
  return MurmurHash64(static_cast<uint64_t>(val));
}
template<>
inline hash_t Hash(TableIndex val) {
  return MurmurHash64(val.index);
}
template<>
inline hash_t Hash(ProjectionIndex val) {
  return MurmurHash64(val.GetIndexUnsafe());
}
template<>
inline hash_t Hash(hugeint_t val) {
  return MurmurHash64(val.lower) ^
         MurmurHash64(static_cast<uint64_t>(val.upper));
}
template<>
inline hash_t Hash(uhugeint_t val) {
  return MurmurHash64(val.lower) ^ MurmurHash64(val.upper);
}
template<>
hash_t Hash(float val);
template<>
hash_t Hash(double val);
template<>
hash_t Hash(const char* val);
template<>
hash_t Hash(string_t val);
template<>
hash_t Hash(interval_t val);
template<>
hash_t Hash(dtime_tz_t val);
hash_t Hash(const char* val, size_t size);
hash_t Hash(uint8_t* val, size_t size);
#endif

}  // namespace duckdb
