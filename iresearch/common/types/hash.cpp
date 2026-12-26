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

#include "iresearch/common/types/hash.hpp"

#include <absl/base/internal/endian.h>

#include <cmath>
#include <functional>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/uhugeint.hpp"

namespace duckdb {

#ifdef DUCKDB_HASH_ZERO
hash_t Hash(const char* val, size_t size) { return 0; }

hash_t Hash(uint8_t* val, size_t size) { return 0; }
#else
template<>
hash_t Hash(hugeint_t val) {
  return MurmurHash64(val.lower) ^
         MurmurHash64(static_cast<uint64_t>(val.upper));
}

template<>
hash_t Hash(uhugeint_t val) {
  return MurmurHash64(val.lower) ^ MurmurHash64(val.upper);
}

template<typename T>
struct FloatingPointEqualityTransform {
  static void OP(T& val) {
    if (val == (T)0.0) {
      // Turn negative zero into positive zero
      val = (T)0.0;
    } else if (std::isnan(val)) {
      val = std::numeric_limits<T>::quiet_NaN();
    }
  }
};

template<>
hash_t Hash(float val) {
  static_assert(sizeof(float) == sizeof(uint32_t), "");
  FloatingPointEqualityTransform<float>::OP(val);
  uint32_t uval = Load<uint32_t>(const_data_ptr_cast(&val));
  return MurmurHash64(uval);
}

template<>
hash_t Hash(double val) {
  static_assert(sizeof(double) == sizeof(uint64_t), "");
  FloatingPointEqualityTransform<double>::OP(val);
  uint64_t uval = Load<uint64_t>(const_data_ptr_cast(&val));
  return MurmurHash64(uval);
}

template<>
hash_t Hash(interval_t val) {
  int64_t months, days, micros;
  val.Normalize(months, days, micros);
  return Hash(days) ^ Hash(months) ^ Hash(micros);
}

template<>
hash_t Hash(dtime_tz_t val) {
  return Hash(val.bits);
}

template<>
hash_t Hash(const char* str) {
  return Hash(str, strlen(str));
}

template<bool AT_LEAST_8_BYTES = false>
hash_t HashBytes(const_data_ptr_t ptr, const idx_t len) noexcept {
  // This seed slightly improves bit distribution, taken from here:
  // https://github.com/martinus/robin-hood-hashing/blob/3.11.5/LICENSE
  // MIT License Copyright (c) 2018-2021 Martin Ankerl
  hash_t h = 0xe17a1465U ^ (len * 0xc6a4a7935bd1e995U);

  // Hash/combine in blocks of 8 bytes
  const auto remainder = len & 7U;
  for (const auto end = ptr + len - remainder; ptr != end; ptr += 8U) {
    h ^= absl::little_endian::Load64(ptr);
    h *= 0xd6e8feb86659fd93U;
  }

  if (remainder != 0) {
    if (AT_LEAST_8_BYTES) {
      D_ASSERT(len >= 8);
      // Load remaining (<8) bytes (with a Load instead of a memcpy)
      const auto inv_rem = 8U - remainder;
      const auto hr =
        absl::little_endian::Load64(ptr - inv_rem) >> (inv_rem * 8U);

      h ^= hr;
      h *= 0xd6e8feb86659fd93U;
    } else {
      // Load remaining (<8) bytes (with a memcpy)
      hash_t hr = 0;
      memcpy(&hr, ptr, remainder);
      hr = absl::little_endian::ToHost64(hr);

      h ^= hr;
      h *= 0xd6e8feb86659fd93U;
    }
  }

  // Finalize
  return Hash(h);
}

template<>
hash_t Hash(string_t val) {
  // If the string is inlined, we can do a branchless hash
  if (val.IsInlined()) {
    // This seed slightly improves bit distribution, taken from here:
    // https://github.com/martinus/robin-hood-hashing/blob/3.11.5/LICENSE
    // MIT License Copyright (c) 2018-2021 Martin Ankerl
    hash_t h = 0xe17a1465U ^ (val.GetSize() * 0xc6a4a7935bd1e995U);
    const auto [head, tail] = val.GetInlinedWords();

    // Hash/combine the first 8-byte block
    if (!val.Empty()) {
      h ^= head;
      h *= 0xd6e8feb86659fd93U;
    }

    // Hash/combine the remaining 4 bytes
    if (val.GetSize() > sizeof(hash_t)) {
      h ^= tail;
      h *= 0xd6e8feb86659fd93U;
    }

    // Finalize
    h = Hash(h);

    // This is just an optimization. It should not change the result
    D_ASSERT(h == Hash(val.GetData(), val.GetSize()));

    return h;
  }
  return HashBytes<true>(const_data_ptr_cast(val.GetData()), val.GetSize());
}

template<>
hash_t Hash(char* val) {
  return Hash<const char*>(val);
}

hash_t Hash(const char* val, size_t size) {
  return HashBytes(const_data_ptr_cast(val), size);
}

hash_t Hash(uint8_t* val, size_t size) {
  return HashBytes(const_data_ptr_cast(val), size);
}
#endif

}  // namespace duckdb
