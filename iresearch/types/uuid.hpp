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

#include <array>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"

namespace duckdb {

class RandomEngine;

//! The BaseUUID class contains UUID related common and util functions.
class BaseUUID {
 public:
  constexpr static const uint8_t STRING_SIZE = 36;
  //! Convert a uuid string to a hugeint object
  static bool FromString(std::string_view str, hugeint_t& result,
                         bool strict = false);
  //! Convert a uuid string to a hugeint object
  static bool FromCString(const char* str, idx_t len, hugeint_t& result) {
    return FromString(std::string_view(str, len), result);
  }
  //! Convert a hugeint object to a uuid style string
  static void ToString(hugeint_t input, char* buf);
  static void BytesToString(const uint8_t* bytes, char* buf);

  //! Convert a uhugeint_t object to a uuid value
  static hugeint_t FromUHugeint(uhugeint_t input);
  //! Convert a uuid value to a uhugeint_t object
  static uhugeint_t ToUHugeint(hugeint_t input);

  //! Convert 16-byte binary data to UUID (hugeint_t)
  static hugeint_t FromBlob(const_data_ptr_t input) {
    hugeint_t result;
    result.upper = static_cast<int64_t>(absl::big_endian::Load64(input) ^
                                        (uint64_t(1) << 63));
    result.lower = absl::big_endian::Load64(input + sizeof(uint64_t));
    return result;
  }
  //! Convert UUID (hugeint_t) to 16-byte binary data
  static void ToBlob(hugeint_t input, data_ptr_t output);

  //! Convert a hugeint object to a uuid style string
  static std::string ToString(hugeint_t input) {
    char buff[STRING_SIZE];
    ToString(input, buff);
    return std::string(buff, STRING_SIZE);
  }

  static hugeint_t FromString(std::string_view str) {
    hugeint_t result;
    FromString(str, result);
    return result;
  }

 protected:
  //! Util function, which converts uint8_t array to hugeint_t.
  static hugeint_t Convert(const std::array<uint8_t, 16>& bytes);
};

//! The UUIDv4 class contains static operations for the UUIDv4 type
class UUID : public BaseUUID {
 public:
  //! Generate a random UUID v4 value.
  static hugeint_t GenerateRandomUUID(RandomEngine& engine);
  static hugeint_t GenerateRandomUUID();
  static void GenerateRandomUUIDs(RandomEngine& engine, hugeint_t* uuids,
                                  idx_t count);
};

using UUIDv4 = UUID;

//! The UUIDv7 class contains static operations for the UUIDv7 type.
class UUIDv7 : public BaseUUID {
 public:
  //! Generate a random UUID v7 value.
  static hugeint_t GenerateRandomUUID(RandomEngine& engine);
  static hugeint_t GenerateRandomUUID(RandomEngine& engine, int64_t unix_ts_ms);
  static hugeint_t GenerateRandomUUID();
};

}  // namespace duckdb
