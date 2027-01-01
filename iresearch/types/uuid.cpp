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

#include "iresearch/types/uuid.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/strip.h>

#include <array>
#include <chrono>
#include <cstring>

#include "iresearch/utils/bits/digits.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/random_engine.hpp"

namespace duckdb {

//////////////////
// Base UUID
//////////////////
static bool TryFromDigits(const char* digits, hugeint_t& result) {
  std::array<data_t, sizeof(hugeint_t)> bytes;
  const std::string_view hex{digits, 2 * bytes.size()};
  if (irs::HexToBytes(hex, bytes.data()) != hex.size()) {
    return false;
  }
  result = BaseUUID::FromBlob(bytes.data());
  return true;
}

bool BaseUUID::FromString(std::string_view str, hugeint_t& result,
                          bool strict) {
  if (str.size() == STRING_SIZE && str[8] == '-' && str[13] == '-' &&
      str[18] == '-' && str[23] == '-') {
    const auto four_digits = [&](idx_t at) {
      return uint64_t(absl::little_endian::Load32(str.data() + at));
    };
    const irs::simd::U64x4 digits = {
      absl::little_endian::Load64(str.data()),
      four_digits(9) | four_digits(14) << 32,
      four_digits(19) | four_digits(24) << 32,
      absl::little_endian::Load64(str.data() + 28)};
    return TryFromDigits(reinterpret_cast<const char*>(&digits), result);
  }
  if (strict) {
    return false;
  }
  if (absl::ConsumePrefix(&str, "{") && !absl::ConsumeSuffix(&str, "}")) {
    return false;
  }
  std::array<char, 2 * sizeof(hugeint_t)> digits;
  if (str.size() < digits.size()) {
    return false;
  }
  size_t count = 0;
  for (const char c : str) {
    if (c == '-') {
      continue;
    }
    if (count == digits.size() || !absl::ascii_isxdigit(c)) {
      return false;
    }
    digits[count++] = c;
  }
  return count == digits.size() && TryFromDigits(digits.data(), result);
}

void BaseUUID::BytesToString(const uint8_t* bytes, char* buf) {
  char hex[32];
  absl::BytesToHexStringInternal(bytes, hex, sizeof(hex) / 2);
  memcpy(buf, hex, 8);
  buf[8] = '-';
  memcpy(buf + 9, hex + 8, 4);
  buf[13] = '-';
  memcpy(buf + 14, hex + 12, 4);
  buf[18] = '-';
  memcpy(buf + 19, hex + 16, 4);
  buf[23] = '-';
  memcpy(buf + 24, hex + 20, 12);
}

void BaseUUID::ToString(hugeint_t input, char* buf) {
  uint8_t bytes[16];
  ToBlob(input, bytes);
  BytesToString(bytes, buf);
}

hugeint_t BaseUUID::Convert(const std::array<uint8_t, 16>& bytes) {
  hugeint_t result;
  result.upper = static_cast<int64_t>(absl::big_endian::Load64(bytes.data()));
  result.lower = absl::big_endian::Load64(bytes.data() + 8);
  return result;
}

//////////////////
// UUIDv4
//////////////////
hugeint_t UUIDv4::GenerateRandomUUID(RandomEngine& engine) {
  hugeint_t uuid;
  GenerateRandomUUIDs(engine, &uuid, 1);
  return uuid;
}

void UUIDv4::GenerateRandomUUIDs(RandomEngine& engine, hugeint_t* uuids,
                                 idx_t count) {
  static_assert(sizeof(hugeint_t) == 4 * sizeof(uint32_t));
  engine.NextRandomIntegers(reinterpret_cast<uint32_t*>(uuids), 4 * count);
  for (idx_t i = 0; i < count; i++) {
    std::array<uint8_t, 16> bytes;
    std::memcpy(bytes.data(), uuids + i, sizeof(bytes));
    // variant must be 10xxxxxx
    bytes[8] &= 0xBF;
    bytes[8] |= 0x80;
    // version must be 0100xxxx
    bytes[6] &= 0x4F;
    bytes[6] |= 0x40;
    uuids[i] = Convert(bytes);
  }
}

static RandomEngine& ThreadEngine() {
  static thread_local RandomEngine engine;
  return engine;
}

hugeint_t UUIDv4::GenerateRandomUUID() {
  return GenerateRandomUUID(ThreadEngine());
}

//////////////////
// UUIDv7
//////////////////
hugeint_t UUIDv7::GenerateRandomUUID(RandomEngine& engine) {
  const auto now = std::chrono::system_clock::now().time_since_epoch();
  return GenerateRandomUUID(
    engine, std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}

hugeint_t UUIDv7::GenerateRandomUUID(RandomEngine& engine, int64_t unix_ts_ms) {
  std::array<uint8_t, 16> bytes;  // Intentionally no initialization.

  // Begins with a 48 bit big-endian Unix Epoch timestamp with millisecond
  // granularity.
  bytes[0] = static_cast<uint8_t>(unix_ts_ms >> 40);
  bytes[1] = static_cast<uint8_t>(unix_ts_ms >> 32);
  bytes[2] = static_cast<uint8_t>(unix_ts_ms >> 24);
  bytes[3] = static_cast<uint8_t>(unix_ts_ms >> 16);
  bytes[4] = static_cast<uint8_t>(unix_ts_ms >> 8);
  bytes[5] = static_cast<uint8_t>(unix_ts_ms);

  // Fill in random bits.
  const uint32_t random_a = engine.NextRandomInteger();
  const uint32_t random_b = engine.NextRandomInteger();
  const uint32_t random_c = engine.NextRandomInteger();
  bytes[6] = static_cast<uint8_t>(random_a >> 24);
  bytes[7] = static_cast<uint8_t>(random_a >> 16);
  bytes[8] = static_cast<uint8_t>(random_a >> 8);
  bytes[9] = static_cast<uint8_t>(random_a);
  bytes[10] = static_cast<uint8_t>(random_b >> 24);
  bytes[11] = static_cast<uint8_t>(random_b >> 16);
  bytes[12] = static_cast<uint8_t>(random_b >> 8);
  bytes[13] = static_cast<uint8_t>(random_b);
  bytes[14] = static_cast<uint8_t>(random_c >> 24);
  bytes[15] = static_cast<uint8_t>(random_c >> 16);

  // Fill in version number.
  constexpr uint8_t kVersion = 7;
  bytes[6] = (bytes[6] & 0x0f) | (kVersion << 4);

  // Fill in variant field.
  bytes[8] = (bytes[8] & 0x3f) | 0x80;

  return FromBlob(bytes.data());
}

hugeint_t UUIDv7::GenerateRandomUUID() {
  return GenerateRandomUUID(ThreadEngine());
}

}  // namespace duckdb
