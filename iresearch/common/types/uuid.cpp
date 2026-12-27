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

#include "iresearch/common/types/uuid.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>
#include <absl/strings/strip.h>

#include <array>
#include <chrono>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/hex_text.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {

//////////////////
// Base UUID
//////////////////
static bool TryFromDigits(const char* digits, hugeint_t& result) {
  std::array<char, sizeof(hugeint_t)> bytes;
  if (HexText::ReadPairs(digits, bytes.size(), bytes.data()) != bytes.size()) {
    return false;
  }
  result = BaseUUID::FromBlob(const_data_ptr_cast(bytes.data()));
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
  size_t count = 0;
  for (const char c : str) {
    if (c == '-') {
      continue;
    }
    if (count == digits.size()) {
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
  // Flip back before convert to string
  uint8_t bytes[16];
  absl::big_endian::Store64(bytes, uint64_t(input.upper) ^ (uint64_t(1) << 63));
  absl::big_endian::Store64(bytes + 8, input.lower);
  BytesToString(bytes, buf);
}

hugeint_t BaseUUID::FromUHugeint(uhugeint_t input) {
  hugeint_t result;
  result.lower = input.lower;
  if (input.upper > uint64_t(std::numeric_limits<int64_t>::max())) {
    result.upper =
      int64_t(input.upper - uint64_t(std::numeric_limits<int64_t>::max()) - 1);
  } else {
    result.upper =
      int64_t(input.upper) - std::numeric_limits<int64_t>::max() - 1;
  }
  return result;
}

uhugeint_t BaseUUID::ToUHugeint(hugeint_t input) {
  uhugeint_t result;
  result.lower = input.lower;
  if (input.upper >= 0) {
    result.upper =
      uint64_t(input.upper) + uint64_t(std::numeric_limits<int64_t>::max()) + 1;
  } else {
    result.upper =
      uint64_t(input.upper + std::numeric_limits<int64_t>::max() + 1);
  }
  return result;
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
  std::array<uint8_t, 16> bytes;
  for (int i = 0; i < 16; i += 4) {
    Store<uint32_t>(engine.NextRandomInteger(), bytes.data() + i);
  }
  // variant must be 10xxxxxx
  bytes[8] &= 0xBF;
  bytes[8] |= 0x80;
  // version must be 0100xxxx
  bytes[6] &= 0x4F;
  bytes[6] |= 0x40;

  return Convert(bytes);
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
  std::array<uint8_t, 16> bytes;  // Intentionally no initialization.

  const auto now = std::chrono::system_clock::now();
  const auto time_ns =
    std::chrono::time_point_cast<std::chrono::nanoseconds>(now);
  const auto unix_ts_ns =
    static_cast<uint64_t>(time_ns.time_since_epoch().count());

  // Begins with a 48 bit big-endian Unix Epoch timestamp with millisecond
  // granularity.
  static constexpr uint64_t kNanoToMilli = 1000000;
  const uint64_t unix_ts_ms = unix_ts_ns / kNanoToMilli;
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

  // Flip the top byte
  auto result = Convert(bytes);
  result.upper ^= std::numeric_limits<int64_t>::min();
  return result;
}

hugeint_t UUIDv7::GenerateRandomUUID() {
  return GenerateRandomUUID(ThreadEngine());
}

void BaseUUID::ToBlob(hugeint_t input, data_ptr_t output) {
  // Based on ParquetUUIDOperator::Operation from parquet extension
  absl::big_endian::Store64(
    output, static_cast<uint64_t>(input.upper) ^ (uint64_t(1) << 63));
  absl::big_endian::Store64(output + 8, input.lower);
}

}  // namespace duckdb
