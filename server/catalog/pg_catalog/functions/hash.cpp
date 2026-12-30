////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/base/internal/endian.h>

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <string_view>

#include "server/catalog/system/function_registry.hpp"

namespace sdb::pg {
namespace {

uint64_t HashBytes(std::string_view bytes, uint64_t seed) {
  uint32_t a = 0x9e3779b9 + 3923095 + static_cast<uint32_t>(bytes.size());
  uint32_t b = a;
  uint32_t c = a;
  const auto mix = [&] {
    const auto step = [](uint32_t& x, uint32_t& y, uint32_t& z, int bits) {
      x -= z;
      x ^= std::rotl(z, bits);
      z += y;
    };
    step(a, b, c, 4);
    step(b, c, a, 6);
    step(c, a, b, 8);
    step(a, b, c, 16);
    step(b, c, a, 19);
    step(c, a, b, 4);
  };
  if (seed != 0) {
    a += static_cast<uint32_t>(seed >> 32);
    b += static_cast<uint32_t>(seed);
    mix();
  }
  for (; bytes.size() >= 12; bytes.remove_prefix(12)) {
    a += absl::little_endian::Load32(bytes.data());
    b += absl::little_endian::Load32(bytes.data() + 4);
    c += absl::little_endian::Load32(bytes.data() + 8);
    mix();
  }
  std::array<uint32_t, 3> rest{};
  for (size_t i = 0; i < bytes.size(); ++i) {
    rest[i / 4] |= uint32_t{static_cast<uint8_t>(bytes[i])} << (i % 4 * 8);
  }
  a += rest[0];
  b += rest[1];
  c += rest[2] << 8;
  const auto finish = [](uint32_t& x, uint32_t y, int bits) {
    x ^= y;
    x -= std::rotl(y, bits);
  };
  finish(c, b, 14);
  finish(a, c, 11);
  finish(b, a, 25);
  finish(c, b, 16);
  finish(a, c, 4);
  finish(b, a, 14);
  finish(c, b, 24);
  return uint64_t{b} << 32 | c;
}

int32_t HashText(std::string_view text) {
  return static_cast<int32_t>(HashBytes(text, 0));
}

int64_t HashTextExtended(std::string_view text, int64_t seed) {
  return static_cast<int64_t>(HashBytes(text, static_cast<uint64_t>(seed)));
}

}  // namespace

void RegisterHashFunctions(duckdb::BuiltinFunctions& loader) {
  using enum duckdb::FunctionStability;
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto int4 = duckdb::LogicalType::INTEGER;
  const auto int8 = duckdb::LogicalType::BIGINT;
  RegisterScalars(loader,
                  {
                    {"hashtext", Scalar<&HashText>({text}, int4), CONSISTENT},
                    {"hashtextextended",
                     Scalar<&HashTextExtended>({text, int8}, int8), CONSISTENT},
                  });
}

}  // namespace sdb::pg
