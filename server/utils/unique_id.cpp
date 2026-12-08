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

#include "server/utils/unique_id.h"

#include <absl/base/internal/endian.h>
#include <absl/random/random.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_format.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>
#include <absl/types/span.h>

#include <array>

namespace sdb {
namespace {

constexpr int kRandomBits = 80;
constexpr auto kRandomMask = (absl::uint128{1} << kRandomBits) - 1;

}  // namespace

UniqueId UniqueId::New() {
  const auto millis = static_cast<uint64_t>(absl::ToUnixMillis(absl::Now()));
  absl::BitGen gen;
  return UniqueId{(absl::uint128{millis} << kRandomBits) |
                  (absl::Uniform<absl::uint128>(gen) & kRandomMask)};
}

std::optional<UniqueId> UniqueId::FromBytes(std::string_view bytes) {
  if (bytes.size() != kBytes) {
    return std::nullopt;
  }
  return UniqueId{absl::MakeUint128(
    absl::big_endian::Load64(bytes.data()),
    absl::big_endian::Load64(bytes.data() + sizeof(uint64_t)))};
}

std::optional<UniqueId> UniqueId::FromHex(std::string_view hex) {
  std::array<char, kBytes> bytes;
  if (!absl::HexStringToBytes(hex, absl::MakeSpan(bytes))) {
    return std::nullopt;
  }
  return FromBytes({bytes.data(), bytes.size()});
}

std::string UniqueId::Bytes() const {
  std::string bytes(kBytes, '\0');
  absl::big_endian::Store64(bytes.data(), absl::Uint128High64(_value));
  absl::big_endian::Store64(bytes.data() + sizeof(uint64_t),
                            absl::Uint128Low64(_value));
  return bytes;
}

std::string UniqueId::Hex() const { return absl::StrFormat("%032x", _value); }

}  // namespace sdb
