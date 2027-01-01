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

#pragma once

#include <fast_float/fast_float.h>

#include <cstdint>
#include <optional>
#include <string_view>
#include <system_error>
#include <type_traits>

namespace irs {

template<typename T>
std::optional<T> ParseNumber(std::string_view text, int base = 10) noexcept {
  const auto* const end = text.data() + text.size();
  T value;
  const auto parsed = [&] {
    if constexpr (std::is_floating_point_v<T>) {
      return fast_float::from_chars(text.data(), end, value);
    } else {
      return fast_float::from_chars(text.data(), end, value, base);
    }
  }();
  if (parsed.ec != std::errc{} || parsed.ptr != end) {
    return std::nullopt;
  }
  return value;
}

inline std::optional<uint16_t> ParsePort(std::string_view text) noexcept {
  const auto port = ParseNumber<uint16_t>(text);
  return port && *port != 0 ? port : std::nullopt;
}

}  // namespace irs
