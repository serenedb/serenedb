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

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <string_view>

namespace irs::utils::detail {

template<size_t N>
struct FixedString {
  constexpr FixedString() = default;
  constexpr FixedString(const char (&part)[N + 1]) noexcept {
    std::copy_n(part, N, std::begin(value));
  }

  constexpr operator std::string_view() const noexcept { return {value, N}; }

  char value[N + 1]{};
};

template<size_t N>
FixedString(const char (&part)[N]) -> FixedString<N - 1>;

}  // namespace irs::utils::detail
