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

#include <absl/algorithm/container.h>

#include <ranges>

namespace irs::utils {

template<typename T>
bool AreEqual(const T& left, const T& right) {
  if constexpr (requires { left.Equals(right); }) {
    return left.Equals(right);
  } else if constexpr (requires { typename T::deleter_type; }) {
    return left == right || (left && right && AreEqual(*left, *right));
  } else if constexpr (requires { typename T::hasher; }) {
    if (left.size() != right.size()) {
      return false;
    }
    for (const auto& [key, value] : left) {
      const auto other = right.find(key);
      if (other == right.end() || !AreEqual(value, other->second)) {
        return false;
      }
    }
    return true;
  } else if constexpr (requires {
                         left.first;
                         left.second;
                       }) {
    return left.first == right.first && AreEqual(left.second, right.second);
  } else if constexpr (std::ranges::range<const T>) {
    return absl::c_equal(left, right, [](const auto& a, const auto& b) {
      if constexpr (requires { a->Equals(*b); }) {
        return a->Equals(*b);
      } else {
        return AreEqual(a, b);
      }
    });
  } else {
    return left == right;
  }
}

}  // namespace irs::utils
