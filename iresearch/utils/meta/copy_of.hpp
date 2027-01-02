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

#include <memory>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"

namespace irs::utils {

template<typename T>
T CopyOf(const T& value) {
  return value.Copy();
}

template<typename T>
std::unique_ptr<T> CopyOf(const std::unique_ptr<T>& value) {
  return value ? downCast<T>(value->Copy()) : nullptr;
}

template<typename T>
std::vector<T> CopyOf(const std::vector<T>& values) {
  std::vector<T> copies;
  copies.reserve(values.size());
  for (const auto& value : values) {
    copies.push_back(CopyOf(value));
  }
  return copies;
}

template<typename T>
void CopyEntries(const T& from, T& to) {
  if constexpr (requires { to.reserve(from.size()); }) {
    to.reserve(from.size());
  }
  for (const auto& [key, value] : from) {
    to.try_emplace(key, CopyOf(value));
  }
}

}  // namespace irs::utils
