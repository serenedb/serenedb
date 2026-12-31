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

#include <exception>

namespace irs::containers {

//! The element of `set` equal to `key`. When there is none, it becomes what
//! `make` returns; when `make` throws, the set stays as it was, which a plain
//! `lazy_emplace` doesn't promise
template<typename Set, typename Key, typename Make>
auto FindOrMake(Set& set, const Key& key, const Make& make) {
  std::exception_ptr failure;
  const auto element = set.lazy_emplace(key, [&](const auto& construct) {
    try {
      construct(make());
    } catch (...) {
      failure = std::current_exception();
      construct();
    }
  });
  if (failure) {
    set.erase(element);
    std::rethrow_exception(failure);
  }
  return element;
}

}  // namespace irs::containers
