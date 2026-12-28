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

#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace irs {

template<typename T>
class Derived final {
 public:
  Derived() = default;
  Derived(const Derived&) noexcept {}
  Derived& operator=(const Derived&) noexcept {
    SDB_ASSERT(!_value.Done());
    return *this;
  }

  template<typename Make>
  const T& Get(Make&& make) const {
    return _value.Get(std::forward<Make>(make));
  }

  bool operator==(const Derived&) const noexcept { return true; }
  template<typename Sink>
  void Serialize(Sink&) const {}
  template<typename Source>
  static Derived Deserialize(Source&) {
    return {};
  }

 private:
  Lazy<T> _value;
};

}  // namespace irs
