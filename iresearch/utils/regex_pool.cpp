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

#include "iresearch/utils/regex_pool.hpp"

#include <iresearch/utils/assert.hpp>
#include <utility>

namespace irs {

RegexPool::RegexPool(std::unique_ptr<const re2::RE2> first)
  : _pattern{first->pattern()}, _options{first->options()} {
  SDB_ASSERT(!_options.thread_safe());
  if (first->FullMatchWithoutEngine()) {
    _engineless = std::move(first);
  } else {
    _free.push_back(std::move(first));
  }
}

std::unique_ptr<const re2::RE2> RegexPool::Take() const {
  if (_engineless) {
    return nullptr;
  }
  {
    absl::MutexLock lock{&_mutex};
    if (!_free.empty()) {
      auto copy = std::move(_free.back());
      _free.pop_back();
      return copy;
    }
  }
  return std::make_unique<const re2::RE2>(_pattern, _options);
}

void RegexPool::Give(std::unique_ptr<const re2::RE2> copy) const {
  absl::MutexLock lock{&_mutex};
  _free.push_back(std::move(copy));
}

}  // namespace irs
