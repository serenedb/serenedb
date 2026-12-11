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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>
#include <vector>

#include "re2/re2.h"

namespace irs {

class RegexPool final : public std::enable_shared_from_this<RegexPool> {
 public:
  explicit RegexPool(std::unique_ptr<const re2::RE2> first);

  const re2::RE2* Engineless() const noexcept { return _engineless.get(); }

  std::unique_ptr<const re2::RE2> Take() const;
  void Give(std::unique_ptr<const re2::RE2> copy) const;

 private:
  std::unique_ptr<const re2::RE2> _engineless;
  std::string _pattern;
  re2::RE2::Options _options;
  mutable absl::Mutex _mutex;
  mutable std::vector<std::unique_ptr<const re2::RE2>> _free
    ABSL_GUARDED_BY(_mutex);
};

class LeasedRegex final {
 public:
  explicit LeasedRegex(const RegexPool& pool)
    : _pool{pool.shared_from_this()}, _owned{pool.Take()} {}
  LeasedRegex(LeasedRegex&&) noexcept = default;
  LeasedRegex& operator=(LeasedRegex&&) = delete;
  ~LeasedRegex() {
    if (_owned) {
      _pool->Give(std::move(_owned));
    }
  }

  const re2::RE2& operator*() const noexcept {
    return _owned ? *_owned : *_pool->Engineless();
  }

 private:
  std::shared_ptr<const RegexPool> _pool;
  std::unique_ptr<const re2::RE2> _owned;
};

}  // namespace irs
