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

#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <memory>
#include <string>

#include "iresearch/formats/column/codecs/codec_type.hpp"
#include "iresearch/formats/column/codecs/hint.hpp"
#include "iresearch/formats/column/codecs/text/string_tuning.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs::codecs {
namespace numeric {

inline constexpr uint8_t kLongRuns = 1;

}  // namespace numeric

struct State;

class ModelCache {
 public:
  std::shared_ptr<State> Find(uint64_t key) const {
    absl::MutexLock lock{&_mutex};
    const auto it = _models.find(key);
    return it == _models.end() ? nullptr : it->second;
  }

  void Keep(uint64_t key, std::shared_ptr<State> model) {
    absl::MutexLock lock{&_mutex};
    _models[key] = std::move(model);
  }

  void Drop(uint64_t key, const State* model) {
    absl::MutexLock lock{&_mutex};
    if (const auto it = _models.find(key);
        it != _models.end() && it->second.get() == model) {
      _models.erase(it);
    }
  }

 private:
  mutable absl::Mutex _mutex;
  containers::FlatHashMap<uint64_t, std::shared_ptr<State>> _models;
};

struct ColumnTuning {
  Hint hints[kCodecCount];
  StringTuning strings;
  uint32_t dictionary_entries = 0;
  uint32_t row_group = 0;
  std::shared_ptr<State> model;
  std::string shared;
  uint64_t shared_offset = 0;
  ModelCache* models = nullptr;
  uint64_t field = 0;
};

}  // namespace irs::codecs
