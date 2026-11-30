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

#include <cstdint>

#include "iresearch/index/merge/merge_progress.hpp"

namespace irs {

inline constexpr uint64_t kMergeStepRows = uint64_t{1} << 16;

class MergeItem {
 public:
  virtual ~MergeItem() = default;

  virtual bool Step() = 0;
};

[[nodiscard]] inline bool RunSteps(MergeItem& item,
                                   const MergeProgress& progress) {
  do {
    if (!progress()) {
      return false;
    }
  } while (item.Step());
  return true;
}

}  // namespace irs
