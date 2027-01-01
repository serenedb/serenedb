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
#include <memory>
#include <utility>

#include "iresearch/utils/debug/fault_points.hpp"

namespace irs {

inline constexpr uint64_t kMergeStepRows = uint64_t{1} << 16;

inline uint64_t PostingsStepBudget() noexcept {
  SDB_IF_FAILURE("irs::PostingsStepBudget") { return 1; }
  return kMergeStepRows;
}

class MergeItem {
 public:
  virtual ~MergeItem() = default;

  virtual bool Step() = 0;
};

template<typename Func>
class FunctionItem final : public MergeItem {
 public:
  explicit FunctionItem(Func step) : _step{std::move(step)} {}

  bool Step() final { return _step(); }

 private:
  Func _step;
};

template<typename Func>
std::unique_ptr<MergeItem> MakeFunctionItem(Func step) {
  return std::make_unique<FunctionItem<Func>>(std::move(step));
}

}  // namespace irs
