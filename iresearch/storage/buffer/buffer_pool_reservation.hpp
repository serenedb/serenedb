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

#include "iresearch/common/enums/memory_tag.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/storage/buffer/memory_budget.hpp"

namespace duckdb {

enum class BlockState : uint8_t {
  BLOCK_UNLOADED = 0,
  BLOCK_LOADED = 1,
};

class BufferPoolReservation {
 public:
  BufferPoolReservation() noexcept = default;
  BufferPoolReservation(SharedBudget* budget, MemoryTag tag) noexcept
    : _budget(budget), _tag(tag) {}
  BufferPoolReservation(BufferPoolReservation&& other) noexcept
    : _budget(std::exchange(other._budget, nullptr)),
      _size(std::exchange(other._size, 0)),
      _tag(other._tag) {}
  BufferPoolReservation& operator=(BufferPoolReservation&& other) noexcept;
  ~BufferPoolReservation() {
    if (_size) {
      Resize(0);
    }
  }

  explicit operator bool() const noexcept { return static_cast<bool>(_budget); }
  SharedBudget& Budget() const noexcept { return *_budget; }
  MemoryTag Tag() const noexcept { return _tag; }
  void TakeCharge(BufferPoolReservation&& other) noexcept {
    SDB_ASSERT(_budget == other._budget && _tag == other._tag && !_size);
    _size = std::exchange(other._size, 0);
  }
  idx_t Size() const noexcept { return _size; }
  [[nodiscard]] SharedBudget::Failure TryResize(idx_t size) noexcept;
  void Resize(idx_t size);

 private:
  SharedBudget* _budget = nullptr;
  idx_t _size = 0;
  MemoryTag _tag = MemoryTag::UNKNOWN;
};

}  // namespace duckdb
