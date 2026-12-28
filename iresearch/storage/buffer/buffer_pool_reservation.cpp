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

#include "iresearch/storage/buffer/buffer_pool_reservation.hpp"

#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {

BufferPoolReservation& BufferPoolReservation::operator=(
  BufferPoolReservation&& other) noexcept {
  if (this != &other) {
    Resize(0);
    _budget = std::exchange(other._budget, nullptr);
    _size = std::exchange(other._size, 0);
    _tag = other._tag;
  }
  return *this;
}

SharedBudget::Failure BufferPoolReservation::TryResize(idx_t size) noexcept {
  if (size == _size) {
    return {};
  }
  SDB_ASSERT(_budget);
  auto& pool = BufferPool::Get();
  if (size > _size) {
    if (const auto failure = pool.TryCharge(*_budget, _tag, size - _size)) {
      return failure;
    }
  } else {
    pool.Free(*_budget, _tag, _size - size);
  }
  _size = size;
  return {};
}

void BufferPoolReservation::Resize(idx_t size) {
  const auto charge = [&] { return TryResize(size); };
  if (const auto failure = charge()) {
    BufferPool::Get().ReclaimOrThrow(failure, size - _size, charge);
  }
}

}  // namespace duckdb
