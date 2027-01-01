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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

class MergeMemory {
 public:
  bool Within(uint64_t memory) const noexcept {
    return Used() + memory <= Reservation();
  }

  uint64_t Demand(uint64_t memory, size_t threads) const noexcept {
    const uint64_t slots = threads > _units ? threads - _units : 1;
    return Used() + memory * slots;
  }

  void SetReservation(uint64_t bytes) noexcept {
    _reservation.store(bytes, std::memory_order_relaxed);
  }

  void Attach(duckdb::ClientContext& context,
              duckdb::TemporaryMemoryState& state) noexcept {
    _context = &context;
    _state = &state;
  }

  void Detach() noexcept {
    _context = nullptr;
    _state = nullptr;
  }

  void Request(uint64_t demand) {
    SDB_ASSERT(_context && _state);
    if (demand != 0) {
      _state->SetRemainingSizeAndUpdateReservation(*_context, demand);
    } else {
      _state->SetZero();
    }
    SetReservation(_state->GetReservation());
  }

  void Open(uint64_t memory) noexcept {
    _open.fetch_add(memory, std::memory_order_relaxed);
    ++_units;
    NotePeak();
  }

  void Close(uint64_t memory) noexcept {
    SDB_ASSERT(_units != 0 && _open.load(std::memory_order_relaxed) >= memory);
    _open.fetch_sub(memory, std::memory_order_relaxed);
    --_units;
  }

  size_t Units() const noexcept { return _units; }

  void Hold(uint64_t bytes) noexcept {
    _held.fetch_add(bytes, std::memory_order_relaxed);
    NotePeak();
  }

  bool TryHold(uint64_t bytes) {
    while (!Reserve(bytes)) {
      if (!_state) {
        return false;
      }
      const bool is_raised =
        _state->RaiseReservation(*_context, Used() + bytes);
      SetReservation(_state->GetReservation());
      if (!is_raised) {
        return false;
      }
    }
    return true;
  }

  void Release(uint64_t bytes) noexcept {
    SDB_ASSERT(_held.load(std::memory_order_relaxed) >= bytes);
    _held.fetch_sub(bytes, std::memory_order_relaxed);
    _released.store(true, std::memory_order_release);
  }

  bool TakeReleased() noexcept {
    return _released.load(std::memory_order_relaxed) &&
           _released.exchange(false, std::memory_order_acquire);
  }

  uint64_t Held() const noexcept {
    return _held.load(std::memory_order_relaxed);
  }

  uint64_t Used() const noexcept {
    return Held() + _open.load(std::memory_order_relaxed);
  }

  uint64_t Peak() const noexcept {
    return _peak.load(std::memory_order_relaxed);
  }

 private:
  uint64_t Reservation() const noexcept {
    return _reservation.load(std::memory_order_relaxed);
  }

  bool Reserve(uint64_t bytes) noexcept {
    auto held = _held.load(std::memory_order_relaxed);
    do {
      if (held + _open.load(std::memory_order_relaxed) + bytes >
          Reservation()) {
        return false;
      }
    } while (!_held.compare_exchange_weak(held, held + bytes,
                                          std::memory_order_relaxed));
    NotePeak();
    return true;
  }

  void NotePeak() noexcept {
    const auto used = Used();
    auto peak = _peak.load(std::memory_order_relaxed);
    while (peak < used && !_peak.compare_exchange_weak(
                            peak, used, std::memory_order_relaxed)) {
    }
  }

  std::atomic_uint64_t _held{0};
  std::atomic_uint64_t _open{0};
  std::atomic_uint64_t _peak{0};
  std::atomic_uint64_t _reservation{std::numeric_limits<uint64_t>::max()};
  std::atomic_bool _released{false};
  duckdb::ClientContext* _context = nullptr;
  duckdb::TemporaryMemoryState* _state = nullptr;
  size_t _units = 0;
};

}  // namespace irs
