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
#include <chrono>
#include <cstdint>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/fault_points.hpp"

namespace duckdb {

class DiskTurns {
 public:
  using Duration = std::chrono::steady_clock::duration;

  static constexpr Duration kTurn = std::chrono::milliseconds{100};

  class Watch {
   public:
    Watch() noexcept { _watches.fetch_add(1, std::memory_order_relaxed); }
    ~Watch() { _watches.fetch_sub(1, std::memory_order_relaxed); }
    Watch(const Watch&) = delete;
    Watch& operator=(const Watch&) = delete;
  };

  static bool Quiet() noexcept {
    SDB_IF_FAILURE("queries_read_from_disk") { return false; }
    return _turn.load(std::memory_order_relaxed) -
             _read.load(std::memory_order_relaxed) >
           1;
  }

  static void Next(Duration last) noexcept {
    _last.store(last, std::memory_order_relaxed);
    _turn.fetch_add(1, std::memory_order_relaxed);
  }

  static void Disturb() noexcept {
    _read.store(_turn.load(std::memory_order_relaxed),
                std::memory_order_relaxed);
  }

  static Duration Last() noexcept {
    return _last.load(std::memory_order_relaxed);
  }

  static void Reads(const void* address, idx_t bytes) noexcept {
    if (Unmarked()) [[unlikely]] {
      ReadsSlow(address, bytes);
    }
  }

  static void Faulted() noexcept {
    if (Unmarked()) [[unlikely]] {
      Mark();
    }
  }

 private:
  static bool Unmarked() noexcept {
    return _watches.load(std::memory_order_relaxed) != 0 &&
           _read.load(std::memory_order_relaxed) !=
             _turn.load(std::memory_order_relaxed);
  }

  static void ReadsSlow(const void* address, idx_t bytes) noexcept;
  static void Mark() noexcept;

  static inline std::atomic<uint32_t> _watches{0};
  static inline std::atomic<uint32_t> _turn{2};
  static inline std::atomic<uint32_t> _read{0};
  static inline std::atomic<Duration> _last{kTurn};
};

}  // namespace duckdb
