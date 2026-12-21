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

#include <atomic>
#include <cstdint>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <limits>
#include <span>
#include <utility>
#include <vector>

namespace sdb::search {

class CompactionClaims {
 public:
  class [[nodiscard]] Claim {
   public:
    Claim() noexcept = default;
    Claim(Claim&& other) noexcept
      : _claims{std::exchange(other._claims, nullptr)},
        _segments{std::move(other._segments)} {}
    Claim& operator=(Claim&& other) noexcept;
    ~Claim() { Release(); }

    std::span<const irs::SegmentView* const> Segments() const noexcept {
      return _segments;
    }
    bool Empty() const noexcept { return _segments.empty(); }

   private:
    friend class CompactionClaims;

    Claim(CompactionClaims* claims, irs::Compaction segments) noexcept
      : _claims{claims}, _segments{std::move(segments)} {}

    void Release() noexcept;

    CompactionClaims* _claims = nullptr;
    irs::Compaction _segments;
  };

  class [[nodiscard]] FloorGuard {
   public:
    FloorGuard() noexcept = default;
    FloorGuard(FloorGuard&& other) noexcept
      : _claims{std::exchange(other._claims, nullptr)}, _floor{other._floor} {}
    FloorGuard& operator=(FloorGuard&& other) noexcept;
    ~FloorGuard() { Release(); }

    bool Arm(const std::atomic_uint64_t& ids) noexcept;
    uint64_t Floor() const noexcept { return _floor; }

   private:
    friend class CompactionClaims;

    FloorGuard(CompactionClaims& claims, uint64_t floor) noexcept
      : _claims{&claims}, _floor{floor} {}

    void Release() noexcept;

    CompactionClaims* _claims = nullptr;
    uint64_t _floor = 0;
  };

  Claim Select(const irs::CompactionPolicy& policy,
               std::span<const irs::SegmentView> segments, size_t inputs_max);
  FloorGuard ClaimFloor();
  bool Compacting() const;
  bool Claimed(uint64_t id) const;

  void Pin(std::span<const uint64_t> ids);
  void Unpin(std::span<const uint64_t> ids) noexcept;

 private:
  static constexpr uint64_t kPendingFloor =
    std::numeric_limits<uint64_t>::max();

  mutable absl::Mutex _mutex;
  irs::CompactingSegments _segments ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashMap<uint64_t, uint32_t> _pinned
    ABSL_GUARDED_BY(_mutex);
  uint64_t _floor ABSL_GUARDED_BY(_mutex) = 0;
};

}  // namespace sdb::search
