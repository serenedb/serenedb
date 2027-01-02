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
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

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

  using Wanted = absl::FunctionRef<bool(size_t segment)>;
  using GainsAlone = absl::FunctionRef<bool(const irs::SegmentView& segment)>;

  Claim Select(const irs::CompactionPolicy& policy,
               std::span<const irs::SegmentView> segments, size_t inputs_max,
               Wanted wanted, GainsAlone gains_alone);
  Claim Take(std::span<const irs::SegmentView> segments, uint64_t bytes_max,
             Wanted wanted);
  bool AnyClaimed(std::span<const irs::SegmentView> segments,
                  Wanted wanted) const;

 private:
  mutable absl::Mutex _mutex;
  irs::CompactingSegments _segments ABSL_GUARDED_BY(_mutex);
};

}  // namespace sdb::search
