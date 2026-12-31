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
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/index/segment/filter_memory.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/sync/first_kept.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"

namespace sdb::connector {

struct ScanGlobalState;

class FilterRecall {
 public:
  void Start(ScanGlobalState& scan, irs::ColFilterStateCache& states);

  bool Active() const noexcept { return !_segments.empty(); }

  const irs::EmptyRowsPtr* Known(
    const irs::SegmentView& segment, uint32_t seg,
    std::span<const irs::ColFilterSpec> filters) const {
    if (!Active() || _segments[seg].nothing.load(std::memory_order_relaxed)) {
      return nullptr;
    }
    const auto* known = _segments[seg].known.TryGet();
    return known ? known : Ask(segment, seg, filters);
  }

  bool FindEmptyRowGroups(const irs::SegmentView& segment, uint32_t seg,
                          std::span<const irs::ColFilterSpec> filters,
                          uint64_t row_group_size);
  uint32_t EmptyRowGroups(uint32_t seg) const noexcept {
    return Active() ? _segments[seg].empty_row_groups : 0;
  }

  void FinishUnit(std::optional<bool> learned) noexcept {
    if (!learned || _every_row) {
      return;
    }
    if (*learned) {
      _futile.store(0, std::memory_order_relaxed);
    } else {
      _futile.fetch_add(1, std::memory_order_relaxed);
    }
  }
  void FinishSegment(uint32_t seg, bool asked_later) {
    if (Active()) {
      Release(_segments[seg], asked_later);
    }
  }

 private:
  struct Segment {
    irs::FirstKept<irs::EmptyRowsPtr> known;
    mutable std::atomic<bool> nothing{false};
    uint32_t empty_row_groups = 0;
  };

  const irs::EmptyRowsPtr* Ask(
    const irs::SegmentView& segment, uint32_t seg,
    std::span<const irs::ColFilterSpec> filters) const;
  bool TakesNotes() const noexcept;
  void Release(Segment& segment, bool asked_later);

  std::vector<Segment> _segments;
  uint64_t _filter_bits = 0;
  irs::NotesFor _notes_for = irs::NotesFor::Nothing;
  bool _every_row = false;
  mutable std::atomic<uint64_t> _asked{0};
  std::atomic<uint32_t> _futile{0};
};

}  // namespace sdb::connector
