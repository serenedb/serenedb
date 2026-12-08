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

#include "iresearch/index/doc_removal.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <optional>
#include <utility>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {
namespace {

class Runs {
 public:
  explicit Runs(const DocumentMask* mask) {
    if (mask) {
      _cursor.emplace(*mask);
      Fill();
    }
  }

  bool Empty() const noexcept { return _at == _size; }
  const MaskRun& Front() const noexcept { return _buffer[_at]; }

  void Pop() {
    if (++_at == _size) {
      Fill();
    }
  }

  uint64_t SkipBefore(doc_id_t doc) {
    uint64_t skipped = 0;
    while (!Empty() && Front().max < doc) {
      skipped += uint64_t{Front().max} - Front().min + 1;
      Pop();
    }
    return skipped;
  }

 private:
  void Fill() {
    _size = _cursor->ReadRuns(_buffer);
    _at = 0;
  }

  std::optional<DocumentMask::Cursor> _cursor;
  std::array<MaskRun, 64> _buffer;
  size_t _at = 0;
  size_t _size = 0;
};

}  // namespace

DocRemovalBuilder::DocRemovalBuilder(const DocRemovalBuilder& other)
  : _slots{other._slots}, _last{other._last} {
  _builders.reserve(other._builders.size());
  for (const auto& builder : other._builders) {
    _builders.emplace_back(builder);
  }
}

DocumentMaskBuilder& DocRemovalBuilder::Group(uint32_t index) {
  if (_last < _slots.size() && _slots[_last].index == index) {
    return _builders[_slots[_last].builder];
  }
  auto it = absl::c_lower_bound(
    _slots, index,
    [](const Slot& slot, uint32_t key) { return slot.index < key; });
  if (it == _slots.end() || it->index != index) {
    const auto builder = static_cast<uint32_t>(_builders.size());
    _builders.emplace_back();
    it = _slots.insert(it, Slot{.index = index, .builder = builder});
  }
  _last = static_cast<size_t>(it - _slots.begin());
  return _builders[it->builder];
}

DocumentMaskBuilder& DocRemovalBuilder::Append(uint32_t index,
                                               DocumentMaskBuilder&& builder) {
  SDB_ASSERT(_slots.empty() || _slots.back().index < index);
  _slots.reserve(_slots.size() + 1);
  const auto slot = static_cast<uint32_t>(_builders.size());
  auto& appended = _builders.emplace_back(std::move(builder));
  _slots.push_back({.index = index, .builder = slot});
  return appended;
}

void DocRemovalBuilder::Clear() noexcept {
  _slots.clear();
  _builders.clear();
  _last = 0;
}

void DocRemovalBuilder::Add(uint32_t index, doc_id_t doc) {
  Group(index).Add(doc);
}

void DocRemovalBuilder::AddRange(uint32_t index, doc_id_t first,
                                 doc_id_t last) {
  Group(index).AddRange(first, last);
}

DocRemovalBuilder DocRemovalBuilder::Union(std::span<DocRemovalBuilder> parts,
                                           Parallel parallel) {
  struct Part {
    uint32_t index = 0;
    DocumentMaskBuilder* docs = nullptr;
  };
  LocalBudget budget{GlobalAccount()};
  ArenaAllocator arena{budget};
  size_t total = 0;
  for (const auto& part : parts) {
    total += part._slots.size();
  }
  const std::span<Part> all{arena.Allocate<Part>(total), total};
  size_t at = 0;
  for (auto& part : parts) {
    for (const auto& slot : part._slots) {
      all[at++] = {.index = slot.index, .docs = &part._builders[slot.builder]};
    }
  }
  absl::c_stable_sort(all, [](const Part& lhs, const Part& rhs) {
    return lhs.index < rhs.index;
  });
  const std::span<DocumentMaskBuilder*> builders{
    arena.Allocate<DocumentMaskBuilder*>(total), total};
  ArenaAppender<size_t> starts{arena};
  for (size_t i = 0; i != total; ++i) {
    builders[i] = all[i].docs;
    if (i == 0 || all[i].index != all[i - 1].index) {
      starts.push_back(i);
    }
  }
  starts.push_back(total);
  const auto bounds = starts.Finish();
  DocumentMaskBuilder::Union(builders, bounds, arena, parallel);
  DocRemovalBuilder out;
  out._slots.reserve(bounds.size() - 1);
  out._builders.reserve(bounds.size() - 1);
  for (size_t g = 0; g + 1 != bounds.size(); ++g) {
    out.Append(all[bounds[g]].index, std::move(*builders[bounds[g]]));
  }
  for (auto& part : parts) {
    part.Clear();
  }
  return out;
}

std::shared_ptr<const DocRemoval> DocRemovalBuilder::Finish(
  std::span<const SegmentView> segments, Parallel parallel) && {
  std::erase_if(
    _slots, [&](const Slot& slot) { return _builders[slot.builder].Empty(); });
  LocalBudget budget{GlobalAccount()};
  TrackedVector<std::optional<DocumentMask>> masks(_slots.size(),
                                                   TrackedAllocator<>{budget});
  parallel(_slots.size(), [&](size_t i) {
    masks[i].emplace(std::move(_builders[_slots[i].builder])
                       .Finish(DocumentMaskBuilder::kCanonical));
  });
  auto removal = MakeTrackedShared<DocRemoval>(GlobalAccount());
  removal->groups.reserve(_slots.size());
  for (size_t i = 0; i != _slots.size(); ++i) {
    const auto index = _slots[i].index;
    SDB_ASSERT(index < segments.size());
    removal->groups.emplace_back(DocRemoval::Group{
      .segment = segments[index].Id(),
      .docs = std::move(*masks[i]),
    });
  }
  Clear();
  return removal;
}

bool MapDocs(const DocMap& map, const DocumentMask& docs,
             DocumentMaskBuilder& out) {
  const auto* mask = map.mask.get();
  std::optional<DocumentMask> kept;
  if (mask && docs.Intersects(*mask)) {
    DocumentMaskBuilder live{docs};
    live.Subtract(*mask);
    kept.emplace(std::move(live).Take());
  }
  Runs holes{mask};
  uint64_t masked = 0;
  bool mapped = false;
  DocumentMask::Cursor cursor{kept ? *kept : docs};
  std::array<MaskRun, 64> runs;
  while (const auto count = cursor.ReadRuns(runs)) {
    for (const auto& run : std::span{runs}.first(count)) {
      masked += holes.SkipBefore(run.min);
      const uint64_t rank = run.min - doc_limits::min() - masked;
      const uint64_t end = rank + (uint64_t{run.max} - run.min + 1);
      const auto from = std::max<uint64_t>(rank, map.rank_begin);
      const auto to = std::min<uint64_t>(end, map.rank_end);
      if (from < to) {
        out.AddRange(static_cast<doc_id_t>(map.base + (from - map.rank_begin)),
                     static_cast<doc_id_t>(map.base + (to - map.rank_begin)));
        mapped = true;
      }
      if (end >= map.rank_end) {
        return mapped;
      }
    }
  }
  return mapped;
}

void MapRows(const DocMap& map, std::span<const uint64_t> rows,
             TrackedVector<MappedRow>& out) {
  Runs holes{map.mask.get()};
  uint64_t masked = 0;
  for (size_t i = 0; i < rows.size(); ++i) {
    SDB_ASSERT(i == 0 || rows[i - 1] <= rows[i]);
    const auto doc = static_cast<doc_id_t>(rows[i] + doc_limits::min());
    masked += holes.SkipBefore(doc);
    if (!holes.Empty() && holes.Front().min <= doc) {
      continue;
    }
    const uint64_t rank = rows[i] - masked;
    if (rank < map.rank_begin) {
      continue;
    }
    if (rank >= map.rank_end) {
      return;
    }
    out.push_back(
      {.index = i,
       .row = map.base - doc_limits::min() + (rank - map.rank_begin)});
  }
}

}  // namespace irs
