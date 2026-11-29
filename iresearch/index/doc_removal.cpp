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
#include <absl/container/btree_map.h>

#include <algorithm>
#include <array>
#include <iterator>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/index/composite_reader.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/index/segment_reader_impl.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"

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

void AddRanks(const DocMap& map, uint64_t from, uint64_t to,
              DocumentMaskBuilder& out) {
  if (!map.targets) {
    out.AddRange(static_cast<doc_id_t>(map.base + (from - map.rank_begin)),
                 static_cast<doc_id_t>(map.base + (to - map.rank_begin)));
    return;
  }
  for (auto rank = from; rank != to; ++rank) {
    out.Add(TargetOf(map, rank));
  }
}

[[maybe_unused]] bool SameSource(std::span<const DocMap> maps) noexcept {
  for (size_t i = 1; i < maps.size(); ++i) {
    if (maps[i].source != maps[0].source || maps[i].mask != maps[0].mask ||
        maps[i].rank_begin < maps[i - 1].rank_end) {
      return false;
    }
  }
  return true;
}

}  // namespace

void AppendDocMaps(const DocMap& window, std::span<const doc_id_t> docs,
                   std::vector<DocMap>& maps) {
  if (docs.empty()) {
    maps.push_back(window);
    return;
  }
  size_t ranks = 0;
  size_t runs = 0;
  doc_id_t last = doc_limits::invalid();
  for (const auto doc : docs) {
    if (!doc_limits::eof(doc)) {
      runs += ranks == 0 || last + 1 != doc;
      last = doc;
      ++ranks;
    }
  }
  SDB_ASSERT(ranks == window.rank_end - window.rank_begin);
  if (ranks == 0) {
    return;
  }
  if (runs * sizeof(DocMap) > ranks * sizeof(doc_id_t)) {
    auto targets = std::make_shared<std::vector<doc_id_t>>();
    targets->reserve(ranks);
    absl::c_copy_if(docs, std::back_inserter(*targets),
                    [](doc_id_t doc) { return !doc_limits::eof(doc); });
    maps.emplace_back(window).targets = std::move(targets);
    return;
  }
  const auto first = maps.size();
  auto rank = window.rank_begin;
  for (const auto doc : docs) {
    if (doc_limits::eof(doc)) {
      continue;
    }
    if (maps.size() == first ||
        maps.back().base + (rank - maps.back().rank_begin) != doc) {
      auto& run = maps.emplace_back(window);
      run.rank_begin = rank;
      run.base = doc;
    }
    maps.back().rank_end = ++rank;
  }
}

std::span<const DocMap> MapsOf(std::span<const DocMap> maps,
                               uint64_t source) noexcept {
  size_t first = 0;
  while (first != maps.size() && maps[first].source != source) {
    ++first;
  }
  auto end = first;
  while (end != maps.size() && maps[end].source == source) {
    ++end;
  }
  SDB_ASSERT(absl::c_none_of(maps.subspan(end), [&](const DocMap& map) {
    return map.source == source;
  }));
  return maps.subspan(first, end - first);
}

void AddTargets(const DocMap& map, DocumentMaskBuilder& out) {
  AddRanks(map, map.rank_begin, map.rank_end, out);
}

DocumentMaskBuilder& DocRemovalBuilder::Group(uint32_t index) {
  if (_last < _groups.size() && _groups[_last].first == index) {
    return _groups[_last].second;
  }
  auto it = absl::c_lower_bound(
    _groups, index,
    [](const auto& group, uint32_t key) { return group.first < key; });
  if (it == _groups.end() || it->first != index) {
    it = _groups.emplace(it, index, DocumentMaskBuilder{});
  }
  _last = static_cast<size_t>(it - _groups.begin());
  return it->second;
}

void DocRemovalBuilder::Add(uint32_t index, doc_id_t doc) {
  Group(index).Add(doc);
}

void DocRemovalBuilder::AddRange(uint32_t index, doc_id_t first,
                                 doc_id_t last) {
  Group(index).AddRange(first, last);
}

DocRemovalBuilder DocRemovalBuilder::Union(std::span<DocRemovalBuilder> parts,
                                           ParallelFor parallel) {
  absl::btree_map<uint32_t, std::vector<DocumentMaskBuilder>> indexed;
  for (auto& part : parts) {
    for (auto& [index, docs] : part._groups) {
      indexed[index].push_back(std::move(docs));
    }
    part._groups = {};
    part._last = 0;
  }
  std::vector<uint32_t> indexes;
  std::vector<std::vector<DocumentMaskBuilder>> groups;
  indexes.reserve(indexed.size());
  groups.reserve(indexed.size());
  for (auto& [index, docs] : indexed) {
    indexes.push_back(index);
    groups.push_back(std::move(docs));
  }
  auto united = DocumentMaskBuilder::Union(groups, parallel);
  DocRemovalBuilder out;
  out._groups.reserve(indexes.size());
  for (size_t i = 0; i != indexes.size(); ++i) {
    out._groups.emplace_back(indexes[i], std::move(united[i]));
  }
  return out;
}

std::shared_ptr<const DocRemoval> DocRemovalBuilder::Finish(
  const CompositeReader& reader, ParallelFor parallel) && {
  std::erase_if(_groups,
                [](const auto& group) { return group.second.Empty(); });
  std::vector<std::optional<DocumentMask>> masks(_groups.size());
  parallel(_groups.size(), [&](size_t i) {
    masks[i].emplace(
      std::move(_groups[i].second).Finish(DocumentMaskBuilder::kCanonical));
  });
  auto removal = std::make_shared<DocRemoval>();
  removal->groups.reserve(_groups.size());
  for (size_t i = 0; i != _groups.size(); ++i) {
    const auto index = _groups[i].first;
    SDB_ASSERT(index < reader.size());
    removal->groups.push_back({
      .segment = utils::downCast<SegmentReader>(reader[index]).GetImpl()->Id(),
      .docs = std::move(*masks[i]),
    });
  }
  _groups = {};
  _last = 0;
  return removal;
}

bool MapDocs(std::span<const DocMap> maps, const DocumentMask& docs,
             MappedDocsOut out) {
  if (maps.empty()) {
    return false;
  }
  SDB_ASSERT(SameSource(maps));
  const auto* mask = maps.front().mask.get();
  std::optional<DocumentMask> kept;
  if (mask && docs.Intersects(*mask)) {
    DocumentMaskBuilder live{docs};
    live.Subtract(*mask);
    kept.emplace(std::move(live).Take());
  }
  Runs holes{mask};
  uint64_t masked = 0;
  bool mapped = false;
  size_t next = 0;
  DocumentMask::Cursor cursor{kept ? *kept : docs};
  std::array<MaskRun, 64> runs;
  while (const auto count = cursor.ReadRuns(runs)) {
    for (const auto& run : std::span{runs}.first(count)) {
      masked += holes.SkipBefore(run.min);
      const uint64_t rank = run.min - doc_limits::min() - masked;
      const uint64_t end = rank + (uint64_t{run.max} - run.min + 1);
      while (next != maps.size() && maps[next].rank_end <= rank) {
        ++next;
      }
      if (next == maps.size()) {
        return mapped;
      }
      for (auto m = next; m != maps.size() && maps[m].rank_begin < end; ++m) {
        const auto from = std::max<uint64_t>(rank, maps[m].rank_begin);
        const auto to = std::min<uint64_t>(end, maps[m].rank_end);
        if (from < to) {
          AddRanks(maps[m], from, to, out(maps[m]));
          mapped = true;
        }
      }
    }
  }
  return mapped;
}

void MapRows(std::span<const DocMap> maps, std::span<const uint64_t> rows,
             MappedRowsOut out) {
  if (maps.empty()) {
    return;
  }
  SDB_ASSERT(SameSource(maps));
  Runs holes{maps.front().mask.get()};
  uint64_t masked = 0;
  size_t next = 0;
  std::vector<MappedRow> mapped;
  const auto flush = [&] {
    if (mapped.empty()) {
      return;
    }
    if (maps[next].targets) {
      absl::c_sort(mapped, [](const MappedRow& lhs, const MappedRow& rhs) {
        return lhs.row < rhs.row;
      });
    }
    out(maps[next], mapped);
    mapped.clear();
  };
  for (size_t i = 0; i < rows.size(); ++i) {
    SDB_ASSERT(i == 0 || rows[i - 1] <= rows[i]);
    const auto doc = static_cast<doc_id_t>(rows[i] + doc_limits::min());
    masked += holes.SkipBefore(doc);
    if (!holes.Empty() && holes.Front().min <= doc) {
      continue;
    }
    const uint64_t rank = rows[i] - masked;
    while (next != maps.size() && maps[next].rank_end <= rank) {
      flush();
      ++next;
    }
    if (next == maps.size()) {
      return;
    }
    if (rank < maps[next].rank_begin) {
      continue;
    }
    mapped.push_back(
      {.index = i, .row = TargetOf(maps[next], rank) - doc_limits::min()});
  }
  flush();
}

}  // namespace irs
