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

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <memory>
#include <span>
#include <tuple>
#include <utility>

#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

class SegmentView;

struct DocMap {
  uint64_t source = 0;
  uint64_t target = 0;
  std::shared_ptr<const DocumentMask> mask;
  uint32_t rank_begin = 0;
  uint32_t rank_end = 0;
  uint32_t base = doc_limits::kMin;
  std::shared_ptr<const TrackedVector<doc_id_t>> targets;
};

inline uint32_t TargetOf(const DocMap& map, uint32_t rank) noexcept {
  SDB_ASSERT(map.rank_begin <= rank && rank < map.rank_end);
  const auto offset = rank - map.rank_begin;
  return map.targets ? (*map.targets)[offset] : map.base + offset;
}

void AppendDocMaps(const DocMap& window, std::span<const doc_id_t> docs,
                   TrackedVector<DocMap>& maps);

struct DocRemoval {
  struct Group {
    uint64_t segment = 0;
    DocumentMask docs;
  };

  TrackedVector<Group> groups;
};

class DocRemovalBuilder {
 public:
  void Add(uint32_t index, doc_id_t doc) { Group(index).Add(doc); }
  void AddRange(uint32_t index, doc_id_t first, doc_id_t last) {
    Group(index).AddRange(first, last);
  }
  DocumentMaskBuilder& Group(uint32_t index);
  static DocRemovalBuilder Union(std::span<DocRemovalBuilder> parts,
                                 Parallel parallel = Serial);

  bool Empty() const noexcept {
    return absl::c_all_of(
      _groups, [](const auto& group) { return group.second.Empty(); });
  }

  std::shared_ptr<const DocRemoval> Finish(
    std::span<const SegmentView> segments, Parallel parallel = Serial) &&;

 private:
  TrackedVector<std::pair<uint32_t, DocumentMaskBuilder>> _groups;
  size_t _last = 0;
};

inline constexpr auto kBySourceRank = [](const DocMap& lhs,
                                         const DocMap& rhs) noexcept {
  return std::tie(lhs.source, lhs.rank_begin) <
         std::tie(rhs.source, rhs.rank_begin);
};

void ForEachSourceMaps(auto&& maps, auto&& visit) {
  const std::span all{maps};
  for (size_t first = 0; first != all.size();) {
    auto end = first + 1;
    while (end != all.size() && all[end].source == all[first].source) {
      ++end;
    }
    visit(all.subspan(first, end - first));
    first = end;
  }
}

std::span<const DocMap> MapsOf(std::span<const DocMap> maps,
                               uint64_t source) noexcept;

void AddTargets(const DocMap& map, DocumentMaskBuilder& out);

using MappedDocsOut = absl::FunctionRef<DocumentMaskBuilder&(const DocMap&)>;

bool MapDocs(std::span<const DocMap> maps, const DocumentMask& docs,
             MappedDocsOut out);

struct MappedRow {
  size_t index = 0;
  uint64_t row = 0;
};

using MappedRowsOut =
  absl::FunctionRef<void(const DocMap&, std::span<const MappedRow>)>;

void MapRows(std::span<const DocMap> maps, std::span<const uint64_t> rows,
             MappedRowsOut out);

}  // namespace irs
