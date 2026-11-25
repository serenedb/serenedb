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
#include <vector>

#include "iresearch/index/document_mask.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/parallel_for.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

class CompositeReader;

struct DocMap {
  uint64_t source = 0;
  uint64_t target = 0;
  std::shared_ptr<const DocumentMask> mask;
  doc_id_t rank_begin = 0;
  doc_id_t rank_end = 0;
  doc_id_t base = doc_limits::min();
  std::shared_ptr<const std::vector<doc_id_t>> targets;
};

inline doc_id_t TargetOf(const DocMap& map, uint64_t rank) noexcept {
  SDB_ASSERT(map.rank_begin <= rank && rank < map.rank_end);
  const auto offset = rank - map.rank_begin;
  return map.targets ? (*map.targets)[offset]
                     : static_cast<doc_id_t>(map.base + offset);
}

class DocMapRuns {
 public:
  DocMapRuns(DocMap source, std::vector<DocMap>& maps) noexcept
    : _source{std::move(source)}, _maps{maps}, _first{maps.size()} {}

  void Add(doc_id_t rank, doc_id_t doc) {
    if (_maps.size() == _first || _maps.back().rank_end != rank ||
        _maps.back().base + (rank - _maps.back().rank_begin) != doc) {
      auto& run = _maps.emplace_back(_source);
      run.rank_begin = rank;
      run.base = doc;
    }
    _maps.back().rank_end = rank + 1;
  }

  void Finish();

 private:
  DocMap _source;
  std::vector<DocMap>& _maps;
  size_t _first;
};

struct DocRemoval {
  struct Group {
    uint64_t segment = 0;
    DocumentMask docs;
  };

  std::vector<Group> groups;
};

class DocRemovalBuilder {
 public:
  void Add(uint32_t index, doc_id_t doc);
  void AddRange(uint32_t index, doc_id_t first, doc_id_t last);
  DocumentMaskBuilder& Group(uint32_t index);
  static DocRemovalBuilder Union(std::span<DocRemovalBuilder> parts,
                                 ParallelFor parallel = SerialFor);

  bool Empty() const noexcept {
    return absl::c_all_of(
      _groups, [](const auto& group) { return group.second.Empty(); });
  }

  std::shared_ptr<const DocRemoval> Finish(const CompositeReader& reader,
                                           ParallelFor parallel = SerialFor) &&;

 private:
  std::vector<std::pair<uint32_t, DocumentMaskBuilder>> _groups;
  size_t _last = 0;
};

template<typename Visit>
void ForEachSourceMaps(std::span<const DocMap> maps, Visit&& visit) {
  for (size_t first = 0; first != maps.size();) {
    auto end = first + 1;
    while (end != maps.size() && maps[end].source == maps[first].source) {
      ++end;
    }
    visit(maps.subspan(first, end - first));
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
