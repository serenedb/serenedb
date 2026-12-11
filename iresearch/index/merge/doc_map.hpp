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

#include <cstdint>
#include <iterator>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/resource_manager.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

enum class MergedDocOrder : uint8_t {
  Concatenated,
  Interleaved,
  Permuted,
};

struct DocRemap {
  explicit DocRemap(IResourceManager& rm) noexcept : id_map{{rm}} {}

  doc_id_t base_id = doc_limits::invalid();
  ManagedVector<doc_id_t> id_map;

  bool IsMasked(doc_id_t src) const noexcept {
    SDB_ASSERT(id_map.empty() || src < id_map.size());
    return !id_map.empty() && doc_limits::eof(id_map[src]);
  }

  doc_id_t Remap(doc_id_t src) const noexcept {
    if (!id_map.empty()) {
      SDB_ASSERT(src < id_map.size());
      return id_map[src];
    }
    return base_id + (src - doc_limits::min());
  }
};

inline uint64_t IdMapBytes(const SegmentView& reader) noexcept {
  return (reader.Docs() + uint64_t{doc_limits::min()}) * sizeof(doc_id_t);
}

struct MergeInput {
  MergeInput(const SegmentView* reader, IResourceManager& rm) noexcept
    : reader{reader}, remap{rm} {
    SDB_ASSERT(this->reader);
  }

  MergeInput(const SegmentView& reader, IResourceManager& rm) noexcept
    : MergeInput{&reader, rm} {}

  const SegmentView* reader;
  DocRemap remap;
};

using MergeDocMap = ManagedVector<MergeInput>;

template<typename Readers>
MergeDocMap MakeMergeDocMap(const Readers& readers, IResourceManager& rm) {
  MergeDocMap doc_map{{rm}};
  doc_map.reserve(std::size(readers));
  for (const auto& reader : readers) {
    doc_map.emplace_back(reader, rm);
  }
  return doc_map;
}

}  // namespace irs
