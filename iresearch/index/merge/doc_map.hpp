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

#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {

enum class MergedDocOrder : uint8_t {
  Concatenated,
  Interleaved,
  Permuted,
};

struct DocRemap {
  doc_id_t base_id = doc_limits::kInvalid;
  TrackedVector<doc_id_t> id_map;

  bool IsMasked(uint32_t src) const noexcept {
    return doc_limits::eof(Remap(src));
  }

  doc_id_t Remap(uint32_t src) const noexcept {
    SDB_ASSERT(src < id_map.size());
    return id_map[src];
  }
};

inline uint64_t IdMapBytes(const SegmentView& reader) noexcept {
  return reader.Docs() * sizeof(doc_id_t);
}

struct MergeInput {
  explicit MergeInput(const SegmentView* reader) noexcept : reader{reader} {
    SDB_ASSERT(this->reader);
  }

  explicit MergeInput(const SegmentView& reader) noexcept
    : MergeInput{&reader} {}

  const SegmentView* reader;
  DocRemap remap;
};

using MergeDocMap = TrackedVector<MergeInput>;

template<typename Readers>
MergeDocMap MakeMergeDocMap(const Readers& readers) {
  MergeDocMap doc_map;
  doc_map.reserve(std::size(readers));
  for (const auto& reader : readers) {
    doc_map.emplace_back(reader);
  }
  return doc_map;
}

}  // namespace irs
