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

#include <cstdint>
#include <iterator>
#include <span>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

enum class MergedDocOrder : uint8_t {
  Concatenated,
  Interleaved,
  Permuted,
};

struct DocRemap {
  doc_id_t base_id = doc_limits::kInvalid;
  std::vector<doc_id_t> id_map;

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

struct SourceField {
  field_id merged;
  field_id source;
};

inline field_id SourceFieldOf(std::span<const SourceField> fields,
                              field_id merged) noexcept {
  if (!field_limits::IsPath(merged)) {
    return merged;
  }
  const auto it = absl::c_lower_bound(
    fields, merged,
    [](const SourceField& field, field_id id) { return field.merged < id; });
  return it != fields.end() && it->merged == merged ? it->source
                                                    : field_limits::invalid();
}

struct MergeInput {
  explicit MergeInput(const SegmentView* reader) noexcept : reader{reader} {
    SDB_ASSERT(this->reader);
  }

  explicit MergeInput(const SegmentView& reader) noexcept
    : MergeInput{&reader} {}

  const SegmentView* reader;
  DocRemap remap;
  std::vector<SourceField> fields;
};

using MergeDocMap = std::vector<MergeInput>;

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
