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

#include <algorithm>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/column_patch.hpp"
#include "iresearch/index/segment.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/lazy.hpp"
#include "iresearch/utils/owned.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class SegmentPatches {
 public:
  explicit SegmentPatches(std::span<const FieldPatch> fields)
    : _fields{fields.begin(), fields.end(), Allocator()} {
    for (const auto& [field, patch] : _fields) {
      _docs = std::max(_docs, static_cast<doc_id_t>(patch->Count()));
    }
  }
  SegmentPatches(const SegmentPatches&) = delete;
  SegmentPatches& operator=(const SegmentPatches&) = delete;

  std::span<const FieldPatch> Fields() const noexcept { return _fields; }
  doc_id_t Docs() const noexcept { return _docs; }

  void Prepare(const Segment& segment) const { Get(segment); }

  std::span<const ColumnReader* const> Columns(const Segment& segment) const {
    return Get(segment).columns;
  }
  const ColumnReader* Column(const Segment& segment, field_id field) const {
    const auto& by_field = Get(segment).by_field;
    const auto it = by_field.find(field);
    return it == by_field.end() ? nullptr : it->second;
  }

 private:
  struct Overlay {
    explicit Overlay(TrackedAllocator<> alloc,
                     std::span<const FieldPatch> fields,
                     const Segment& segment);
    ~Overlay() {
      DestroyEach(patched);
      DestroyEach(nulls);
    }

    ArenaAllocator arena;
    containers::Fixed<const ColumnReader*> nulls;
    containers::Fixed<const ColumnReader*> patched;
    TrackedVector<const ColumnReader*> columns;
    containers::TrackedFlatHashMap<field_id, const ColumnReader*> by_field;
  };

  TrackedAllocator<> Allocator() const noexcept {
    return TrackedAllocator<>{_budget};
  }
  const Overlay& Get(const Segment& segment) const;

  mutable LocalBudget _budget;
  TrackedVector<FieldPatch> _fields;
  doc_id_t _docs = 0;
  Lazy<Overlay> _overlay;
};

}  // namespace irs
