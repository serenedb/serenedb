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

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace irs {

class SegmentPatches {
 public:
  explicit SegmentPatches(TrackedVector<FieldPatch> fields)
    : _fields{std::move(fields)} {
    for (const auto& [field, patch] : _fields) {
      _docs = std::max(_docs, static_cast<uint32_t>(patch->Count()));
    }
  }
  SegmentPatches(const SegmentPatches&) = delete;
  SegmentPatches& operator=(const SegmentPatches&) = delete;

  std::span<const FieldPatch> Fields() const noexcept { return _fields; }
  uint32_t Docs() const noexcept { return _docs; }

  std::shared_ptr<const SegmentPatches> Unbound() const {
    return std::make_shared<const SegmentPatches>(_fields);
  }

  std::span<const ColumnReader* const> Columns(const Segment& segment) const {
    return Get(segment).columns;
  }
  const ColumnReader* Column(const Segment& segment, field_id field) const {
    const auto& by_field = Get(segment).by_field;
    return irs::FindIn(by_field, field);
  }

 private:
  struct Overlay {
#ifdef SDB_DEV
    const Segment* segment = nullptr;
#endif
    std::vector<std::unique_ptr<const ColumnReader>> patched;
    std::vector<const ColumnReader*> columns;
    containers::FlatHashMap<field_id, const ColumnReader*> by_field;
  };

  const Overlay& Get(const Segment& segment) const;

  TrackedVector<FieldPatch> _fields;
  uint32_t _docs = 0;
  Lazy<Overlay> _overlay;
};

}  // namespace irs
