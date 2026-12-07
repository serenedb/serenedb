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

#include "iresearch/index/segment_patches.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/formats/column/column_reader.hpp"

namespace irs {

const SegmentPatches::Overlay& SegmentPatches::Get(
  const Segment& segment) const {
  _built.Call([&] {
    const auto& base = segment.Columns();
    auto& overlay = _overlay.emplace(Allocator());
    auto& arena = overlay.arena;
    if (!_fields.empty()) {
      overlay.nulls =
        containers::Fixed<ColumnReader::Owned>{arena, _fields.size()};
      overlay.patched =
        containers::Fixed<ColumnReader::Owned>{arena, _fields.size()};
    }
    for (size_t i = 0; i != _fields.size(); ++i) {
      const auto& [field, patch] = _fields[i];
      const auto* column = base.Column(field);
      if (column) {
        SDB_ASSERT(column->Type() == patch->Type());
      } else {
        overlay.nulls[i] = MakeArenaUnique<NullColumnReader>(
          arena, base.Database(), field, patch->Type(), segment.Docs(), arena);
        column = overlay.nulls[i].get();
      }
      overlay.patched[i] =
        MakeArenaUnique<PatchedColumnReader>(arena, *column, patch, arena);
    }
    const auto index = [&](const ColumnReader& column) {
      overlay.by_field.emplace(column.Id(), &column);
      overlay.columns.push_back(&column);
    };
    overlay.columns.reserve(base.Columns().size() + overlay.patched.size());
    for (const auto* column : base.Columns()) {
      const auto it = absl::c_find_if(
        overlay.patched,
        [&](const auto& patched) { return patched->Id() == column->Id(); });
      index(it == overlay.patched.end() ? *column : **it);
    }
    for (const auto& column : overlay.patched) {
      if (!base.HasColumn(column->Id())) {
        index(*column);
      }
    }
  });
  return *_overlay;
}

}  // namespace irs
