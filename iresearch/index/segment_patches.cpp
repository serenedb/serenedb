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
#include <absl/cleanup/cleanup.h>

#include "iresearch/formats/column/column_reader.hpp"

namespace irs {

SegmentPatches::Overlay::Overlay(TrackedAllocator<> alloc,
                                 std::span<const FieldPatch> fields,
                                 const Segment& segment)
  : arena{alloc.Budget()}, columns{alloc}, by_field{alloc} {
  absl::Cleanup destroy = [this] noexcept {
    DestroyEach(patched);
    DestroyEach(nulls);
  };
  const auto& base = segment.Columns();
  if (!fields.empty()) {
    nulls = containers::Fixed<const ColumnReader*>{arena, fields.size()};
    patched = containers::Fixed<const ColumnReader*>{arena, fields.size()};
  }
  for (size_t i = 0; i != fields.size(); ++i) {
    const auto& [field, patch] = fields[i];
    const auto* column = base.Column(field);
    if (column) {
      SDB_ASSERT(column->Type() == patch->Type());
    } else {
      nulls[i] =
        MakeArenaUnique<NullColumnReader>(arena, base.Database(), field,
                                          patch->Type(), segment.Docs(), arena)
          .release();
      column = nulls[i];
    }
    patched[i] =
      MakeArenaUnique<PatchedColumnReader>(arena, *column, patch, arena)
        .release();
  }
  const auto index = [&](const ColumnReader& column) {
    by_field.emplace(column.Id(), &column);
    columns.push_back(&column);
  };
  columns.reserve(base.Columns().size() + patched.size());
  for (const auto* column : base.Columns()) {
    const auto it = absl::c_find_if(patched, [&](const auto& reader) {
      return reader->Id() == column->Id();
    });
    index(it == patched.end() ? *column : **it);
  }
  for (const auto& column : patched) {
    if (!base.HasColumn(column->Id())) {
      index(*column);
    }
  }
  std::move(destroy).Cancel();
}

const SegmentPatches::Overlay& SegmentPatches::Get(
  const Segment& segment) const {
  return _overlay.Get([&] { return Overlay{Allocator(), _fields, segment}; });
}

}  // namespace irs
