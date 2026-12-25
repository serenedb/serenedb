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

std::shared_ptr<const SegmentPatches> SegmentPatches::Unbound() const {
  return std::make_shared<const SegmentPatches>(_fields);
}

const SegmentPatches::Overlay& SegmentPatches::Get(
  const Segment& segment) const {
  const auto& built = _overlay.Get([&] {
    const auto& base = segment.Reader();
    Overlay overlay;
#ifdef SDB_DEV
    overlay.segment = &segment;
#endif
    overlay.patched.reserve(_fields.size());
    for (const auto& [field, patch] : _fields) {
      if (const auto* column = base.Column(field)) {
        SDB_ASSERT(column->Type() == patch->Type());
        overlay.patched.push_back(
          std::make_unique<const PatchedColumnReader>(*column, patch));
        continue;
      }
      overlay.patched.push_back(std::make_unique<const PatchedColumnReader>(
        std::make_unique<const NullColumnReader>(base.Database(), field,
                                                 patch->Type(), segment.Docs()),
        patch));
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
    return overlay;
  });
#ifdef SDB_DEV
  SDB_ASSERT(built.segment == &segment);
#endif
  return built;
}

}  // namespace irs
