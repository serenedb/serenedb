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

#include <utility>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct FieldRef {
  field_id id = field_limits::invalid();
  bstring path;

  auto operator<=>(const FieldRef&) const noexcept = default;
};

template<typename H>
H AbslHashValue(H h, const FieldRef& field) {
  return H::combine(std::move(h), field.id,
                    ViewCast<char>(bytes_view{field.path}));
}

inline field_id ResolveField(const SegmentView& segment,
                             const FieldRef& field) {
  return field.path.empty() ? field.id
                            : segment.Base().PathField(field.id, field.path);
}

}  // namespace irs
