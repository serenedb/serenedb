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

#include <absl/functional/function_ref.h>

#include <span>

#include "iresearch/index/path_tree.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/filters/field_ref.hpp"

namespace irs {

inline bool NamesManyFields(const FieldRef& field) noexcept {
  return HasDescendantStep(field.path);
}

inline field_id ResolveField(const SegmentView& segment,
                             const FieldRef& field) {
  SDB_ASSERT(!NamesManyFields(field));
  return field.path.empty() ? field.id
                            : segment.Base().PathField(field.id, field.path);
}

void VisitReaders(const SegmentView& segment, const FieldRef& field,
                  DictRef dict,
                  absl::FunctionRef<void(const TermReader&)> visit);

bool PrefetchFields(const SegmentView& segment, const FieldRef& field,
                    bool wait);

bool PrefetchReaders(const SegmentView& segment, const FieldRef& field,
                     DictRef dict, bool wait,
                     absl::FunctionRef<bool(const TermReader&)> prefetch);

void PrefetchSegments(
  std::span<const SegmentView> segments,
  absl::FunctionRef<bool(const SegmentView& segment, bool wait)> prefetch);

}  // namespace irs
