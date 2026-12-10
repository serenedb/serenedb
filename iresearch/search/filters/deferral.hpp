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

#include <iresearch/common/types.hpp>
#include <span>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

enum class DeferredKind : uint8_t {
  Phrase,
  Wildcard,
  Geo,
  GeoDistance,
};

struct DeferredFilter {
  DeferredKind kind;
  const Filter* filter;
  field_id column;
  duckdb::LogicalType type;
  Filter::ptr owned;
};

struct Deferral {
  Deferral(TrackedAllocator<> alloc, std::span<const SegmentView> segments)
    : segments{segments}, filters{TrackedAllocator<DeferredFilter>{alloc}} {}

  std::span<const SegmentView> segments;
  TrackedVector<DeferredFilter> filters;
};

}  // namespace irs
