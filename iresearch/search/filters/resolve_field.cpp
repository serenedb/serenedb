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

#include "iresearch/search/filters/resolve_field.hpp"

#include "iresearch/index/path_fields.hpp"
#include "iresearch/utils/parallel_for.hpp"

namespace irs {
namespace {

bytes_view NamedPath(const FieldRef& field) noexcept {
  return NamesManyFields(field) ? WithoutDescendantStep(field.path)
                                : bytes_view{field.path};
}

void VisitFields(const SegmentView& segment, const FieldRef& field,
                 absl::FunctionRef<void(field_id)> visit) {
  if (!NamesManyFields(field)) {
    visit(ResolveField(segment, field));
    return;
  }
  const auto prefix = NamedPath(field);
  if (prefix.empty()) {
    visit(field.id);
  }
  bstring key;
  AppendPathKey(key, field.id, prefix);
  segment.Base().VisitPaths(key, [&](field_id id, bytes_view) { visit(id); });
}

}  // namespace

void VisitReaders(const SegmentView& segment, const FieldRef& field,
                  DictRef dict,
                  absl::FunctionRef<void(const TermReader&)> visit) {
  VisitFields(segment, field, [&](field_id id) {
    for (const auto* reader : segment.Fields(id)) {
      const auto ref = reader->meta().dict;
      if (ref.member == dict.member &&
          IsJson(ref.layout) == IsJson(dict.layout)) {
        visit(*reader);
      }
    }
  });
}

bool PrefetchFields(const SegmentView& segment, const FieldRef& field,
                    bool wait) {
  const auto& base = segment.Base();
  if (!field.path.empty()) {
    if (base.PrefetchField(field_limits::kPaths) && !wait) {
      return true;
    }
    if (base.PrefetchPaths(field.id, NamedPath(field)) && !wait) {
      return true;
    }
  }
  bool fetching = false;
  VisitFields(segment, field,
              [&](field_id id) { fetching |= base.PrefetchField(id); });
  return fetching;
}

bool PrefetchReaders(const SegmentView& segment, const FieldRef& field,
                     DictRef dict, bool wait,
                     absl::FunctionRef<bool(const TermReader&)> prefetch) {
  bool fetching = PrefetchFields(segment, field, wait);
  if (fetching && !wait) {
    return true;
  }
  VisitReaders(segment, field, dict,
               [&](const TermReader& reader) { fetching |= prefetch(reader); });
  return fetching;
}

void PrefetchSegments(
  std::span<const SegmentView> segments,
  absl::FunctionRef<bool(const SegmentView& segment, bool wait)> prefetch) {
  if (segments.empty()) {
    return;
  }
  bool fetching = prefetch(segments.front(), false);
  if (segments.size() > 1) {
    fetching |= prefetch(segments.back(), false);
  }
  if (fetching) {
    ParallelFor(IoWorkers(), segments.size(),
                [&](size_t i) { prefetch(segments[i], true); });
  }
}

}  // namespace irs
