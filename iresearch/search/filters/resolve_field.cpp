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

namespace irs {

void VisitReaders(const SegmentView& segment, const FieldRef& field,
                  DictRef dict,
                  absl::FunctionRef<void(const TermReader&)> visit) {
  const auto open = [&](field_id id, DictRef ref) {
    if (const auto* reader = segment.Field(id, ref)) {
      visit(*reader);
    }
  };
  if (!NamesManyFields(field)) {
    open(ResolveField(segment, field), dict);
    return;
  }
  const auto prefix = WithoutDescendantStep(field.path);
  if (prefix.empty()) {
    open(field.id, {.layout = DictLayout::Json, .member = dict.member});
  }
  segment.Base().VisitPathFields(
    field.id, prefix, [&](field_id id, bytes_view path) {
      open(id, {.layout =
                  HasArrayStep(path) ? DictLayout::JsonList : DictLayout::Json,
                .member = dict.member});
    });
}

}  // namespace irs
