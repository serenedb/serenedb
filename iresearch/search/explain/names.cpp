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

#include "iresearch/search/explain/names.hpp"

#include <absl/algorithm/container.h>

namespace irs::explain {

PostingKey::PostingKey(const TermReader& reader,
                       const PostingMeta& meta) noexcept
  : reader{&reader}, meta{meta} {}

void TermNames::Add(const TermReader& reader, const PostingMeta& meta,
                    const PostingPositions& positions, bytes_view term) {
  auto& names = _names[PostingKey{reader, meta}];
  if (absl::c_none_of(names, [&](const Name& name) {
        return name.positions == positions && name.term == term;
      })) {
    names.push_back({.positions = positions, .term = bstring{term}});
  }
}

void TermNames::AddAll(const TermReader& reader, TermIterator& terms) {
  while (terms.next()) {
    Add(reader, terms.cookie(), terms.positions(), terms.value());
  }
}

const bstring* TermNames::Find(const TermReader& reader,
                               const PostingMeta& meta,
                               const PostingPositions& positions) const {
  const auto it = _names.find(PostingKey{reader, meta});
  if (it == _names.end()) {
    return nullptr;
  }
  const auto unique = [&](bool exact) -> std::pair<bool, const bstring*> {
    const bstring* found = nullptr;
    for (const auto& name : it->second) {
      if (exact && name.positions != positions) {
        continue;
      }
      if (found != nullptr && *found != name.term) {
        return {true, nullptr};
      }
      found = &name.term;
    }
    return {found != nullptr, found};
  };
  if (const auto [matched, found] = unique(true); matched) {
    return found;
  }
  return unique(false).second;
}

}  // namespace irs::explain
