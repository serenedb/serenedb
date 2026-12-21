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

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/field_writer.hpp"
#include "iresearch/index/inverter/columnar_flush.hpp"
#include "iresearch/index/inverter/columnar_readers.hpp"

namespace irs {
namespace {

bool HasTerms(const FieldInverter* field) noexcept {
  return field && field->Log().Size() != 0;
}

std::span<const doc_id_t> SlotDocs(const std::vector<doc_id_t>& docs,
                                   const DocOrder& order,
                                   std::vector<doc_id_t>& remapped) {
  if (order.Empty()) {
    return docs;
  }
  remapped.resize(docs.size());
  absl::c_transform(docs, remapped.begin(),
                    [&](doc_id_t doc) { return order.NewDoc(doc); });
  absl::c_sort(remapped);
  return remapped;
}

}  // namespace

uint64_t FieldsInverter::ReorderBytes() const noexcept {
  uint64_t bytes = 0;
  for (const auto& member : _terms) {
    if (member.field) {
      bytes = std::max(bytes, ReorderScratchBytes(*member.field));
    }
  }
  return bytes;
}

void FieldsInverter::Flush(FieldSink& fw, FlushState& state,
                           const DocOrder& order) {
  IndexFeatures index_features{IndexFeatures::None};
  uint64_t keyed_dicts = 0;

  std::vector<const FieldsMap::value_type*> sorted;
  sorted.reserve(_fields_map.size());
  std::vector<PathEntry> paths;
  paths.reserve(_path_keys.size());
  for (const auto& item : _fields_map) {
    const auto& entry = item.second;
    bool used = false;
    for (const auto member : LayoutMembers(entry.layout)) {
      if (!IsTermMember(member)) {
        used = used || !_docs[entry.docs + DocIndex(member)].empty();
      } else if (const auto* field =
                   _terms[entry.terms + TermIndex(member)].field;
                 HasTerms(field)) {
        keyed_dicts += term_dict::KeyedDictsOf(field->Meta().index_features,
                                               field->Dictionary().Size());
        index_features |= field->Meta().index_features;
        used = true;
      }
    }
    if (!used) {
      continue;
    }
    sorted.push_back(&item);
    if (field_limits::IsPath(item.first)) {
      const auto number = PathNumberOf(item.first);
      SDB_ASSERT(number < _path_keys.size());
      paths.emplace_back(_path_keys[number], number);
      state.paths = std::max(state.paths, number + 1);
    }
  }
  state.index_features = index_features;
  keyed_dicts += term_dict::KeyedDictsOf(IndexFeatures::None, paths.size());

  absl::c_sort(sorted, [](const FieldsMap::value_type* lhs,
                          const FieldsMap::value_type* rhs) noexcept {
    return lhs->first < rhs->first;
  });
  absl::c_sort(paths, [](const PathEntry& lhs, const PathEntry& rhs) noexcept {
    return lhs.key < rhs.key;
  });

  ScatterScratch scratch;
  ScatteredField scattered{_allocator, scratch};
  ColumnarTermReader terms;
  std::vector<doc_id_t> slot_docs;

  fw.prepare(state, keyed_dicts);
  for (const auto* item : sorted) {
    const auto id = item->first;
    const auto& entry = item->second;
    for (const auto member : LayoutMembers(entry.layout)) {
      const DictRef dict{.layout = entry.layout, .member = member};
      if (!IsTermMember(member)) {
        if (const auto& docs = _docs[entry.docs + DocIndex(member)];
            !docs.empty()) {
          fw.WriteSlot(id, dict, SlotDocs(docs, order, slot_docs));
        }
        continue;
      }
      if (const auto* field = _terms[entry.terms + TermIndex(member)].field;
          HasTerms(field)) {
        scattered.Reset(*field, order);
        SDB_ASSERT(scattered.TermCount() != 0);
        terms.Reset(scattered);
        fw.write(dict, terms);
      }
    }
  }
  if (!paths.empty()) {
    const PathsReader reader{paths};
    fw.write(StringLayout::kStrings, reader);
  }
  fw.end();
}

}  // namespace irs
