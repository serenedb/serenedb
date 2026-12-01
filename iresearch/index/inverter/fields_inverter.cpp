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

#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/field_writer.hpp"
#include "iresearch/index/inverter/columnar_readers.hpp"

namespace irs {
namespace {

bool HasTerms(const FieldInverter* field) noexcept {
  return field && field->Log().Size() != 0;
}

}  // namespace

void FieldsInverter::Flush(FieldSink& fw, FlushState& state) {
  IndexFeatures index_features{IndexFeatures::None};
  uint64_t keyed_dicts = 0;

  TrackedVector<const FieldsMap::value_type*> sorted{state.alloc};
  sorted.reserve(_fields_map.size());
  for (const auto& item : _fields_map) {
    const auto& entry = item.second;
    bool used = false;
    for (const auto member : LayoutMembers(entry.layout)) {
      if (!IsTermMember(member)) {
        used = used || !_docs[entry.docs + DocIndex(member)].empty();
      } else if (const auto* field =
                   _terms[entry.terms + TermIndex(member)].field;
                 HasTerms(field)) {
        if (field->Dictionary().Size() != 1) {
          keyed_dicts += term_dict::KeyedDictsOf(field->Meta().index_features);
        }
        index_features |= field->Meta().index_features;
        used = true;
      }
    }
    if (used) {
      sorted.push_back(&item);
    }
  }
  state.index_features = index_features;

  absl::c_sort(sorted, [](const FieldsMap::value_type* lhs,
                          const FieldsMap::value_type* rhs) noexcept {
    return lhs->first < rhs->first;
  });

  auto allocator = DuckAllocator(state.alloc);
  InverterMemory mem{allocator};
  ScatterScratch scratch{state.alloc};
  ScatteredField scattered{mem, scratch};
  ColumnarTermReader terms;

  fw.prepare(state, keyed_dicts);
  for (const auto* item : sorted) {
    const auto id = item->first;
    const auto& entry = item->second;
    for (const auto member : LayoutMembers(entry.layout)) {
      const DictRef dict{.layout = entry.layout, .member = member};
      if (!IsTermMember(member)) {
        if (const auto& docs = _docs[entry.docs + DocIndex(member)];
            !docs.empty()) {
          fw.WriteSlot(id, dict, {docs.data(), docs.size()});
        }
        continue;
      }
      if (const auto* field = _terms[entry.terms + TermIndex(member)].field;
          HasTerms(field)) {
        scattered.Reset(*field);
        SDB_ASSERT(scattered.TermCount() != 0);
        terms.Reset(scattered);
        fw.write(dict, terms);
      }
    }
  }
  fw.end();
}

}  // namespace irs
