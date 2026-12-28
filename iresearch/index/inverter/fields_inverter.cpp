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

#include <utility>

#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/field_writer.hpp"
#include "iresearch/index/inverter/columnar_flush.hpp"
#include "iresearch/index/inverter/columnar_readers.hpp"

namespace irs {
namespace {

bool HasTerms(const FieldInverter* field) noexcept {
  return field && field->Log().Size() != 0;
}

}  // namespace

void FieldsInverter::Flush(FieldSink& fw, FlushState& state,
                           const DocOrder& order) {
  IndexFeatures index_features{IndexFeatures::None};
  uint64_t keyed_dicts = 0;
  const auto is_used = [&](const FieldMembers& members) {
    bool used = false;
    for (const auto member : LayoutMembers(members.layout)) {
      if (!IsTermMember(member)) {
        used = used || !members.docs[DocIndex(member)].Empty();
      } else if (const auto* field = members.terms[TermIndex(member)].field;
                 HasTerms(field)) {
        keyed_dicts += term_dict::KeyedDictsOf(field->Meta().index_features,
                                               field->Dictionary().Size());
        index_features |= field->Meta().index_features;
        used = true;
      }
    }
    return used;
  };

  std::vector<const FieldMembers*> sorted;
  sorted.reserve(_members.size() + _path_members.size());
  for (const auto& [_, members] : _members) {
    if (is_used(members)) {
      sorted.emplace_back(&members);
    }
  }
  absl::c_sort(sorted,
               [](const FieldMembers* lhs, const FieldMembers* rhs) noexcept {
                 return lhs->id < rhs->id;
               });
  std::vector<uint32_t> path_nodes;
  for (const auto* members : _path_members) {
    if (members && is_used(*members)) {
      sorted.emplace_back(members);
      path_nodes.emplace_back(PathNumberOf(members->id));
    }
  }
  state.paths = path_nodes.empty() ? 0 : _paths.Size();
  state.index_features = index_features;
  keyed_dicts +=
    term_dict::KeyedDictsOf(IndexFeatures::None, path_nodes.size());

  ScatterScratch scratch;
  std::vector<doc_id_t> moved;
  ScatteredField scattered{_allocator, scratch};
  ColumnarTermReader terms;

  fw.prepare(state, keyed_dicts);
  for (const auto* members : sorted) {
    for (const auto member : LayoutMembers(members->layout)) {
      const DictRef dict{.layout = members->layout, .member = member};
      if (!IsTermMember(member)) {
        const auto& docs = members->docs[DocIndex(member)];
        if (docs.Empty()) {
          continue;
        }
        const bool moves = !order.Empty() && !docs.Covers(order.new2old.size());
        auto cursor = moves ? DocRangesCursor{ReorderedDocs(docs, order, moved)}
                            : DocRangesCursor{docs};
        fw.WriteSlot(members->id, dict, cursor);
        continue;
      }
      if (const auto* field = members->terms[TermIndex(member)].field;
          HasTerms(field)) {
        scattered.Reset(*field, order);
        SDB_ASSERT(scattered.TermCount() != 0);
        terms.Reset(scattered);
        fw.write(dict, terms);
      }
    }
  }
  if (!path_nodes.empty()) {
    const auto paths = _paths.KeysOf(std::move(path_nodes));
    const PathsReader reader{paths};
    fw.write(StringLayout::kStrings, reader);
  }
  fw.end();
}

}  // namespace irs
