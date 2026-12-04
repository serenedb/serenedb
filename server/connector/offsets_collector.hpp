////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <duckdb/common/types.hpp>
#include <iresearch/search/offsets/make.hpp>
#include <iresearch/search/offsets/root.hpp>
#include <iresearch/search/queries/prepared_state_visitor.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/memory_arena.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <iresearch/utils/tracked.hpp>
#include <memory>
#include <span>
#include <variant>
#include <vector>

#include "connector/highlight/highlight_types.h"

namespace irs {

class NGramSimilarityQuery;
class SegmentView;
struct TermReader;

}  // namespace irs
namespace sdb::connector {

struct FilterEntry {
  std::variant<const irs::PostingMeta*, const irs::FixedPhraseQuery*,
               const irs::VariadicPhraseQuery*,
               const irs::NGramSimilarityQuery*>
    filter;

  // Lazy: null until first use in a segment, then reused for all docs.
  irs::offsets::Root::ptr root = nullptr;
  bool absent = false;
};

struct FieldEntry {
  duckdb::idx_t output_idx = 0;
  irs::field_id id{irs::field_limits::invalid()};
  size_t limit = 0;
  const irs::TermReader* reader = nullptr;
  irs::ArenaAppender<FilterEntry> entries;
};

struct OffsetsState {
  explicit OffsetsState(irs::LocalBudget& budget)
    : memory{budget},
      fields{irs::TrackedAllocator<>{budget}},
      seen_cookies{irs::TrackedAllocator<>{budget}},
      scratch{irs::TrackedAllocator<>{budget}} {}

  void Add(duckdb::idx_t output_idx, irs::field_id id, size_t limit) {
    fields.push_back({
      .output_idx = output_idx,
      .id = id,
      .limit = limit,
      .entries = irs::ArenaAppender<FilterEntry>{memory.Arena()},
    });
  }

  void Clear() noexcept {
    memory.Rewind();
    seen_cookies.clear();
    for (auto& field : fields) {
      field.reader = nullptr;
      field.entries = irs::ArenaAppender<FilterEntry>{memory.Arena()};
    }
  }

  irs::PlanMemory memory;
  irs::TrackedVector<FieldEntry> fields;
  irs::containers::TrackedFlatHashSet<const irs::PostingMeta*> seen_cookies;
  irs::TrackedVector<irs::offsets::Range> scratch;
};

void PrepareFilterEntry(irs::PlanMemory& memory, FilterEntry& entry,
                        const irs::TermReader* reader);

void FillRowOffsets(OffsetsState& offsets, FieldEntry& field,
                    irs::doc_id_t doc_id, size_t max_pairs,
                    irs::TrackedVector<highlight::HitRange>& hits);

class OffsetsCollector final : public irs::PreparedStateVisitor {
 public:
  explicit OffsetsCollector(OffsetsState& offsets) noexcept
    : _offsets{offsets} {}

  bool Visit(const irs::BooleanQuery&, irs::score_t) final { return true; }
  bool Visit(const irs::ByNestedQuery&, irs::score_t) final { return false; }
  bool Visit(const irs::TermState& state, irs::score_t) final;
  bool Visit(const irs::MultiTermQuery&, const irs::MultiTermState& state,
             irs::score_t) final;
  bool Visit(const irs::FixedPhraseQuery& query, const irs::PhraseState& state,
             irs::score_t) final;
  bool Visit(const irs::VariadicPhraseQuery& query,
             const irs::PhraseState& state, irs::score_t) final;
  bool Visit(const irs::NGramSimilarityQuery& query,
             const irs::NGramState& state, irs::score_t) final;

 private:
  FieldEntry* FindField(const irs::TermReader* reader) noexcept;

  template<typename Q>
  void RecordQuery(const Q& query, const irs::TermReader* reader);

  OffsetsState& _offsets;
};

}  // namespace sdb::connector
