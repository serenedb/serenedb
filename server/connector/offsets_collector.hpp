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

struct FieldMemory {
  explicit FieldMemory(irs::TrackedAllocator<> account)
    : budget{account}, plan{account} {}

  irs::TrackedAllocator<> Account() noexcept {
    return irs::TrackedAllocator<>{budget};
  }

  irs::LocalBudget budget;
  irs::PlanMemory plan;
};

// Per-field state, rebuilt on each segment transition.
struct FieldState {
  explicit FieldState(irs::TrackedAllocator<> account)
    : memory{std::make_unique<FieldMemory>(account)} {}

  const irs::TermReader* reader = nullptr;
  std::unique_ptr<FieldMemory> memory;
  irs::TrackedVector<FilterEntry> entries{memory->Account()};
  irs::containers::TrackedFlatHashSet<const irs::PostingMeta*> seen_cookies{
    memory->Account()};
  irs::TrackedVector<irs::offsets::Range> scratch{memory->Account()};

  void Clear() noexcept {
    reader = nullptr;
    entries.clear();
    memory->plan.Rewind();
    seen_cookies.clear();
  }
};

struct FieldEntry {
  duckdb::idx_t output_idx = 0;
  irs::field_id id{irs::field_limits::invalid()};
  size_t limit = 0;
  FieldState state;
};

void PrepareFilterEntry(irs::PlanMemory& memory, FilterEntry& entry,
                        const irs::TermReader* reader);

void FillRowOffsets(FieldState& state, irs::doc_id_t doc_id, size_t max_pairs,
                    irs::TrackedVector<highlight::HitRange>& hits);

class OffsetsCollector final : public irs::PreparedStateVisitor {
 public:
  explicit OffsetsCollector(std::span<FieldEntry> entries) noexcept
    : _entries{entries} {}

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
  FieldState* FindFieldState(const irs::TermReader* reader) noexcept;

  template<typename Q>
  void RecordQuery(const Q& query, const irs::TermReader* reader);

  std::span<FieldEntry> _entries;
};

}  // namespace sdb::connector
