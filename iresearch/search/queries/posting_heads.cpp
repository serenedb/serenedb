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

#include "iresearch/search/queries/posting_heads.hpp"

#include <span>

#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/search/queries/multiterm_state.hpp"
#include "iresearch/search/queries/phrase_state.hpp"
#include "iresearch/search/queries/prepared_state_visitor.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/small_vector.hpp"

namespace irs {
namespace {

class PostingHeads final : public PreparedStateVisitor {
 public:
  explicit PostingHeads(TrackedAllocator<> alloc) : _doc{alloc}, _pos{alloc} {}

  bool Visit(const BooleanQuery&, score_t) final { return true; }
  bool Visit(const ByNestedQuery&, score_t) final { return true; }
  bool Visit(const TermState& state, score_t) final {
    Add(state.reader, state.cookie, false);
    return true;
  }
  bool Visit(const MultiTermQuery&, const MultiTermState& state,
             score_t) final {
    for (const auto& entry : state.Terms()) {
      Add(state.Reader(), entry.cookie, false);
    }
    return true;
  }
  bool Visit(const FixedPhraseQuery&, const PhraseState& state, score_t) final {
    AddAll(state);
    return true;
  }
  bool Visit(const VariadicPhraseQuery&, const PhraseState& state,
             score_t) final {
    AddAll(state);
    return true;
  }
  bool Visit(const NGramSimilarityQuery&, const NGramState& state,
             score_t) final {
    AddAll(state);
    return true;
  }

  void Prefetch(uint32_t min_lists) {
    if (_lists < min_lists) {
      return;
    }
    _doc.Prefetch();
    _pos.Prefetch();
  }

 private:
  // The heads of the posting lists in one of the segment's files
  class Heads {
   public:
    explicit Heads(TrackedAllocator<> alloc)
      : _extents{TrackedAllocator<duckdb::FileRange>{alloc}} {}

    void Add(const duckdb::InputFile& in, uint64_t offset) {
      SDB_ASSERT(!_file || _file == &in);
      _file = &in;
      _extents.push_back(
        {.offset = offset, .size = duckdb::PageResidency::PAGE_SIZE});
    }
    void Prefetch() {
      if (_file) {
        _file->Prefetch(std::span{_extents.data(), _extents.size()});
      }
    }

   private:
    const duckdb::InputFile* _file = nullptr;
    containers::TrackedSmallVector<duckdb::FileRange, 16> _extents;
  };

  void AddAll(const PostingsState& state) {
    for (const auto& meta : state.metas) {
      Add(state.reader, meta, true);
    }
  }

  void Add(const TermReader* reader, const PostingMeta& meta, bool positions) {
    if (reader == nullptr) {
      return;
    }
    const auto handles = reader->Handles();
    if (handles.doc && DocExtent(meta) != 0) {
      ++_lists;
      _doc.Add(*handles.doc, meta.doc_start);
      if (meta.docs_count > doc_limits::kBlockSize) {
        _doc.Add(*handles.doc, meta.doc_start + meta.doc_delta);
      }
    }
    if (positions && handles.pos && meta.docs_count != 0) {
      ++_lists;
      _pos.Add(*handles.pos, meta.pos_start);
    }
  }

  Heads _doc;
  Heads _pos;
  uint32_t _lists = 0;
};

}  // namespace

void PrefetchPostingHeads(const QueryBuilder& query, uint32_t min_lists,
                          TrackedAllocator<> alloc) {
  PostingHeads heads{alloc};
  query.Visit(heads, kNoBoost);
  heads.Prefetch(min_lists);
}

}  // namespace irs
