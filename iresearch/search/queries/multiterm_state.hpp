////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

struct TermReader;

class MultiTermState {
 public:
  struct Entry {
    PostingMeta cookie;
    score_t boost = kNoBoost;
    const byte_type* stats = nullptr;
  };

  explicit MultiTermState(QueryMemory& memory)
    : _terms{memory.Arena().Account()} {}

  void Prepare(const TermReader* reader) {
    SDB_ASSERT(reader);
    SDB_ASSERT(!_reader || _reader == reader);
    _reader = reader;
  }

  bool Empty() const noexcept { return _terms.empty(); }
  const auto* Reader() const noexcept { return _reader; }

  void MarkRangePostings() noexcept { _range_postings = true; }
  bool HasRangePostings() const noexcept { return _range_postings; }

  void Push(const PostingMeta& cookie, score_t boost,
            const byte_type* stats = nullptr) {
    _terms.emplace_back(cookie, boost, stats);
  }

  std::span<Entry> Walked() noexcept { return _terms; }

  void Seal() { _terms.shrink_to_fit(); }

  void Release() noexcept {
    TrackedVector<Entry>{_terms.get_allocator()}.swap(_terms);
  }

  std::span<const Entry> Terms() const noexcept { return _terms; }
  auto TermsSize() const { return _terms.size(); }

 private:
  const TermReader* _reader = nullptr;
  TrackedVector<Entry> _terms;
  bool _range_postings = false;
};

}  // namespace irs
