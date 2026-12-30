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

#pragma once

#include <memory>
#include <span>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/term_dict/meta.hpp"
#include "iresearch/formats/term_dict/reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/field_meta.hpp"

namespace irs::term_dict {

class SingleTermReader final : public TermReader {
 public:
  SingleTermReader(SegmentReader& owner, FieldHead&& head);

  SeekTermIterator::ptr iterator() const final;
  SeekTermIterator::ptr iterator(const RegexpAcceptor& a,
                                 const TermWalk& walk) const final;
  SeekTermIterator::ptr iterator(const LevenshteinAcceptor& a,
                                 const TermWalk& walk) const final;
  SeekTermIterator::ptr iterator(const LevenshteinPrefixAcceptor& a,
                                 const TermWalk& walk) const final;
  SeekTermIterator::ptr iterator(const RegexpConjunction& a,
                                 const TermWalk& walk) const final;
  SeekTermIterator::ptr iterator(const FuzzyConjunction& a,
                                 const TermWalk& walk) const final;

  PostingMeta Lookup(bytes_view term) const final {
    return term == min() ? _single.meta : PostingMeta{};
  }
  void LookupBatch(size_t count, TermAt term, FoundTerm found) const final;
  void ReadDocs(bytes_view term, Acceptor acceptor) const final;
  void ReadDocs(const PostingMeta& meta, Acceptor acceptor) const final;
  bool CoverRange(bytes_view from, bytes_view to,
                  TermVisitor visit) const final;

  PostingsHandles Handles() const noexcept final;

  const FieldMeta& meta() const noexcept final { return _meta; }
  size_t size() const noexcept final { return 1; }
  uint64_t docs_count() const noexcept final { return _single.meta.docs_count; }
  uint64_t total_term_freq() const noexcept final { return _total_term_freq; }
  bytes_view min() const noexcept final { return _term; }
  bytes_view max() const noexcept final { return _term; }
  void SampleTerms(
    uint64_t,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const final {
    const auto term = min();
    visit({&term, 1});
  }
  void SampleKeys(uint64_t, uint64_t,
                  absl::FunctionRef<void(bytes_view, bytes_view, uint64_t)>
                    visit) const final {
    visit({}, min(), 1);
  }
  bool HasScoreBounds() const noexcept final { return _has_score_bounds; }

  const PostingMeta& SingleMeta() const noexcept { return _single.meta; }
  const PostingPositions& SinglePositions() const noexcept {
    return _single.pos;
  }

 private:
  bool _has_score_bounds;
  const SegmentReader* _owner;
  FieldMeta _meta;
  PostingRecord _single;
  bstring _term;
  uint64_t _total_term_freq;
};

}  // namespace irs::term_dict
