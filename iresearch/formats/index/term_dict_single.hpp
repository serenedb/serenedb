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

#include <duckdb/common/types/string_type.hpp>
#include <memory>
#include <span>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/index/term_dict_meta.hpp"
#include "iresearch/formats/index/term_dict_reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/field_meta.hpp"

namespace irs::term_dict {

class SingleTermReader final : public TermReader {
 public:
  SingleTermReader(SegmentIndex& owner, const FieldHead& head);

  SeekTermIterator::ptr iterator(ArenaAllocator& arena) const final;
  SeekTermIterator::ptr iterator(const RegexpAcceptor& a,
                                 ArenaAllocator& arena) const final;
  SeekTermIterator::ptr iterator(const LevenshteinAcceptor& a,
                                 ArenaAllocator& arena) const final;
  SeekTermIterator::ptr iterator(const LevenshteinPrefixAcceptor& a,
                                 ArenaAllocator& arena) const final;
  SeekTermIterator::ptr iterator(const RegexpConjunction& a,
                                 ArenaAllocator& arena) const final;
  SeekTermIterator::ptr iterator(const FuzzyConjunction& a,
                                 ArenaAllocator& arena) const final;

  PostingMeta Lookup(bytes_view term) const final {
    return term == min() ? _single : PostingMeta{};
  }
  void LookupBatch(size_t count, TermAt term, FoundTerm found) const final;
  void ReadDocs(bytes_view term, Acceptor acceptor) const final {
    ReadPostingDocs(*this, Lookup(term), acceptor);
  }
  void ReadDocs(const PostingMeta& meta, Acceptor acceptor) const final {
    ReadPostingDocs(*this, meta, acceptor);
  }
  bool CoverRange(bytes_view from, bytes_view to,
                  TermVisitor visit) const final;

  PostingsHandles Handles() const noexcept final;

  const FieldMeta& meta() const noexcept final { return _meta; }
  size_t size() const noexcept final { return 1; }
  uint64_t docs_count() const noexcept final { return _single.docs_count; }
  bytes_view min() const noexcept final { return _term.AsBytesView(); }
  bytes_view max() const noexcept final { return _term.AsBytesView(); }
  void SampleTerms(
    uint64_t,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const final {
    const auto term = min();
    visit({&term, 1});
  }
  bool HasScoreBounds() const noexcept final { return _has_score_bounds; }
  Attribute* GetMutable(TypeInfo::type_id type) noexcept final;

  TermPostings& PostingsOf(IndexFeatures features, const PostingMeta& meta,
                           PostingsSlot& slot) const;
  void VisitPostings(IndexFeatures features, const PostingMeta& meta,
                     absl::FunctionRef<void(TermPostings&)> visit) const;
  const PostingMeta& SingleMeta() const noexcept { return _single; }

 private:
  const SegmentIndex* _owner;
  FieldMeta _meta;
  PostingMeta _single;
  duckdb::string_t _term;
  FreqAttr _freq;
  bool _has_score_bounds;
};

}  // namespace irs::term_dict
