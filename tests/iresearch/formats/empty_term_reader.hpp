////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2017 ArangoDB GmbH, Cologne, Germany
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

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/field_meta.hpp"

namespace irs {

// term_reader implementation with docs_count but without terms
class EmptyTermReader final : public irs::TermReader {
 public:
  constexpr explicit EmptyTermReader(uint64_t docs_count) noexcept
    : _docs_count{docs_count} {}

  using TermReader::iterator;
  SeekTermIterator::ptr iterator() const noexcept final {
    return SeekTermIterator::empty();
  }

  SeekTermIterator::ptr iterator(const RegexpAcceptor&,
                                 const TermWalk&) const noexcept final {
    return SeekTermIterator::empty();
  }

  SeekTermIterator::ptr iterator(const LevenshteinAcceptor&,
                                 const TermWalk&) const noexcept final {
    return SeekTermIterator::empty();
  }

  SeekTermIterator::ptr iterator(const LevenshteinPrefixAcceptor&,
                                 const TermWalk&) const noexcept final {
    return SeekTermIterator::empty();
  }

  SeekTermIterator::ptr iterator(const RegexpConjunction&,
                                 const TermWalk&) const noexcept final {
    return SeekTermIterator::empty();
  }

  SeekTermIterator::ptr iterator(const FuzzyConjunction&,
                                 const TermWalk&) const noexcept final {
    return SeekTermIterator::empty();
  }

  PostingMeta Lookup(bytes_view) const noexcept final { return {}; }
  void LookupBatch(size_t, TermAt, FoundTerm) const noexcept final {}
  bool CoverRange(bytes_view, bytes_view, TermVisitor) const noexcept final {
    return false;
  }

  void ReadDocs(bytes_view, Acceptor acceptor) const noexcept final {}
  void ReadDocs(const PostingMeta&, Acceptor) const noexcept final {}

  const FieldMeta& meta() const noexcept final { return FieldMeta::kEmpty; }

  // total number of terms
  size_t size() const noexcept final {
    return 0;  // no terms in reader
  }

  // total number of documents
  uint64_t docs_count() const noexcept final { return _docs_count; }

  uint64_t total_term_freq() const noexcept final { return 0; }

  bytes_view min() const noexcept final { return {}; }
  bytes_view max() const noexcept final { return {}; }

  bool HasScoreBounds() const noexcept final { return false; }

  PostingsHandles Handles() const noexcept final { return {}; }

 private:
  uint64_t _docs_count;
};

}  // namespace irs
