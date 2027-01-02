////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/functional/function_ref.h>

#include <memory>
#include <span>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/utils/automaton/conjunction_acceptor.hpp"
#include "iresearch/utils/automaton/levenshtein_acceptor.hpp"
#include "iresearch/utils/automaton/regexp_acceptor.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/attribute_provider.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

struct FieldMeta;

struct PostingsHandles {
  const duckdb::InputFile* doc = nullptr;
  const duckdb::InputFile* pos = nullptr;
  const duckdb::InputFile* pay = nullptr;
};

class TermEstimator {
 public:
  using ptr = std::unique_ptr<TermEstimator>;

  struct Place {
    uint32_t block = 0;
    uint32_t entry = 0;
  };

  virtual ~TermEstimator() = default;

  virtual Place Find(bytes_view term) = 0;
  const Place& End() const noexcept { return _end; }

  uint64_t TermsBetween(const Place& from, const Place& to) const noexcept {
    if (from.block == to.block) {
      return to.entry > from.entry ? to.entry - from.entry : 0;
    }
    if (from.block > to.block) {
      return 0;
    }
    const auto end = (to.block - from.block) * _terms_per_block + to.entry;
    return end > from.entry ? end - from.entry : 1;
  }

 protected:
  explicit TermEstimator(const Place& end,
                         uint64_t terms_per_block = 1) noexcept
    : _terms_per_block{terms_per_block}, _end{end} {}

 private:
  uint64_t _terms_per_block;
  Place _end;
};

enum class RangeEnd : uint8_t {
  Exact,
  Joined,
};

struct RangeEnds {
  RangeEnd from = RangeEnd::Exact;
  RangeEnd to = RangeEnd::Exact;
};

struct TermReader {
  using ptr = std::unique_ptr<TermReader>;

  virtual ~TermReader() = default;
  using Acceptor = absl::FunctionRef<bool(doc_id_t)>;
  using TermVisitor = absl::FunctionRef<bool(bytes_view, const PostingMeta&)>;
  using RangeVisitor =
    absl::FunctionRef<bool(bytes_view, bytes_view, const PostingMeta&)>;
  using TermAt = absl::FunctionRef<bytes_view(size_t)>;
  using PositionsOf = absl::FunctionRef<PostingPositions()>;
  using FoundTerm =
    absl::FunctionRef<void(size_t, const PostingMeta&, PositionsOf)>;

  // Returns an iterator over terms for a field.
  virtual SeekTermIterator::ptr iterator() const = 0;

  virtual SeekTermIterator::ptr IteratorUntil(bytes_view) const {
    return iterator();
  }

  // Feeds `acceptor` the documents containing `term`, stopping when it returns
  // false. Bounds-checks against the field's term range first, and answers a
  // df == 1 term straight from its record -- which is why a primary-key probe
  // goes through here rather than building a term iterator and a postings
  // iterator per key.
  virtual void ReadDocs(bytes_view term, Acceptor acceptor) const = 0;
  virtual void ReadDocs(const PostingMeta& meta, Acceptor acceptor) const = 0;

  // The record of `term`; `docs_count == 0` when the field does not hold it,
  // which no record of a real term has -- a term is in the dictionary because
  // some document contains it. Bounds-checks against the field's term range
  // first and walks the dictionary on the stack, so an exact-match probe costs
  // no iterator at all -- which is what an exact-match filter wants, since it
  // has nowhere to walk to afterwards.
  virtual PostingMeta Lookup(bytes_view term) const = 0;

  PostingRecord LookupRecord(bytes_view term) const {
    PostingRecord record;
    LookupBatch(
      1, [&](size_t) { return term; },
      [&](size_t, const PostingMeta& meta, PositionsOf positions) {
        record = {.meta = meta, .pos = positions()};
      });
    return record;
  }

  virtual bool Prefetch(bytes_view term) const { return false; }

  virtual void LookupBatch(size_t count, TermAt term,
                           FoundTerm found) const = 0;

  virtual bool CoverRange(bytes_view from, bytes_view to, RangeEnds ends,
                          TermVisitor visit_term,
                          RangeVisitor visit_range) const = 0;
  bool CoverRange(bytes_view from, bytes_view to, TermVisitor visit) const {
    return CoverRange(from, to, {}, visit,
                      [&](bytes_view start, bytes_view, const auto& meta) {
                        return visit(start, meta);
                      });
  }

  virtual TermEstimator::ptr Estimator() const = 0;

  virtual SeekTermIterator::ptr iterator(
    const RegexpAcceptor& acceptor) const = 0;
  SeekTermIterator::ptr iterator(const RegexpAcceptor&&) const = delete;

  virtual SeekTermIterator::ptr iterator(
    const LevenshteinAcceptor& acceptor) const = 0;
  SeekTermIterator::ptr iterator(const LevenshteinAcceptor&&) const = delete;

  virtual SeekTermIterator::ptr iterator(
    const LevenshteinPrefixAcceptor& acceptor) const = 0;
  SeekTermIterator::ptr iterator(const LevenshteinPrefixAcceptor&&) const =
    delete;

  virtual SeekTermIterator::ptr iterator(
    const RegexpConjunction& acceptor) const = 0;
  SeekTermIterator::ptr iterator(const RegexpConjunction&&) const = delete;

  virtual SeekTermIterator::ptr iterator(
    const FuzzyConjunction& acceptor) const = 0;
  SeekTermIterator::ptr iterator(const FuzzyConjunction&&) const = delete;

  // Returns field metadata.
  virtual const FieldMeta& meta() const = 0;

  // Returns total number of terms.
  virtual size_t size() const = 0;

  // Returns total number of documents with at least 1 term in a field.
  virtual uint64_t docs_count() const = 0;

  virtual uint64_t total_term_freq() const = 0;

  // Returns the least significant term.
  virtual bytes_view min() const = 0;

  // Returns the most significant term.
  virtual bytes_view max() const = 0;

  virtual void SampleTerms(
    uint64_t, absl::FunctionRef<void(std::span<const bytes_view>)>) const {}

  virtual void SampleKeys(
    uint64_t, uint64_t,
    absl::FunctionRef<void(bytes_view, bytes_view, uint64_t)>) const {}

  // Returns true if the field has per-block score bounds persisted.
  virtual bool HasScoreBounds() const = 0;

  // The streams this field's postings live in.
  virtual PostingsHandles Handles() const noexcept = 0;

  uint32_t key_width = 0;
  bool single_valued = false;
};

}  // namespace irs
