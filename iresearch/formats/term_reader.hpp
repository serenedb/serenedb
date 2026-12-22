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

#include <algorithm>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <memory>
#include <span>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/attribute_provider.hpp"
#include "iresearch/utils/conjunction_acceptor.hpp"
#include "iresearch/utils/levenshtein_acceptor.hpp"
#include "iresearch/utils/regexp_acceptor.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct FieldMeta;

struct PostingsHandles {
  const duckdb::InputFile* doc = nullptr;
  const duckdb::InputFile* pos = nullptr;
  const duckdb::InputFile* pay = nullptr;
};

struct TermReader {
  using ptr = std::unique_ptr<TermReader>;

  virtual ~TermReader() = default;
  using Acceptor = absl::FunctionRef<bool(doc_id_t)>;
  using TermVisitor = absl::FunctionRef<bool(bytes_view, const PostingMeta&)>;
  using RecordVisitor = absl::FunctionRef<void(const PostingMeta&)>;
  using TermAt = absl::FunctionRef<bytes_view(size_t)>;
  using PositionsOf = absl::FunctionRef<PostingPositions()>;
  using FoundTerm =
    absl::FunctionRef<void(size_t, const PostingMeta&, PositionsOf)>;

  static constexpr size_t kSampledRun = 16;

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

  virtual bool PrefetchRange(bytes_view from, bytes_view to) const {
    return false;
  }

  virtual void LookupBatch(size_t count, TermAt term,
                           FoundTerm found) const = 0;

  virtual bool CoverRange(bytes_view from, bytes_view to,
                          TermVisitor visit) const = 0;

  virtual void VisitRecords(RecordVisitor visit) const {
    for (const auto it = iterator(); it->next();) {
      visit(it->cookie());
    }
  }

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

  virtual uint64_t CountTerms(bytes_view, bytes_view) const { return size(); }

  virtual void SampleRuns(
    bytes_view, bytes_view, uint64_t,
    absl::FunctionRef<bool(std::span<const bytes_view>)>) const {}

  void SampleTerms(
    uint64_t bytes,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const {
    constexpr uint64_t kRunBytes = 256;
    uint64_t taken = 0;
    SampleRuns({}, {}, std::max<uint64_t>(1, bytes / kRunBytes),
               [&](std::span<const bytes_view> run) {
                 visit(run);
                 for (const auto term : run) {
                   taken += term.size();
                 }
                 return taken < bytes;
               });
  }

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
