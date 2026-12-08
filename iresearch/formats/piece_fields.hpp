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

#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/field_sink.hpp"
#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class SegmentIndex;

class PieceTermReader final : public TermReader {
 public:
  struct Entry {
    uint32_t begin = 0;
    uint32_t size = 0;
    PostingMeta meta;
  };

  PieceTermReader(const SegmentIndex& owner, FieldMeta meta, uint32_t width,
                  TrackedScratchVector<byte_type>&& terms,
                  TrackedVector<Entry>&& entries, uint64_t docs,
                  uint64_t total_freq);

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

  PostingMeta Lookup(bytes_view term, TrackedAllocator<> alloc) const final;
  void LookupBatch(size_t count, TermAt term, FoundTerm found,
                   TrackedAllocator<> alloc) const final;
  void ReadDocs(bytes_view term, Acceptor acceptor,
                TrackedAllocator<> alloc) const final;
  void ReadDocs(const PostingMeta& meta, Acceptor acceptor) const final;
  bool CoverRange(bytes_view from, bytes_view to, TermVisitor visit,
                  TrackedAllocator<> alloc) const final;

  PostingsHandles Handles() const noexcept final;

  const FieldMeta& meta() const noexcept final { return _meta; }
  size_t size() const noexcept final { return _entries.size(); }
  uint64_t docs_count() const noexcept final { return _docs; }
  bytes_view min() const noexcept final { return TermOf(0); }
  bytes_view max() const noexcept final { return TermOf(_entries.size() - 1); }
  void SampleTerms(
    uint64_t bytes, TrackedAllocator<>,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const final;
  bool HasScoreBounds() const noexcept final { return false; }
  Attribute* GetMutable(TypeInfo::type_id type) noexcept final;

  bytes_view TermOf(size_t i) const noexcept {
    const auto& entry = _entries[i];
    return Terms().substr(entry.begin, entry.size);
  }
  size_t Bytes() const noexcept {
    return _terms.capacity() + _entries.capacity() * sizeof(Entry);
  }
  const PostingMeta& MetaAt(size_t i) const noexcept {
    return _entries[i].meta;
  }
  size_t LowerBound(bytes_view term) const noexcept;
  size_t Find(bytes_view term) const noexcept;

  TermPostings& PostingsOf(IndexFeatures features, const PostingMeta& meta,
                           PostingsSlot& slot) const;

 private:
  bytes_view Terms() const noexcept;

  const SegmentIndex* _owner;
  FieldMeta _meta;
  TrackedScratchVector<byte_type> _terms;
  TrackedVector<Entry> _entries;
  uint64_t _docs = 0;
  FreqAttr _freq;
};

class PieceFieldWriter final : public FieldSink {
 public:
  PieceFieldWriter(SegmentIndex& fields, bool compaction,
                   TrackedAllocator<> alloc);

  void prepare(const FlushState& state, uint64_t keyed_dicts) final;
  void write(DictRef dict, const BasicTermReader& reader) final;
  void WriteSlot(field_id id, DictRef dict,
                 std::span<const doc_id_t> docs) final;
  void WriteSlot(field_id id, DictRef dict, TermPostings& docs) final;
  void end() final;

  PostingsInputs TakePostings() noexcept { return _pw.TakeInputs(); }

 private:
  void BeginField() noexcept;
  void Add(bytes_view term, const PostingMeta& posting);
  void BeginSlot();
  void EndSlot(field_id id, DictRef dict, const PostingMeta& posting);

  PostingsWriter _pw;
  SegmentIndex* _fields;
  TrackedScratchVector<byte_type> _terms;
  TrackedVector<PieceTermReader::Entry> _entries;
  const bool _compaction;
};

}  // namespace irs
