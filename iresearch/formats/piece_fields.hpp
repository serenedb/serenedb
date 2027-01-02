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
#include <deque>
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
#include "iresearch/utils/string/string.hpp"

namespace irs {

class SegmentReader;

class PieceTermReader final : public TermReader {
 public:
  PieceTermReader(const SegmentReader& owner, FieldMeta meta,
                  uint32_t width) noexcept;

  void Add(bytes_view term, const PostingRecord& record);
  void Seal(uint64_t docs, uint64_t total_freq);

  SeekTermIterator::ptr iterator() const final;
  SeekTermIterator::ptr iterator(const RegexpAcceptor& a,
                                 const TermWalk&) const final;
  SeekTermIterator::ptr iterator(const LevenshteinAcceptor& a,
                                 const TermWalk&) const final;
  SeekTermIterator::ptr iterator(const LevenshteinPrefixAcceptor& a,
                                 const TermWalk&) const final;
  SeekTermIterator::ptr iterator(const RegexpConjunction& a,
                                 const TermWalk&) const final;
  SeekTermIterator::ptr iterator(const FuzzyConjunction& a,
                                 const TermWalk&) const final;

  PostingMeta Lookup(bytes_view term) const final;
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
  size_t size() const noexcept final { return _entries.size(); }
  uint64_t docs_count() const noexcept final { return _docs; }
  bytes_view min() const noexcept final { return TermOf(0); }
  bytes_view max() const noexcept final { return TermOf(_entries.size() - 1); }
  void SampleTerms(
    uint64_t bytes,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const final;
  void SampleKeys(uint64_t step, uint64_t offset,
                  absl::FunctionRef<void(bytes_view, bytes_view, uint64_t)>
                    visit) const final;
  bool HasScoreBounds() const noexcept final { return false; }
  uint64_t total_term_freq() const noexcept final {
    return _meta.dict.member == DictMember::Strings ? _total_term_freq : 0;
  }

  bytes_view TermOf(size_t i) const noexcept {
    const auto& entry = _entries[i];
    return bytes_view{_terms}.substr(entry.begin, entry.size);
  }
  const PostingMeta& MetaAt(size_t i) const noexcept {
    return _entries[i].record.meta;
  }
  const PostingPositions& PositionsAt(size_t i) const noexcept {
    return _entries[i].record.pos;
  }
  size_t LowerBound(bytes_view term) const noexcept;
  size_t Find(bytes_view term) const noexcept;

  size_t Bytes() const noexcept {
    return _terms.capacity() + _entries.capacity() * sizeof(Entry);
  }

 private:
  struct Entry {
    uint32_t begin = 0;
    uint32_t size = 0;
    PostingRecord record;
  };

  const SegmentReader* _owner;
  FieldMeta _meta;
  bstring _terms;
  std::vector<Entry> _entries;
  uint64_t _docs = 0;
  uint64_t _total_term_freq = 0;
};

class PieceFieldWriter final : public FieldSink {
 public:
  PieceFieldWriter(SegmentReader& fields, bool compaction) noexcept
    : _fields{&fields}, _compaction{compaction} {}

  void prepare(const FlushState& state, uint64_t keyed_dicts) final;
  void write(DictRef dict, const BasicTermReader& reader) final;
  void WriteSlot(field_id id, DictRef dict,
                 std::span<const doc_id_t> docs) final;
  void WriteSlot(field_id id, DictRef dict, TermPostings& docs);
  void end() final { _pw.End(); }

  PostingsInputs TakePostings() noexcept { return _pw.TakeInputs(); }

 private:
  PieceTermReader& BeginSlot(field_id id, DictRef dict);
  void EndSlot(PieceTermReader& field, const PostingRecord& posting);

  PostingsWriter _pw;
  SegmentReader* _fields;
  const bool _compaction;
};

}  // namespace irs
