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
#include "iresearch/utils/string.hpp"

namespace irs {

class SegmentReader;

class PieceTermReader final : public TermReader {
 public:
  PieceTermReader(const SegmentReader& owner, FieldMeta meta,
                  uint32_t width) noexcept;

  void Reserve(size_t terms);
  void Add(bytes_view term, const PostingRecord& record);
  void Seal(uint64_t docs, uint64_t total_freq);

  SeekTermIterator::ptr iterator() const final;
  SeekTermIterator::ptr iterator(const RegexpAcceptor& a) const final;
  SeekTermIterator::ptr iterator(const LevenshteinAcceptor& a) const final;
  SeekTermIterator::ptr iterator(
    const LevenshteinPrefixAcceptor& a) const final;
  SeekTermIterator::ptr iterator(const RegexpConjunction& a) const final;
  SeekTermIterator::ptr iterator(const FuzzyConjunction& a) const final;

  PostingMeta Lookup(bytes_view term) const final;
  void LookupBatch(size_t count, TermAt term, FoundTerm found) const final;
  void ReadDocs(bytes_view term, Acceptor acceptor) const final;
  void ReadDocs(const PostingMeta& meta, Acceptor acceptor) const final;
  bool CoverRange(bytes_view from, bytes_view to,
                  TermVisitor visit) const final;

  PostingsHandles Handles() const noexcept final;

  const FieldMeta& meta() const noexcept final { return _meta; }
  size_t size() const noexcept final { return _places.size(); }
  uint64_t docs_count() const noexcept final { return _docs; }
  bytes_view min() const noexcept final { return TermOf(0); }
  bytes_view max() const noexcept final { return TermOf(_places.size() - 1); }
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
    if (key_width != 0) {
      return {_terms.data() + i * key_width, key_width};
    }
    const size_t begin = i == 0 ? 0 : _ends[i - 1];
    return {_terms.data() + begin, _ends[i] - begin};
  }
  PostingMeta MetaAt(size_t i) const noexcept {
    const auto place = _places[i];
    return place < 0 ? _metas[~place] : MetaOf(place);
  }
  PostingPositions PositionsAt(size_t i) const noexcept {
    return _positions.empty() ? PostingPositions{} : _positions[i];
  }
  size_t LowerBound(bytes_view term) const noexcept;
  size_t Find(bytes_view term) const noexcept;

  size_t Bytes() const noexcept {
    return _terms.capacity() + _ends.capacity() * sizeof(uint32_t) +
           _places.capacity() * sizeof(doc_id_t) +
           _metas.capacity() * sizeof(PostingMeta) +
           _positions.capacity() * sizeof(PostingPositions);
  }

 private:
  // The posting of a term that occurs once, in `doc`.
  PostingMeta MetaOf(doc_id_t doc) const noexcept {
    return {
      .docs_count = 1,
      .freq =
        (_meta.index_features & IndexFeatures::Freq) != IndexFeatures::None
          ? 1u
          : 0u,
      .first = doc,
      .last = doc,
    };
  }

  const SegmentReader* _owner;
  FieldMeta _meta;
  bstring _terms;
  // Where each term ends, unless all have `key_width` bytes.
  std::vector<uint32_t> _ends;
  // The document of a term that occurs once, else ~i for `_metas[i]`.
  std::vector<doc_id_t> _places;
  std::vector<PostingMeta> _metas;
  std::vector<PostingPositions> _positions;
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
  void WriteSlot(field_id id, DictRef dict, TermPostings& docs) final;
  void end() final;

  PostingsInputs TakePostings() noexcept { return _pw.TakeInputs(); }

 private:
  PieceTermReader& BeginSlot(field_id id, DictRef dict);
  void EndSlot(PieceTermReader& field, const PostingRecord& posting);

  PostingsWriter _pw;
  SegmentReader* _fields;
  const bool _compaction;
};

}  // namespace irs
