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

#include <bit>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <limits>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/index/index_meta.hpp"
#include "iresearch/formats/posting/block_encode.hpp"
#include "iresearch/formats/posting/block_index.hpp"
#include "iresearch/formats/posting/block_io.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

struct DocBuffer {
  bool Full() const noexcept { return size == doc_limits::kBlockSize; }

  void Push(doc_id_t doc) noexcept {
    docs[size] = doc;
    ++size;
    last = doc;
  }

  void Push(doc_id_t doc, uint32_t freq) noexcept {
    SDB_ASSERT(freq >= block_io::kFreqBias);
    freqs[size] = freq;
    Push(doc);
  }

  doc_id_t docs[doc_limits::kBlockSize]{};
  uint32_t freqs[doc_limits::kBlockSize]{};
  uint32_t size{};
  doc_id_t first{doc_limits::kInvalid};
  doc_id_t last{doc_limits::kInvalid};        // last buffered document id
  doc_id_t block_last{doc_limits::kInvalid};  // last document id in a block
};

struct PosBuffer {
  bool Full() const noexcept { return size == pos_limits::kBlockSize; }

  void Next(uint32_t pos) noexcept {
    SDB_ASSERT(last <= pos);

    buf[size] = pos - last;
    last = pos;

    ++size;
  }

  void Reset() noexcept {
    size = 0;
    last = pos_limits::invalid();
  }

  uint32_t buf[pos_limits::kBlockSize]{};
  uint32_t size{};  // number of buffered position deltas
  uint32_t last{};  // last buffered position
};

struct PayBuffer {
  void PushOffset(uint32_t start, uint32_t end) noexcept {
    SDB_ASSERT(last <= start);
    SDB_ASSERT(start <= end);

    offs_start_buf[size] = start - last;
    offs_len_buf[size] = end - start;
    last = start;

    ++size;
  }

  void Reset() noexcept {
    size = 0;
    last = 0;
  }

  uint32_t offs_start_buf[pos_limits::kBlockSize]{};
  uint32_t offs_len_buf[pos_limits::kBlockSize]{};
  uint32_t size{};  // number of buffered offsets
  uint32_t last{};  // last start offset
};

class BlockGroup {
 public:
  bool Empty() const noexcept { return _blocks == 0; }

  uint32_t Blocks() const noexcept { return _blocks; }

  uint64_t Bytes() const noexcept { return _data.size(); }

  void Reset() noexcept {
    _data.clear();
    _blocks = 0;
  }

  void Append(const uint32_t* data, uint32_t size) {
    const auto* bytes = reinterpret_cast<const byte_type*>(data);
    _data.insert(_data.end(), bytes, bytes + size);
  }

  void Close(duckdb::WriteStream& out) {
    SDB_ASSERT(_blocks < PosGroup::kBlocks);
    SDB_ASSERT(_data.size() <= std::numeric_limits<uint16_t>::max());
    _ends[_blocks] = static_cast<uint16_t>(_data.size());
    if (++_blocks == PosGroup::kBlocks) {
      Flush(out);
    }
  }

  void Flush(duckdb::WriteStream& out) {
    SDB_ASSERT(_blocks != 0);
    byte_type header[PosGroup::kHeaderBytes];
    for (uint32_t i = 0; i != PosGroup::kBlocks; ++i) {
      absl::little_endian::Store16(header + i * sizeof(uint16_t),
                                   _ends[std::min(i, _blocks - 1)]);
    }
    out.WriteData(header, sizeof(header));
    out.WriteData(_data.data(), _data.size());
    _data.clear();
    _blocks = 0;
  }

 private:
  std::vector<byte_type> _data;
  uint16_t _ends[PosGroup::kBlocks]{};
  uint32_t _blocks = 0;
};

inline ScoreBoundWriter::ptr PrepareScoreBoundWriter(ScorerPtr scorer) {
  ScoreBoundWriter::ptr writer = nullptr;
  if (scorer) {
    writer = (*scorer).PrepareScoreBoundWriter();
  }
  return writer;
}

struct DocTee {
  std::vector<doc_id_t>* docs = nullptr;
  size_t limit = 0;
};

inline constexpr uint64_t kNoBudget = std::numeric_limits<uint64_t>::max();

class PostingsWriter final {
 public:
  static constexpr std::string_view kDocExt = "doc";
  static constexpr std::string_view kPosExt = "pos";
  static constexpr std::string_view kPayExt = "pay";

  struct FieldStats {
    bool has_score_bounds;
    uint32_t docs_count;
  };

  void Prepare(const FlushState& state);
  void BeginField(const FieldProperties& meta,
                  uint64_t precomputed_docs_count = 0);

  void SetTermPayloadWriter(TermPayloadWriter* writer) noexcept {
    _term_pay = writer;
  }

  void Write(TermPostings& docs, PostingRecord& record, DocTee tee = {}) {
    OpenTerm(record);
    uint64_t budget = kNoBudget;
    WriteDocs(docs, record, tee, budget);
    CloseTerm(record);
  }
  void OpenTerm(PostingRecord& record);
  bool WriteDocs(TermPostings& docs, PostingRecord& record, DocTee tee,
                 uint64_t& budget);
  void CloseTerm(PostingRecord& record);
  void WritePostings(const PostingRows& postings, PostingRecord& record,
                     DocTee tee = {});
  void WriteSingle(SingleDoc single, PostingRecord& record, DocTee tee = {});

  void Encode(duckdb::WriteStream& out, const PostingRecord& record,
              bool bounds);

  bool HasScoreBounds() const noexcept { return _valid_writer; }

  FieldStats EndField() {
    if (IsSubsetOf(IndexFeatures::Vec, _features) && _term_pay &&
        _term_pay->PendingLanes() != 0) {
      _term_pay->Finish(_pay_out.Get());
    }
    const uint64_t count = _precomputed_docs_count != 0
                             ? _precomputed_docs_count
                             : _docs.count(_docs_first_word, _docs_end_word);
    SDB_ASSERT(count < doc_limits::kEOF);
    return {.has_score_bounds = HasScoreBounds(),
            .docs_count = static_cast<uint32_t>(count)};
  }

  void SealGroups();
  void End();

  PostingsBases Bases() const noexcept {
    return {
      .doc = _doc_out.Position(),
      .pos = _pos_out.Position(),
      .pay = _pay_out.Position(),
    };
  }

  duckdb::WriteStream& Output(uint8_t kind) {
    SDB_ASSERT(kind == kDocFile || kind == kPosFile || kind == kPayFile);
    return kind == kDocFile   ? _doc_out.Get()
           : kind == kPosFile ? _pos_out.Get()
                              : _pay_out.Get();
  }

  struct DocWords {
    size_t first = 0;
    size_t end = 0;
  };

  DocWords Words() const noexcept {
    return {.first = _docs_first_word, .end = _docs_end_word};
  }

  void FoldDocs(bitset& into, size_t first_word, size_t end_word) const {
    into.UnionWords(_docs, first_word, end_word);
  }

  void ReleaseDocs() noexcept {
    _docs = {};
    ForgetDocs();
  }

  PostingsInputs TakeInputs() noexcept { return std::move(_inputs); }

 private:
  void AddBlock(const PostingRecord& record, doc_id_t last);
  void BeginTerm(PostingRecord& record);
  void EndTerm(PostingRecord& record);
  void PrepareWriters(const FieldProperties& meta);
  void WriteDocBlock(duckdb::WriteStream& out);
  void UpdateBounds();
  void FlushTailPos();
  void FlushTailPay();
  void WritePosBlock();
  void WritePayBlock();
  template<bool HasOffs>
  void PushPosition(uint32_t pos, uint32_t offs_start = 0,
                    uint32_t offs_end = 0);
  template<bool HasOffs>
  void PushPositions(const uint32_t* pos, const uint32_t* offs_start,
                     const uint32_t* offs_end, size_t n);
  template<bool HasOffs>
  void PushDeltas(TermPostings& docs, uint64_t n);
  void FlushDocBlock(const PostingRecord& record);
  void BeginDocInTerm(doc_id_t doc, uint32_t freq, PostingRecord& record,
                      bool has_freq, bool counts_docs);
  static std::shared_ptr<duckdb::InputFile> CloseOutput(
    format_utils::LazyOutput& out);

  uint32_t PosIndex() const noexcept {
    const auto index = _pos_group.Blocks() * pos_limits::kBlockSize + _pos.size;
    SDB_ASSERT(index < PosGroup::kPositions);
    return index;
  }

  void FlushGroups() {
    if (!_pos_group.Empty()) {
      _pos_group.Flush(_pos_out.Get());
    }
    if (!_pay_group.Empty()) {
      _pay_group.Flush(_pay_out.Get());
    }
  }

  template<typename Func>
  void ApplyToWriter(Func&& func) {
    if (_valid_writer) {
      func(*_valid_writer);
    }
  }

  void TakeBest(size_t level, PostingMeta& meta) {
    if (!_valid_writer) {
      return;
    }
    uint32_t pair[2];
    _valid_writer->Take(level, pair);
    SDB_ASSERT(pair[0] != 0);
    meta.best_freq = pair[0];
    meta.best_norm = pair[1];
  }

  void MarkDocs(uint32_t first, uint32_t last) noexcept {
    if (_precomputed_docs_count != 0) {
      return;
    }
    _docs_first_word = std::min(_docs_first_word, bitset::word(first));
    _docs_end_word = std::max(_docs_end_word, bitset::word(last) + 1);
  }

  void ForgetDocs() noexcept {
    _docs_first_word = std::numeric_limits<size_t>::max();
    _docs_end_word = 0;
  }

  BlockIndexWriter _index;
  bitset _docs;  // Set of all processed documents
  size_t _docs_size = 0;
  size_t _docs_first_word = std::numeric_limits<size_t>::max();
  size_t _docs_end_word = 0;
  uint64_t _precomputed_docs_count = 0;
  format_utils::LazyOutput _doc_out{kDocFile};  // Postings (doc+freq)
  format_utils::LazyOutput _pos_out{kPosFile};  // Positions
  format_utils::LazyOutput _pay_out{kPayFile};  // Payload (pay+offs)
  PostingsInputs _inputs;
  DocBuffer _doc;  // Document stream
  PosBuffer _pos;  // Proximity stream
  PayBuffer _pay;  // Payloads and offsets stream
  BlockGroup _pos_group;
  BlockGroup _pay_group;
  const SegmentNorms* _norms{};
  ScoreBoundWriter::ptr _writer;      // Score bound writer
  ScoreBoundWriter* _valid_writer{};  // Valid score bound writer
  IndexFeatures _features = IndexFeatures::None;
  // Per-term payload writer for IndexFeatures::Vec fields (e.g. IVF codes).
  TermPayloadWriter* _term_pay{};
  // Scratch list of the current term's document ids (collected when
  // HasVector).
  std::vector<doc_id_t> _term_docs;
  uint32_t _term_docs_count = 0;
  uint32_t _term_total_freq = 0;
};

inline void PostingsWriter::PrepareWriters(const FieldProperties& meta) {
  _valid_writer = nullptr;

  if (!_norms) [[unlikely]] {
    return;
  }

  if (_writer && _writer->Prepare(*_norms, meta,
                                  IsSubsetOf(IndexFeatures::Freq, _features))) {
    _valid_writer = _writer.get();
  }
}

inline void PostingsWriter::AddBlock(const PostingRecord& record,
                                     doc_id_t last) {
  uint64_t pos_group = 0;
  uint32_t pos_index = 0;
  uint64_t pay_group = 0;
  if (IsSubsetOf(IndexFeatures::Pos, _features)) {
    pos_group = _pos_out.Position() - record.pos.pos_start;
    pos_index = PosIndex();
    if (IsSubsetOf(IndexFeatures::Offs, _features)) {
      pay_group = _pay_out.Position() - record.pos.pay_start;
    }
  }
  _index.Add(last, _doc_out.Position() - record.meta.doc_start, pos_group,
             pos_index, pay_group);
  ApplyToWriter([&](auto& writer) {
    writer.Take(0, _index.AddBound());
    if (_index.Size() % BlockIndex::kRun == 0) {
      writer.Take(1, _index.AddRunBound());
    }
  });
}

inline void PostingsWriter::Prepare(const FlushState& state) {
  _inputs = {};
  _doc_out.Prepare(state.tracker);
  _pos_out.Prepare(state.tracker);
  _pay_out.Prepare(state.tracker);

  if (IndexFeatures::None != (state.index_features & IndexFeatures::Pos)) {
    _pos.Reset();
    _pos_group.Reset();
  }
  if (IndexFeatures::None != (state.index_features & IndexFeatures::Offs)) {
    _pay.Reset();
    _pay_group.Reset();
  }

  _writer = PrepareScoreBoundWriter(state.scorer);
  _norms = state.norms;

  _docs_size = state.doc_count;
  ReleaseDocs();
}

inline void PostingsWriter::Encode(duckdb::WriteStream& out,
                                   const PostingRecord& record, bool bounds) {
  SDB_ASSERT(!IsSubsetOf(IndexFeatures::Vec, _features) ||
             (!IsSubsetOf(IndexFeatures::Pos, _features) &&
              !IsSubsetOf(IndexFeatures::Offs, _features)));

  const auto& meta = record.meta;
  const auto& pos = record.pos;
  const bool single = meta.docs_count == 1;
  SDB_ASSERT(meta.docs_count != 0);
  const bool same_freq =
    IsSubsetOf(IndexFeatures::Freq, _features) && meta.freq == meta.docs_count;
  const auto shift =
    RecordPayloadShift(IsSubsetOf(IndexFeatures::Freq, _features));
  const uint64_t flags = uint64_t{same_freq} << 1;
  SDB_ASSERT(doc_limits::valid(meta.first));
  SDB_ASSERT(meta.last - meta.first + 1u >= meta.docs_count);
  const uint32_t first = meta.first;
  out.WriteVarint<uint64_t>(single
                              ? uint64_t{first} << shift | flags | 1
                              : uint64_t{meta.docs_count} << shift | flags);
  if (IsSubsetOf(IndexFeatures::Freq, _features) && !same_freq) {
    SDB_ASSERT(meta.freq > meta.docs_count);
    out.WriteVarint<uint32_t>(meta.freq - meta.docs_count - 1);
  }

  if (!single) {
    out.WriteVarint<uint32_t>(first);
    out.WriteVarint<uint32_t>(static_cast<uint32_t>(Holes(meta)));
    if (bounds) {
      out.WriteVarint<uint32_t>(meta.best_freq);
      out.WriteVarint<uint32_t>(meta.best_norm);
    }
    const auto shape = ShapeOf(meta);
    if (shape == PostingShape::Stream) {
      out.WriteVarint<uint64_t>(meta.doc_start);
    } else if (shape == PostingShape::Pair && meta.freq > 2) {
      SDB_ASSERT(0 < PairFreq(meta) && PairFreq(meta) < meta.freq);
      out.WriteVarint<uint32_t>(PairFreq(meta) - 1);
    }
  }
  if (IsSubsetOf(IndexFeatures::Pos, _features)) {
    out.WriteVarint<uint64_t>(pos.pos_start);
    if (IsSubsetOf(IndexFeatures::Offs, _features)) {
      out.WriteVarint<uint64_t>(pos.pay_start);
    }
    out.WriteVarint<uint32_t>(pos.pos_offset);
    if (pos_limits::kBlockSize < meta.freq) {
      out.WriteVarint<uint32_t>(pos.pos_extent);
      if (IsSubsetOf(IndexFeatures::Offs, _features)) {
        out.WriteVarint<uint32_t>(pos.pay_extent);
      }
    }
  } else if (IsSubsetOf(IndexFeatures::Vec, _features)) {
    out.WriteVarint<uint64_t>(pos.pay_start);
    out.WriteVarint<uint32_t>(pos.pos_offset);
  }

  if (meta.docs_count > doc_limits::kBlockSize) {
    out.WriteVarint<uint32_t>(meta.index);
  }
}

inline void PostingsWriter::BeginTerm(PostingRecord& record) {
  SDB_ASSERT(record == PostingRecord{});
  _index.Reset();
  record.meta.doc_start = _doc_out.Position();
  if (IsSubsetOf(IndexFeatures::Pos, _features)) {
    record.pos.pos_start = _pos_out.Position();
    if (IsSubsetOf(IndexFeatures::Offs, _features)) {
      record.pos.pay_start = _pay_out.Position();
    }
    record.pos.pos_offset = PosIndex();
  }
}

inline void PostingsWriter::EndTerm(PostingRecord& record) {
  auto& meta = record.meta;
  if (meta.docs_count == 0) {
    return;  // no documents to write
  }

  const bool has_index = doc_limits::kBlockSize < meta.docs_count;

  if (has_index) {
    UpdateBounds();
    WriteDocBlock(_doc_out.Get());
  } else {
    SDB_ASSERT(_doc.size == meta.docs_count);
    meta.first = _doc.docs[0];
    meta.last = _doc.last;
    if (1 != meta.docs_count) {
      UpdateBounds();
    }
    if (IsInline(meta)) {
      _doc.first = meta.first;
      MarkDocs(meta.first, meta.last);
      if (meta.docs_count == 2 && IsSubsetOf(IndexFeatures::Freq, _features)) {
        meta.index = _doc.freqs[0];
      }
    } else {
      WriteDocBlock(_doc_out.Get());
    }
    if (1 != meta.docs_count) {
      TakeBest(0, meta);
    }
  }
  meta.first = _doc.first;
  meta.last = _doc.last;

  if (has_index) {
    AddBlock(record, _doc.last);
    if (_index.Size() % BlockIndex::kRun != 0) {
      ApplyToWriter(
        [&](auto& writer) { writer.Take(1, _index.AddRunBound()); });
    }
    const uint64_t index_start = _doc_out.Position() - meta.doc_start;
    SDB_ENSURE(index_start <= std::numeric_limits<uint32_t>::max(),
               "postings writer: a single term's `.doc` footprint of ",
               index_start, " bytes exceeds the ",
               std::numeric_limits<uint32_t>::max(), " byte limit");
    meta.index = static_cast<uint32_t>(index_start);
    TakeBest(2, meta);
    _index.Write(_doc_out.Get(),
                 {
                   .pos = IsSubsetOf(IndexFeatures::Pos, _features),
                   .offs = IsSubsetOf(IndexFeatures::Offs, _features),
                   .bounds = static_cast<bool>(_valid_writer),
                 });
  }

  if (IsSubsetOf(IndexFeatures::Pos, _features) &&
      pos_limits::kBlockSize < meta.freq) {
    const auto extent = [](uint64_t position, uint64_t start,
                           const BlockGroup& group, bool partial,
                           uint32_t blocks) {
      const uint64_t bytes =
        position - start + PosGroup::kHeaderBytes + group.Bytes() +
        (partial ? blocks * block_codec::kMaxBlockBytes : 0);
      SDB_ENSURE(bytes <= std::numeric_limits<uint32_t>::max(),
                 "postings writer: a single term's positions footprint of ",
                 bytes, " bytes exceeds the ",
                 std::numeric_limits<uint32_t>::max(), " byte limit");
      return static_cast<uint32_t>(bytes);
    };
    record.pos.pos_extent = extent(_pos_out.Position(), record.pos.pos_start,
                                   _pos_group, _pos.size != 0, 1);
    if (IsSubsetOf(IndexFeatures::Offs, _features)) {
      record.pos.pay_extent = extent(_pay_out.Position(), record.pos.pay_start,
                                     _pay_group, _pay.size != 0, 2);
    }
  }

  _doc.size = 0;
  _doc.first = doc_limits::kInvalid;
  _doc.last = doc_limits::kInvalid;
  _doc.block_last = doc_limits::kInvalid;

  _pos.last = pos_limits::invalid();

  _pay.last = 0;
}

inline void PostingsWriter::WriteDocBlock(duckdb::WriteStream& out) {
  const auto size = _doc.size;
  SDB_ASSERT(size != 0);
  if (!doc_limits::valid(_doc.first)) {
    _doc.first = _doc.docs[0];
    _doc.block_last = _doc.first - 1;
  }
  MarkDocs(_doc.docs[0], _doc.docs[size - 1]);
  uint32_t enc_buf[block_io::kEncWords];
  block_io::WriteTailDelta(size, out, _doc.docs, _doc.block_last, enc_buf);
  if (IsSubsetOf(IndexFeatures::Freq, _features)) {
    uint32_t freqs[doc_limits::kBlockSize];
    for (uint32_t i = 0; i != size; ++i) {
      freqs[i] = _doc.freqs[i] - block_io::kFreqBias;
    }
    block_io::WriteTail(size, out, freqs, enc_buf, block_io::kFreqOptions);
  }
}

inline void PostingsWriter::UpdateBounds() {
  ApplyToWriter([&](auto& writer) {
    writer.Update(std::span<const doc_id_t>{_doc.docs, _doc.size}, _doc.freqs);
  });
}

inline void PostingsWriter::FlushTailPos() {
  SDB_ASSERT(_pos.size != 0);
  const auto tail_size = pos_limits::kBlockSize - _pos.size;
  SDB_ASSERT(tail_size != 0);

  auto* pos_tail = _pos.buf + _pos.size;
  std::fill_n(pos_tail, tail_size, pos_tail[-1]);
  WritePosBlock();
}

inline void PostingsWriter::FlushTailPay() {
  SDB_ASSERT(_pay.size != 0);
  const auto tail_size = pos_limits::kBlockSize - _pay.size;
  SDB_ASSERT(tail_size != 0);

  auto* offs_start_tail = _pay.offs_start_buf + _pay.size;
  std::fill_n(offs_start_tail, tail_size, offs_start_tail[-1]);
  auto* offs_len_tail = _pay.offs_len_buf + _pay.size;
  std::fill_n(offs_len_tail, tail_size, offs_len_tail[-1]);
  WritePayBlock();
}

inline void PostingsWriter::WritePosBlock() {
  uint32_t enc_buf[block_io::kEncWords];
  _pos_group.Append(enc_buf, block_io::EncodeBlock(_pos.buf, enc_buf));
  _pos_group.Close(_pos_out.Get());
  _pos.size = 0;
}

inline void PostingsWriter::WritePayBlock() {
  uint32_t enc_buf[block_io::kEncWords];
  _pay_group.Append(enc_buf,
                    block_io::EncodeBlock(_pay.offs_start_buf, enc_buf));
  _pay_group.Append(enc_buf, block_io::EncodeBlock(_pay.offs_len_buf, enc_buf));
  _pay_group.Close(_pay_out.Get());
  _pay.size = 0;
}

inline void PostingsWriter::BeginField(const FieldProperties& meta,
                                       uint64_t precomputed_docs_count) {
  _features = meta.index_features;
  PrepareWriters(meta);
  _docs.clear(_docs_first_word, _docs_end_word);
  ForgetDocs();
  _precomputed_docs_count = precomputed_docs_count;
  if (_precomputed_docs_count == 0 && _docs.size() == 0) {
    _docs.reset(_docs_size);
  }

  // It's needed because offsets block should be aligned with positions block.
  // But it's possible that fields have different features set.
  // So if it was case when we didn't have offsets we need to flush positions.
  // And if we had positions and offsets and now we will write only positions
  // we need to flush positions and offsets.
  if (IsSubsetOf(IndexFeatures::Offs, _features)) {
    if (_pos.size != _pay.size || _pos_group.Blocks() != _pay_group.Blocks())
      [[unlikely]] {
      SDB_ASSERT(_pay.size == 0);
      if (_pos.size != 0) {
        FlushTailPos();
      }
      FlushGroups();
    }
  } else if (_pay.size != 0 || !_pay_group.Empty()) [[unlikely]] {
    if (_pay.size != 0) {
      FlushTailPos();
      FlushTailPay();
    }
    FlushGroups();
  }
  if (_term_pay) {
    const uint64_t alignment = _term_pay->Alignment();
    SDB_ASSERT(std::has_single_bit(alignment));
    for (auto pad = -_pay_out.Position() & (alignment - 1); pad != 0; --pad) {
      _pay_out.Get().Write<byte_type>(0);
    }
  }
}

template<bool HasOffs>
void PostingsWriter::PushPosition(uint32_t pos, uint32_t offs_start,
                                  uint32_t offs_end) {
  // at least positions stream should be created
  SDB_ASSERT(IsSubsetOf(IndexFeatures::Pos, _features));
  SDB_ASSERT(IsSubsetOf(IndexFeatures::Offs, _features) == HasOffs);

  SDB_ASSERT(_pos.size == _pay.size || _pay.size == 0);
  _pos.Next(pos);
  if constexpr (HasOffs) {
    _pay.PushOffset(offs_start, offs_end);
  }
  SDB_ASSERT(_pos.size == _pay.size || _pay.size == 0);

  if (_pos.Full()) [[unlikely]] {
    WritePosBlock();
    if constexpr (HasOffs) {
      SDB_ASSERT(_pay.size != 0);
      WritePayBlock();
    }
  }
}

// Bulk form of PushPosition for one doc's position run handed over as
// columns: deltas land block-chunk-at-a-time (the inner subtract loops
// vectorize), the block-full check runs once per chunk instead of once per
// position.
template<bool HasOffs>
void PostingsWriter::PushPositions(const uint32_t* pos,
                                   const uint32_t* offs_start,
                                   const uint32_t* offs_end, size_t n) {
  SDB_ASSERT(IsSubsetOf(IndexFeatures::Pos, _features));
  SDB_ASSERT(IsSubsetOf(IndexFeatures::Offs, _features) == HasOffs);

  size_t k = 0;
  while (k < n) {
    SDB_ASSERT(_pos.size < pos_limits::kBlockSize);
    const size_t take =
      std::min<size_t>(pos_limits::kBlockSize - _pos.size, n - k);

    uint32_t* out = _pos.buf + _pos.size;
    uint32_t last = _pos.last;
    for (size_t m = 0; m < take; ++m) {
      SDB_ASSERT(last <= pos[k + m]);
      out[m] = pos[k + m] - last;
      last = pos[k + m];
    }
    _pos.last = last;
    _pos.size += static_cast<uint32_t>(take);

    if constexpr (HasOffs) {
      uint32_t* sb = _pay.offs_start_buf + _pay.size;
      uint32_t* lb = _pay.offs_len_buf + _pay.size;
      uint32_t last_start = _pay.last;
      for (size_t m = 0; m < take; ++m) {
        SDB_ASSERT(last_start <= offs_start[k + m]);
        SDB_ASSERT(offs_start[k + m] <= offs_end[k + m]);
        sb[m] = offs_start[k + m] - last_start;
        lb[m] = offs_end[k + m] - offs_start[k + m];
        last_start = offs_start[k + m];
      }
      _pay.last = last_start;
      _pay.size += static_cast<uint32_t>(take);
    }
    SDB_ASSERT(_pos.size == _pay.size || _pay.size == 0);

    if (_pos.Full()) [[unlikely]] {
      WritePosBlock();
      if constexpr (HasOffs) {
        SDB_ASSERT(_pay.size != 0);
        WritePayBlock();
      }
    }
    k += take;
  }
}

template<bool HasOffs>
void PostingsWriter::PushDeltas(TermPostings& docs, uint64_t n) {
  SDB_ASSERT(IsSubsetOf(IndexFeatures::Pos, _features));
  SDB_ASSERT(IsSubsetOf(IndexFeatures::Offs, _features) == HasOffs);

  while (n != 0) {
    SDB_ASSERT(_pos.size < pos_limits::kBlockSize);
    const auto take = static_cast<uint32_t>(
      std::min<uint64_t>(n, pos_limits::kBlockSize - _pos.size));
    if constexpr (HasOffs) {
      SDB_ASSERT(_pos.size == _pay.size);
      docs.NextPositions(_pos.buf + _pos.size, _pay.offs_start_buf + _pay.size,
                         _pay.offs_len_buf + _pay.size, take);
      _pay.size += take;
    } else {
      docs.NextPositions(_pos.buf + _pos.size, nullptr, nullptr, take);
    }
    _pos.size += take;

    if (_pos.Full()) {
      WritePosBlock();
      if constexpr (HasOffs) {
        WritePayBlock();
      }
    }
    n -= take;
  }
}

inline void PostingsWriter::FlushDocBlock(const PostingRecord& record) {
  UpdateBounds();
  WriteDocBlock(_doc_out.Get());
  _doc.block_last = _doc.last;
  _doc.size = 0;
  AddBlock(record, _doc.block_last);
}

inline std::shared_ptr<duckdb::InputFile> PostingsWriter::CloseOutput(
  format_utils::LazyOutput& out) {
  if (!out.Opened()) {
    return nullptr;
  }
  block_io::WriteSlack(out.Get());
  return out.Close();
}

inline void PostingsWriter::SealGroups() {
  if (_pos.size != 0) {
    FlushTailPos();
  }
  if (!_pos_group.Empty()) {
    _pos_group.Flush(_pos_out.Get());
  }
  if (_pay.size != 0) {
    FlushTailPay();
  }
  if (!_pay_group.Empty()) {
    _pay_group.Flush(_pay_out.Get());
  }
}

inline void PostingsWriter::End() {
  SealGroups();
  _inputs.doc = CloseOutput(_doc_out);
  _inputs.pos = CloseOutput(_pos_out);
  _inputs.pay = CloseOutput(_pay_out);
}

IRS_FORCE_INLINE inline void PostingsWriter::BeginDocInTerm(
  doc_id_t doc, uint32_t freq, PostingRecord& record, bool has_freq,
  bool counts_docs) {
  if (_doc.last >= doc) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("While beginning document in postings_writer, error: "
              "docs out of order '",
              doc, "' < '", _doc.last, "'"));
  }

  if (_doc.Full()) {
    FlushDocBlock(record);
  }

  if (has_freq) {
    _doc.Push(doc, freq);
  } else {
    _doc.Push(doc);
  }

  if (counts_docs) {
    _docs.set(static_cast<uint32_t>(doc));
  }

  // First position offsets now is format dependent
  _pos.last = pos_limits::invalid();
  _pay.last = 0;
}

inline void PostingsWriter::OpenTerm(PostingRecord& record) {
  BeginTerm(record);
  ApplyToWriter([&](auto& writer) { writer.Reset(); });
  if (IsSubsetOf(IndexFeatures::Vec, _features)) {
    _term_docs.clear();
  }
  _term_docs_count = 0;
  _term_total_freq = 0;
}

inline bool PostingsWriter::WriteDocs(TermPostings& docs, PostingRecord& record,
                                      DocTee tee, uint64_t& budget) {
  const bool has_vec = IsSubsetOf(IndexFeatures::Vec, _features);
  const bool has_freq = IsSubsetOf(IndexFeatures::Freq, _features);
  const bool has_pos = IsSubsetOf(IndexFeatures::Pos, _features);
  const bool has_offs = IsSubsetOf(IndexFeatures::Offs, _features);
  const bool counts_docs = _precomputed_docs_count == 0;

  doc_id_t run_docs[doc_limits::kBlockSize];
  uint32_t run_freqs[doc_limits::kBlockSize];
  while (budget != 0) {
    const auto n = docs.NextDocs(run_docs, run_freqs);
    if (n == 0) {
      return true;
    }
    SDB_ASSERT(n <= doc_limits::kBlockSize);
    SDB_ASSERT(std::is_sorted(run_docs, run_docs + n, std::less_equal{}));
    if (_doc.last >= run_docs[0]) [[unlikely]] {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("While beginning document in postings_writer, error: "
                "docs out of order '",
                run_docs[0], "' < '", _doc.last, "'"));
    }
    if (has_vec) {
      _term_docs.insert(_term_docs.end(), run_docs, run_docs + n);
    }
    if (tee.docs && tee.docs->size() < tee.limit) {
      tee.docs->insert(
        tee.docs->end(), run_docs,
        run_docs + std::min<size_t>(n, tee.limit - tee.docs->size()));
    }

    for (uint32_t k = 0; k != n;) {
      if (_doc.Full()) {
        FlushDocBlock(record);
      }
      const auto take = std::min(doc_limits::kBlockSize - _doc.size, n - k);
      auto* docs_out = _doc.docs + _doc.size;
      std::copy_n(run_docs + k, take, docs_out);
      if (counts_docs) {
        for (uint32_t i = 0; i != take; ++i) {
          _docs.set(static_cast<uint32_t>(docs_out[i]));
        }
      }
      uint64_t positions = 0;
      if (has_freq) {
        const auto* freqs = run_freqs + k;
        std::copy_n(freqs, take, _doc.freqs + _doc.size);
        for (uint32_t i = 0; i != take; ++i) {
          SDB_ASSERT(freqs[i] >= block_io::kFreqBias);
          positions += freqs[i];
        }
      }
      _doc.size += take;
      _doc.last = docs_out[take - 1];

      if (has_pos) {
        Resolve(has_offs, [&]<bool Offs> IRS_FORCE_INLINE {
          PushDeltas<Offs>(docs, positions);
        });
      }
      _term_total_freq += static_cast<uint32_t>(positions);
      k += take;
    }
    _term_docs_count += n;
    budget -= std::min<uint64_t>(budget, n);
  }
  return false;
}

inline void PostingsWriter::CloseTerm(PostingRecord& record) {
  record.meta.docs_count = _term_docs_count;
  record.meta.freq = _term_total_freq;
  EndTerm(record);

  // Stream this term's fixed-width per-document payload (e.g. IVF quantized
  // codes) into ".pay", contiguous per term.
  if (IsSubsetOf(IndexFeatures::Vec, _features)) {
    SDB_ASSERT(_term_pay);
    record.pos.pay_start = _pay_out.Position();
    record.pos.pos_offset = _term_pay->PendingLanes();
    _term_pay->WriteTermPayload(_pay_out.Get(), _term_docs);
  }
}

inline void PostingsWriter::WriteSingle(SingleDoc single, PostingRecord& record,
                                        DocTee tee) {
  SDB_ASSERT(doc_limits::valid(single.doc) && !doc_limits::eof(single.doc));
  SDB_ASSERT((_features & (IndexFeatures::Pos | IndexFeatures::Vec)) ==
             IndexFeatures::None);
  SDB_ASSERT(_doc.size == 0);
  record.meta = {
    .docs_count = 1,
    .freq = IsSubsetOf(IndexFeatures::Freq, _features) ? single.freq : 0,
    .first = single.doc,
    .last = single.doc,
    .doc_start = _doc_out.Position(),
  };
  if (_precomputed_docs_count == 0) {
    _docs.set(static_cast<uint32_t>(single.doc));
    MarkDocs(single.doc, single.doc);
  }
  if (tee.docs && tee.docs->size() < tee.limit) {
    tee.docs->push_back(single.doc);
  }
}

inline void PostingsWriter::WritePostings(const PostingRows& postings,
                                          PostingRecord& record, DocTee tee) {
  if (postings.span.count == 1 &&
      (_features & (IndexFeatures::Pos | IndexFeatures::Vec)) ==
        IndexFeatures::None) {
    WriteSingle({.doc = postings.span.docs[0], .freq = 1}, record, tee);
    return;
  }
  BeginTerm(record);
  ApplyToWriter([&](auto& writer) { writer.Reset(); });

  const bool has_vec = IsSubsetOf(IndexFeatures::Vec, _features);
  if (has_vec) {
    _term_docs.clear();
  }
  const bool has_freq = IsSubsetOf(IndexFeatures::Freq, _features);
  const bool has_pos = IsSubsetOf(IndexFeatures::Pos, _features);
  const bool has_offs = IsSubsetOf(IndexFeatures::Offs, _features);
  const bool counts_docs = _precomputed_docs_count == 0;

  uint32_t docs_count = 0;
  uint32_t total_freq = 0;

  const auto begin_doc = [&](doc_id_t doc,
                             uint32_t occurrences) IRS_FORCE_INLINE {
    const uint32_t freq = has_freq ? occurrences : 0;
    if (has_vec) {
      _term_docs.push_back(doc);
    }
    if (tee.docs && tee.docs->size() < tee.limit) {
      tee.docs->push_back(doc);
    }
    BeginDocInTerm(doc, freq, record, has_freq, counts_docs);
    ++docs_count;
    total_freq += freq;
  };

  SDB_ASSERT(!has_pos || postings.span.pos != nullptr ||
             postings.pos_blocks != nullptr);
  SDB_ASSERT(!has_pos || !has_offs || postings.span.offs_start != nullptr ||
             postings.offs_start_blocks != nullptr);
  if (has_pos) {
    Resolve(has_offs, [&]<bool HasOffs> IRS_FORCE_INLINE {
      const auto emit_positions =
        [&](const uint32_t* pos, const uint32_t* offs_start,
            const uint32_t* offs_end, size_t n) IRS_FORCE_INLINE {
          if (n == 1) [[likely]] {
            if constexpr (HasOffs) {
              PushPosition<HasOffs>(pos[0], offs_start[0], offs_end[0]);
            } else {
              PushPosition<HasOffs>(pos[0]);
            }
          } else {
            PushPositions<HasOffs>(pos, offs_start, offs_end, n);
          }
        };

      postings.VisitRuns(begin_doc, emit_positions);
    });
  } else {
    postings.VisitRuns(begin_doc);
  }

  record.meta.docs_count = docs_count;
  record.meta.freq = total_freq;
  EndTerm(record);

  if (has_vec) {
    SDB_ASSERT(_term_pay);
    record.pos.pay_start = _pay_out.Position();
    record.pos.pos_offset = _term_pay->PendingLanes();
    _term_pay->WriteTermPayload(_pay_out.Get(), _term_docs);
  }
}

}  // namespace irs
