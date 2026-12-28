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

#include <algorithm>
#include <vector>

#include "iresearch/formats/posting/block_index.hpp"
#include "iresearch/formats/posting/block_io.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/formats/posting/iterator_pos.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/leaf/enc_buf.hpp"
#include "iresearch/search/leaf/posting_leaf.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<typename InputType, bool Offs = false>
class PostingPos : public PostingLeaf<InputType, kPosShape> {
  using Base = PostingLeaf<InputType, kPosShape>;
  using Base::_doc;
  using Base::_docs;
  using Base::_freqs;
  using Base::_last;
  using Base::_left_in_leaf;
  using Base::_left_in_list;
  using Base::_walk;
  using Base::Enc;
  using Base::In;
  using Base::ReadLeafDelta;

 public:
  using Base::InMemory;
  using PosTraits = IteratorTraitsImpl<true, true, Offs>;
  using Position = PositionImpl<PosTraits, InputType>;

  static constexpr bool kOffsets = Offs;

  PostingPos() = default;

  explicit PostingPos(const PostingMeta& meta,
                      const PostingPositions& positions,
                      const duckdb::InputFile* doc_in, IndexFeatures layout,
                      bool bounds, const duckdb::InputFile& pos_in,
                      const duckdb::InputFile* pay_in) {
    Prepare(meta, positions, doc_in, layout, bounds, pos_in, pay_in);
  }

  void Prepare(const PostingMeta& meta, const PostingPositions& positions,
               const duckdb::InputFile* doc_in, IndexFeatures layout,
               bool bounds, const duckdb::InputFile& pos_in,
               const duckdb::InputFile* pay_in);

  void PreparePositions(Position& pos, const PostingMeta& meta,
                        const PostingPositions& positions,
                        const duckdb::InputFile& pos_in,
                        const duckdb::InputFile* pay_in);

  doc_id_t Value() const noexcept { return _doc; }

  const doc_id_t& ValueRef() const noexcept { return _doc; }

  uint32_t Estimate() const noexcept { return _docs_count; }

  bool Covers(doc_id_t target) const noexcept { return target <= _last; }

  bool HintSpans(std::span<const DocSpan> spans);

  std::span<const doc_id_t> Upcoming() const noexcept {
    return {std::cend(_docs) - _left_in_leaf, _left_in_leaf};
  }

  std::span<const doc_id_t> Onward() const noexcept {
    const auto* const current = std::cend(_docs) - _left_in_leaf - 1;
    SDB_ASSERT(*current == _doc);
    return {current, _left_in_leaf + 1};
  }

  Position& Positions() noexcept { return _pos; }

  const BlockIndex* Blocks() {
    return _walk.Bounded() ? &_walk.Loaded(In()) : nullptr;
  }

  uint32_t LeafBlock() const noexcept {
    SDB_ASSERT(_left_in_list < _docs_count);
    return (_docs_count - _left_in_list - 1) / doc_limits::kBlockSize;
  }

  IRS_FORCE_INLINE doc_id_t Next() {
    if (_left_in_leaf == 0) [[unlikely]] {
      if (_left_in_list == 0) [[unlikely]] {
        return _doc = doc_limits::kEOF;
      }
      ReadLeafDelta(_last);
    }
    const auto freq = *(std::end(_freqs.data) - _left_in_leaf);
    _doc = *(std::end(_docs) - _left_in_leaf);
    --_left_in_leaf;
    _pos.Notify(freq, freq);
    _pos.Clear();
    return _doc;
  }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }

    if (_last < target && !SeekToLeaf(target)) [[unlikely]] {
      _left_in_leaf = 0;
      return _doc = doc_limits::kEOF;
    }

    static constexpr uint32_t kGroup = 8;

    auto left = _left_in_leaf;
    const auto* doc = std::end(_docs) - left;
    const auto* freq = std::end(_freqs.data) - left;
    uint32_t notify = 0;

    const auto found = [&](uint32_t i) IRS_FORCE_INLINE {
      _pos.Notify(freq[i], notify + freq[i]);
      _pos.Clear();
      _left_in_leaf = left - i - 1;
      return _doc = doc[i];
    };

    for (; left >= kGroup; left -= kGroup, doc += kGroup, freq += kGroup) {
      uint32_t below = 0;
      uint32_t skipped = 0;
      for (uint32_t i = 0; i != kGroup; ++i) {
        const auto lower = static_cast<uint32_t>(doc[i] < target);
        below += lower;
        skipped += freq[i] * lower;
      }
      notify += skipped;
      if (below != kGroup) {
        return found(below);
      }
    }

    for (uint32_t i = 0; i != left; ++i) {
      if (target <= doc[i]) {
        return found(i);
      }
      notify += freq[i];
    }

    _left_in_leaf = 0;
    return _doc = doc_limits::kEOF;
  }

  IRS_FORCE_INLINE doc_id_t Seek(doc_id_t target) {
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }

    if (_last < target && !SeekToLeaf(target)) [[unlikely]] {
      _left_in_leaf = 0;
      return _doc = doc_limits::kEOF;
    }

    const auto left = _left_in_leaf;
    const auto* const doc = std::end(_docs) - left;
    const auto* const freq = std::end(_freqs.data) - left;
    uint32_t notify = 0;
    for (uint32_t i = 0; i != left; ++i) {
      notify += freq[i];
      if (target <= doc[i]) {
        _pos.Notify(freq[i], notify);
        _pos.Clear();
        _left_in_leaf = left - i - 1;
        return _doc = doc[i];
      }
    }

    _left_in_leaf = 0;
    return _doc = doc_limits::kEOF;
  }

 private:
  void HintPositions(std::span<const BlockRun> runs);

  bool SeekToLeaf(doc_id_t target);

  Position _pos;
  uint32_t _docs_count = 0;
};

template<typename InputType, bool Offs>
void PostingPos<InputType, Offs>::Prepare(const PostingMeta& meta,
                                          const PostingPositions& positions,
                                          const duckdb::InputFile* doc_in,
                                          IndexFeatures layout, bool bounds,
                                          const duckdb::InputFile& pos_in,
                                          const duckdb::InputFile* pay_in) {
  SDB_ASSERT(IsSubsetOf(IndexFeatures::Pos, layout));
  SDB_ASSERT(!Offs || IsSubsetOf(IndexFeatures::Offs, layout));
  _docs_count = meta.docs_count;
  if (!this->OpenList(meta, doc_in, layout, bounds)) {
    this->SetInline(meta);
  }
  this->Walk().Position(positions);
  PreparePositions(_pos, meta, positions, pos_in, pay_in);
}

template<typename InputType, bool Offs>
void PostingPos<InputType, Offs>::PreparePositions(
  Position& pos, const PostingMeta& meta, const PostingPositions& positions,
  const duckdb::InputFile& pos_in, const duckdb::InputFile* pay_in) {
  const DocState state{
    .pos_in = &pos_in,
    .pay_in = pay_in,
    .positions = &positions,
    .freq = meta.freq,
    .enc_buf = Enc(),
  };
  pos.Prepare(state);
}

template<typename InputType, bool Offs>
bool PostingPos<InputType, Offs>::HintSpans(std::span<const DocSpan> spans) {
  BlockRun runs[kMostSpans];
  const auto count = this->RunsToHint(spans, runs);
  if (count == 0) {
    return false;
  }
  this->HintRuns({runs, count});
  HintPositions({runs, count});
  return true;
}

template<typename InputType, bool Offs>
void PostingPos<InputType, Offs>::HintPositions(
  std::span<const BlockRun> runs) {
  const auto n = _walk.Index().Size();
  duckdb::FileRange ranges[kMostSpans];
  for (size_t i = 0; i != runs.size(); ++i) {
    const auto start = _walk.PosStart(runs[i].first);
    const auto end =
      runs[i].last + 1 < n ? _walk.PosStart(runs[i].last + 1) : start;
    ranges[i] = {.offset = start,
                 .size = end - start + duckdb::PageResidency::kPageSize};
  }
  _pos.File().Hint(std::span{ranges, runs.size()});
}

template<typename InputType, bool Offs>
bool PostingPos<InputType, Offs>::SeekToLeaf(doc_id_t target) {
  if (target <= _walk.UpperBound()) [[unlikely]] {
    if (_left_in_list == 0) [[unlikely]] {
      return false;
    }
    ReadLeafDelta(_last);
    return true;
  }

  _left_in_list = _walk.Seek(target, In());
  if (_left_in_list == 0) [[unlikely]] {
    return false;
  }
  const auto last = this->SeekLanding();
  _pos.Prepare(last);
  ReadLeafDelta(last.doc);
  return true;
}

extern template void
  PostingLeaf<duckdb::MemoryReader, kPosShape>::ReadLeafDelta(doc_id_t);
extern template void
  PostingLeaf<duckdb::InputFileReader, kPosShape>::ReadLeafDelta(doc_id_t);
extern template class PostingPos<duckdb::MemoryReader, false>;
extern template class PostingPos<duckdb::MemoryReader, true>;
extern template class PostingPos<duckdb::InputFileReader, false>;
extern template class PostingPos<duckdb::InputFileReader, true>;

}  // namespace irs::detail
