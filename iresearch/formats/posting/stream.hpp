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

#include <iterator>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting/block_codec.hpp"
#include "iresearch/formats/posting/block_io.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/formats/posting/iterator_pos.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

template<typename IteratorTraits, typename FieldTraits, typename InputType>
class PostingsStream : public PostingsCursor {
  static_assert((IteratorTraits::Features() & FieldTraits::Features()) ==
                IteratorTraits::Features());

 public:
  PostingsStream(const duckdb::InputFile* doc_in,
                 const duckdb::InputFile* pos_in,
                 const duckdb::InputFile* pay_in, bool has_score_bounds)
    : _doc_in{doc_in},
      _pos_in{pos_in},
      _pay_in{pay_in},
      _has_score_bounds{has_score_bounds} {
    if (_doc_in) {
      _file_in = InputType{*_doc_in};
      _file_in.ReadAheadUntil(_doc_in->GetSize(),
                              duckdb::ReadAheadSteps::SCANNING);
    }
  }

  void Reset(const PostingMeta& meta) final {
    _max_in_leaf = doc_limits::invalid();
    _left_in_leaf = 0;
    _left_in_list = 0;
    if (meta.docs_count == 0) {
      return;
    }
    if (meta.docs_count == 1) {
      const auto doc = doc_limits::min() + meta.doc_delta;
      *(std::end(_docs) - 1) = doc;
      if constexpr (IteratorTraits::Frequency()) {
        *(std::end(_freqs) - 1) = meta.freq;
      }
      _left_in_leaf = 1;
      _max_in_leaf = doc;
    } else {
      SDB_ASSERT(_doc_in);
      _file_in.Seek(meta.doc_start);

      auto& in = In();
      PrefetchDocs(*_doc_in, meta);
      if (meta.docs_count <= doc_limits::kBlockSize) {
        SkipScoreBounds(_has_score_bounds, in);
      }
      _left_in_list = meta.docs_count;
    }

    if constexpr (IteratorTraits::Position()) {
      const DocState state{
        .pos_in = _pos_in,
        .pay_in = _pay_in,
        .term_state = &meta,
        .enc_buf = _enc_buf,
        .scan = true,
      };
      _pos.Prepare(state);
    }
  }

  uint32_t NextDocs(doc_id_t* docs, uint32_t* freqs) final {
    if (_left_in_leaf == 0) {
      if (_left_in_list == 0) {
        return 0;
      }
      ReadLeaf(_max_in_leaf);
    }
    const auto n = _left_in_leaf;
    std::copy_n(std::end(_docs) - n, n, docs);
    if constexpr (IteratorTraits::Frequency()) {
      std::copy_n(std::end(_freqs) - n, n, freqs);
    }
    _left_in_leaf = 0;
    return n;
  }

  void NextPositions(uint32_t* pos, uint32_t* offs_start, uint32_t* offs_len,
                     uint32_t n) final {
    if constexpr (IteratorTraits::Position()) {
      _pos.ReadDeltas(pos, offs_start, offs_len, n);
    } else {
      TermPostings::NextPositions(pos, offs_start, offs_len, n);
    }
  }

  void SkipPositions(uint64_t n) final {
    if constexpr (IteratorTraits::Position()) {
      _pos.SkipDeltas(n);
    } else {
      TermPostings::SkipPositions(n);
    }
  }

 private:
  using Position = PositionImpl<IteratorTraits, InputType>;

  IRS_FORCE_INLINE InputType& In() noexcept { return _file_in; }

  void ReadLeaf(doc_id_t prev) {
    auto& in = In();
    if (_left_in_list >= doc_limits::kBlockSize) [[likely]] {
      block_io::ReadBlockDelta(in, _enc_buf, _docs, prev);
      _left_in_leaf = doc_limits::kBlockSize;
      _left_in_list -= doc_limits::kBlockSize;
      ReadLeafFreqs(doc_limits::kBlockSize);
    } else {
      const auto tail = _left_in_list;
      block_io::ReadTailDelta(tail, in, _enc_buf, _docs, prev);
      _left_in_leaf = tail;
      _left_in_list = 0;
      ReadLeafFreqs(tail);
    }
    _max_in_leaf = *(std::end(_docs) - 1);
  }

  void ReadLeafFreqs(uint32_t len) {
    if constexpr (IteratorTraits::Frequency()) {
      block_io::ReadTail<block_io::kFreqBias>(len, In(), _enc_buf, _freqs);
    } else if constexpr (FieldTraits::Frequency()) {
      // Only a full block is followed by more of this term's documents, so
      // only a full block has to be stepped over.
      if (len == doc_limits::kBlockSize) {
        block_io::SkipBlock(In());
      }
    }
  }

  ABSL_CACHELINE_ALIGNED uint32_t _enc_buf[block_io::kEncWords];
  [[no_unique_address]] ABSL_CACHELINE_ALIGNED utils::Need<
    IteratorTraits::Frequency(),
    SlackBuf<uint32_t, doc_limits::kBlockSize, block_codec::kOutSlack>> _freqs;
  DocsBuf _docs;
  const duckdb::InputFile* _doc_in;
  const duckdb::InputFile* _pos_in;
  const duckdb::InputFile* _pay_in;
  InputType _file_in;
  [[no_unique_address]] utils::Need<IteratorTraits::Position(), Position> _pos;
  doc_id_t _max_in_leaf = doc_limits::invalid();
  uint32_t _left_in_leaf = 0;
  uint32_t _left_in_list = 0;
  bool _has_score_bounds;
};

}  // namespace irs
