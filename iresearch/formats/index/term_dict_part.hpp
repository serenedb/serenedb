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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/index_meta.hpp"
#include "iresearch/formats/index/term_dict_assembler.hpp"
#include "iresearch/formats/index/term_dict_block_writer.hpp"
#include "iresearch/formats/index/term_dict_records.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::term_dict {

inline constexpr uint64_t kPartBase = uint64_t{1} << 42;

class SplitDocs {
 public:
  static constexpr uint64_t kWordsPerUnit = 8;

  explicit SplitDocs(uint64_t docs,
                     uint64_t precomputed_docs_count = 0) noexcept
    : _docs{docs}, _precomputed_docs_count{precomputed_docs_count} {}

  uint64_t PrecomputedDocsCount() const noexcept {
    return _precomputed_docs_count;
  }

  uint64_t Bytes() const noexcept {
    return _precomputed_docs_count != 0
             ? 0
             : bitset::bits_to_words(doc_limits::min() + _docs) *
                 sizeof(bitset::word_t);
  }

  void Fold(const PostingsWriter& part, size_t first_word, size_t end_word) {
    absl::MutexLock lock{&_mutex};
    if (_bits.size() == 0) {
      _bits.reset(doc_limits::min() + _docs);
    }
    part.FoldDocs(_bits, first_word, end_word);
    _first_word = std::min(_first_word, first_word);
    _end_word = std::max(_end_word, end_word);
  }

  bool Count(size_t& word, uint64_t& count, uint64_t& budget) const;

  void Release() noexcept {
    absl::MutexLock lock{&_mutex};
    _bits = bitset{};
    _first_word = std::numeric_limits<size_t>::max();
    _end_word = 0;
  }

 private:
  const uint64_t _docs;
  const uint64_t _precomputed_docs_count;
  mutable absl::Mutex _mutex;
  bitset _bits ABSL_GUARDED_BY(_mutex);
  size_t _first_word ABSL_GUARDED_BY(_mutex) =
    std::numeric_limits<size_t>::max();
  size_t _end_word ABSL_GUARDED_BY(_mutex) = 0;
};

class DictPart {
 public:
  struct Block {
    BlockBuilder keys;
    BlockRecords records;
    uint64_t size = 0;
    uint64_t records_bytes = 0;
  };

  struct Totals {
    uint64_t terms = 0;
    uint64_t total_freq = 0;
    uint64_t docs_sum = 0;
    bool has_score_bounds = false;
    bool fsst_used = false;
  };

  DictPart(const FlushState& state, const BasicTermReader& terms,
           uint32_t width, const DictFsst& fsst, SplitDocs& docs,
           uint32_t ordinal_bytes, bool first, uint32_t ordinal = 0);

  bool Step(uint64_t budget);

  std::vector<Block>& Blocks() noexcept { return _blocks; }
  const Totals& Stats() const noexcept { return _totals; }
  bytes_view Min() const noexcept { return _min; }
  const PostingMeta& Single() const noexcept { return _single; }
  const PostingsInputs& Inputs() const noexcept { return _inputs; }
  const PostingsBases& Sizes() const noexcept { return _sizes; }
  uint64_t RetainedBytes() const noexcept;

 private:
  void AddTerm(bytes_view term, const PostingMeta& meta);
  void Cut();
  void Finish();
  bool FoldDocs(uint64_t& budget);

  SplitDocs& _docs;
  PostingsWriter _pw;
  BlockAssembler _assembler;
  TermCursor _cursor;
  std::vector<Block> _blocks;
  PostingsInputs _inputs;
  PostingsBases _sizes;
  PostingMeta _single;
  bstring _key_prefix;
  bstring _min;
  FieldProperties _props;
  Totals _totals;
  size_t _word = 0;
  size_t _end_word = 0;
  bool _first;
  bool _written = false;
  bool _done = false;
};

}  // namespace irs::term_dict
