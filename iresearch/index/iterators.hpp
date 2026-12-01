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

#include <atomic>
#ifdef __AVX2__
#include <immintrin.h>
#endif

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/search/lead/node.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/attribute_provider.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/iterator.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "iresearch/utils/tracked.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct TermPostings : memory::Managed {
  using ptr = memory::managed_ptr<TermPostings>;

  [[nodiscard]] static ptr empty() noexcept;

  virtual uint32_t NextDocs(doc_id_t* docs, uint32_t* freqs) = 0;

  virtual void NextPositions(uint32_t* /*pos*/, uint32_t* /*offs_start*/,
                             uint32_t* /*offs_len*/, uint32_t /*n*/) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("term postings hold no positions"));
  }

  virtual void SkipPositions(uint64_t /*n*/) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("term postings hold no positions"));
  }
};

struct ScoreDoc {
  score_t score = 0.0f;
  doc_id_t doc = doc_limits::eof();
  uint32_t segment_idx = 0;

  bool operator==(const ScoreDoc& other) const = default;
};

// TODO(mbkkt) Try to make it autovectorized,
// otherwise try to use xsimd/neon specific intrinsics
class LoserScoreCollector {
 public:
  LoserScoreCollector(std::atomic<score_t>& score_threshold,
                      std::span<ScoreDoc> hits, TrackedAllocator<> alloc)
    : _score_threshold{&score_threshold},
      _hits{hits.data()},
      _k{hits.size()},
      _tree(hits.size(), alloc) {
    SDB_ASSERT(!hits.empty());
  }

  IRS_FORCE_INLINE size_t AcceptedCount() const noexcept { return _size; }

  void SetSegment(uint32_t idx) noexcept { _current_segment = idx; }

  void Restart(score_t seed) noexcept {
    _size = 0;
    _root = 0;
    *_score_threshold = seed;
  }

  void SortHits() noexcept;

  IRS_FORCE_INLINE score_t ScoreThreshold() const noexcept {
    return _score_threshold->load(std::memory_order_relaxed);
  }

  IRS_FORCE_INLINE uint64_t TotalMatches() const noexcept { return _count; }

  IRS_FORCE_INLINE bool Admits(score_t score) const noexcept {
    return score > ScoreThreshold();
  }

  IRS_FORCE_INLINE void Add(score_t score, doc_id_t doc) noexcept {
    ++_count;
    const auto old_threshold = ScoreThreshold();
    auto new_threshold = old_threshold;
    if (TryPush(new_threshold, score, doc)) {
      RaiseScoreThreshold(old_threshold, new_threshold);
    }
  }

  template<bool Keep = false>
  IRS_FORCE_INLINE void ConsumeWindow(
    score_t* scores, uint64_t* mask, doc_id_t min, size_t num_blocks,
    utils::Need<Keep, const uint64_t*> keep) noexcept {
    const auto old_threshold = ScoreThreshold();
    auto new_threshold = old_threshold;
    for (size_t i = 0; i < num_blocks; ++i) {
      auto word = mask[i];
      if (word == 0) [[likely]] {
        SDB_ASSERT(std::all_of(scores + i * BitsRequired<uint64_t>(),
                               scores + (i + 1) * BitsRequired<uint64_t>(),
                               [](score_t score) { return score == 0; }));
        continue;
      }
      mask[i] = 0;
      if constexpr (Keep) {
        word = keep[i];
      }

      _count += std::popcount(word);
      auto* IRS_RESTRICT const score_base =
        scores + i * BitsRequired<uint64_t>();
      word &= GetScoreMask(score_base, new_threshold);
      const doc_id_t doc_base = min + i * BitsRequired<uint64_t>();

      while (word != 0) {
        const doc_id_t bit = std::countr_zero(word);
        word = PopBit(word);
        TryPush(new_threshold, score_base[bit], doc_base + bit);
      }

      std::memset(score_base, 0, BitsRequired<uint64_t>() * sizeof(score_t));
    }
    if (old_threshold < new_threshold) {
      RaiseScoreThreshold(old_threshold, new_threshold);
    }
  }

  template<bool Keep = false>
  IRS_FORCE_INLINE void ConsumeConstant(
    score_t score, uint64_t* mask, doc_id_t min, size_t num_blocks,
    utils::Need<Keep, const uint64_t*> keep) noexcept {
    const auto take = [&](size_t i) IRS_FORCE_INLINE {
      const auto word = std::exchange(mask[i], 0);
      if constexpr (Keep) {
        return word != 0 ? keep[i] : 0;
      } else {
        return word;
      }
    };
    const auto old_threshold = ScoreThreshold();
    auto new_threshold = old_threshold;
    size_t i = 0;
    for (; i != num_blocks && score > new_threshold; ++i) {
      auto word = take(i);
      _count += std::popcount(word);
      const doc_id_t doc_base = min + i * BitsRequired<uint64_t>();
      while (word != 0) {
        const doc_id_t bit = std::countr_zero(word);
        word = PopBit(word);
        TryPush(new_threshold, score, doc_base + bit);
      }
    }
    uint64_t count = 0;
    for (; i != num_blocks; ++i) {
      count += std::popcount(take(i));
    }
    _count += count;
    if (old_threshold < new_threshold) {
      RaiseScoreThreshold(old_threshold, new_threshold);
    }
  }

  IRS_FORCE_INLINE void AddDocs(const doc_id_t* docs, size_t count,
                                const score_t* scores) noexcept {
    _count += count;
    const auto old_threshold = ScoreThreshold();
    auto new_threshold = old_threshold;
    size_t i = 0;
#ifdef __AVX2__
    for (; i + 8 <= count; i += 8) {
      auto pass = static_cast<unsigned>(_mm256_movemask_ps(_mm256_cmp_ps(
        _mm256_loadu_ps(scores + i), _mm256_set1_ps(new_threshold), kCmpPred)));
      while (pass != 0) {
        const int bit = std::countr_zero(pass);
        pass = PopBit(pass);
        TryPush(new_threshold, scores[i + bit], docs[i + bit]);
      }
    }
#endif
    for (; i < count; ++i) {
      TryPush(new_threshold, scores[i], docs[i]);
    }
    if (old_threshold < new_threshold) {
      RaiseScoreThreshold(old_threshold, new_threshold);
    }
  }

 private:
  IRS_FORCE_INLINE void RaiseScoreThreshold(score_t old_threshold,
                                            score_t new_threshold) noexcept {
    SDB_ASSERT(old_threshold < new_threshold);
    while (!_score_threshold->compare_exchange_weak(
      old_threshold, new_threshold, std::memory_order_relaxed)) {
      if (old_threshold >= new_threshold) {
        return;
      }
    }
  }

#ifdef __AVX2__
  static constexpr int kCmpPred = _CMP_GT_OQ;

  IRS_FORCE_INLINE static uint64_t GetScoreMask(
    const score_t* IRS_RESTRICT scores, score_t threshold) noexcept {
    const auto v = _mm256_set1_ps(threshold);
    const auto max = _mm256_max_ps(
      _mm256_max_ps(
        _mm256_max_ps(_mm256_loadu_ps(scores), _mm256_loadu_ps(scores + 8)),
        _mm256_max_ps(_mm256_loadu_ps(scores + 16),
                      _mm256_loadu_ps(scores + 24))),
      _mm256_max_ps(_mm256_max_ps(_mm256_loadu_ps(scores + 32),
                                  _mm256_loadu_ps(scores + 40)),
                    _mm256_max_ps(_mm256_loadu_ps(scores + 48),
                                  _mm256_loadu_ps(scores + 56))));
    if (_mm256_movemask_ps(_mm256_cmp_ps(max, v, kCmpPred)) == 0) {
      return 0;
    }
    uint64_t mask = 0;
    for (int i = 0; i < 64; i += 8) {
      const uint64_t bits = _mm256_movemask_ps(
        _mm256_cmp_ps(_mm256_loadu_ps(scores + i), v, kCmpPred));
      mask |= bits << i;
    }
    return mask;
  }
#else
  IRS_FORCE_INLINE static uint64_t GetScoreMask(
    const score_t* IRS_RESTRICT scores, score_t threshold) noexcept {
    uint64_t mask = 0;
    for (int i = 0; i < 64; ++i) {
      mask |= uint64_t{scores[i] > threshold} << i;
    }
    return mask;
  }
#endif

  static constexpr uint32_t kNone = std::numeric_limits<uint32_t>::max();
  static constexpr uint64_t kKeyMask = 0xFFFFFFFF00000000;

  IRS_FORCE_INLINE static uint32_t Key(score_t score) noexcept {
    const auto bits = std::bit_cast<uint32_t>(score);
    const auto sign = static_cast<uint32_t>(static_cast<int32_t>(bits) >> 31);
    return bits ^ (sign | 0x80000000U);
  }

  IRS_FORCE_INLINE static uint64_t MakeNode(score_t score,
                                            uint32_t leaf) noexcept {
    return uint64_t{Key(score)} << 32 | leaf;
  }

  IRS_FORCE_INLINE static uint32_t Leaf(uint64_t node) noexcept {
    return static_cast<uint32_t>(node);
  }

  IRS_FORCE_INLINE static bool KeyLess(uint64_t lhs, uint64_t rhs) noexcept {
    return lhs < (rhs & kKeyMask);
  }

  IRS_FORCE_INLINE size_t Match(uint32_t leaf) const noexcept {
    return (_k + leaf) >> 1;
  }

  void Build() noexcept {
    uint64_t* IRS_RESTRICT const tree = _tree.data();
    for (size_t i = 1; i < _k; ++i) {
      tree[i] = kNone;
    }
    for (uint32_t leaf = 0; leaf != _k; ++leaf) {
      auto cur = MakeNode(_hits[leaf].score, leaf);
      for (size_t node = Match(leaf); node != 0; node >>= 1) {
        const auto slot = tree[node];
        if (Leaf(slot) == kNone) {
          tree[node] = cur;
          cur = kNone;
          break;
        }
        const bool win = KeyLess(slot, cur);
        tree[node] = win ? cur : slot;
        cur = win ? slot : cur;
      }
      if (Leaf(cur) != kNone) {
        _root = cur;
      }
    }
  }

  IRS_FORCE_INLINE void Replace(ScoreDoc hit) noexcept {
    uint64_t* IRS_RESTRICT const tree = _tree.data();
    const auto leaf = Leaf(_root);
    _hits[leaf] = hit;
    auto cur = MakeNode(hit.score, leaf);
    auto cur_key = cur & kKeyMask;
    for (size_t node = Match(leaf); node != 0; node >>= 1) {
      const auto loser = tree[node];
      const bool win = loser < cur_key;
      tree[node] = win ? cur : loser;
      cur = win ? loser : cur;
      cur_key = win ? loser & kKeyMask : cur_key;
    }
    _root = cur;
  }

  IRS_FORCE_INLINE bool TryPush(score_t& threshold, score_t score,
                                doc_id_t doc) noexcept {
    if (score <= threshold) {
      return false;
    }
    if (_size != _k) [[unlikely]] {
      _hits[_size++] = {score, doc, _current_segment};
      if (_size != _k) {
        return false;
      }
      Build();
    } else {
      Replace({score, doc, _current_segment});
    }
    const auto root = _hits[Leaf(_root)].score;
    if (root <= threshold) {
      return false;
    }
    threshold = root;
    return true;
  }

  uint64_t _count = 0;
  uint32_t _current_segment = 0;
  std::atomic<score_t>* IRS_RESTRICT _score_threshold;
  ScoreDoc* IRS_RESTRICT _hits;
  size_t _k;
  TrackedVector<uint64_t> _tree;
  size_t _size = 0;
  uint64_t _root = 0;
};

// One term's postings as block-contiguous columns: one row per (doc,
// position) occurrence, docs non-decreasing, freq(doc) = run length of
// equal doc. `pos`/`offs_*` are null when the field lacks the feature.
struct PostingsSpan {
  const uint32_t* docs;
  const uint32_t* pos;
  const uint32_t* offs_start;
  const uint32_t* offs_end;
  size_t count;
};

// One term's postings rows for a span-capable writer: either one
// contiguous span, or a row range over 2-level blocked lanes (the flush
// scatter shape), read in place -- no virtual dispatch, no copies.
// `span.docs` selects the form.
struct PostingRows {
  PostingsSpan span;
  const uint32_t* const* docs_blocks;
  const uint32_t* const* pos_blocks;
  const uint32_t* const* offs_start_blocks;
  const uint32_t* const* offs_end_blocks;
  uint64_t begin;
  uint64_t end;
  uint32_t block_shift;

  // Walks doc runs in order: `on_doc(doc, freq)` once per doc with its
  // complete freq (the skip protocol needs it up front), then
  // `on_positions(pos, offs_start, offs_end, n)` for each contiguous piece
  // of the doc's rows (one in all but the block-boundary case). The
  // doc-only overload compiles the position emission out.
  template<typename OnDoc>
  void VisitRuns(OnDoc&& on_doc) const {
    Visit<false>(on_doc, nullptr);
  }

  template<typename OnDoc, typename OnPositions>
  void VisitRuns(OnDoc&& on_doc, OnPositions&& on_positions) const {
    Visit<true>(on_doc, on_positions);
  }

 private:
  template<bool WithPositions, typename OnDoc, typename OnPositions>
  void Visit(OnDoc&& on_doc, OnPositions&& on_positions) const {
    if (span.docs != nullptr) {
      size_t i = 0;
      while (i < span.count) {
        const doc_id_t doc = span.docs[i];
        size_t j = i + 1;
        while (j < span.count && span.docs[j] == doc) {
          ++j;
        }
        on_doc(doc, static_cast<uint32_t>(j - i));
        if constexpr (WithPositions) {
          on_positions(span.pos + i,
                       span.offs_start ? span.offs_start + i : nullptr,
                       span.offs_end ? span.offs_end + i : nullptr, j - i);
        }
        i = j;
      }
      return;
    }
    // blocked form, taken only by a block-crossing term: a flat row cursor
    // makes runs cross block boundaries transparently, so the freq is
    // complete before the doc is handed over; only position emission has
    // to split at block edges (the lanes are not contiguous across them)
    const uint64_t mask = (uint64_t{1} << block_shift) - 1;
    const auto doc_at = [&](uint64_t row) {
      return docs_blocks[row >> block_shift][row & mask];
    };
    for (auto row = begin; row != end;) {
      const doc_id_t doc = doc_at(row);
      auto run_end = row + 1;
      while (run_end != end && doc_at(run_end) == doc) {
        ++run_end;
      }
      on_doc(doc, static_cast<uint32_t>(run_end - row));
      if constexpr (WithPositions) {
        for (auto cur = row; cur != run_end;) {
          const auto block = cur >> block_shift;
          const auto off = static_cast<size_t>(cur & mask);
          const auto stop = std::min(run_end, (block + 1) << block_shift);
          on_positions(
            pos_blocks[block] + off,
            offs_start_blocks ? offs_start_blocks[block] + off : nullptr,
            offs_end_blocks ? offs_end_blocks[block] + off : nullptr,
            static_cast<size_t>(stop - cur));
          cur = stop;
        }
      }
      row = run_end;
    }
  }
};

// What a field writer reads: each term hands over its posting list whole,
// through the batched span pull when the reader provides one and through
// `postings()`/`PostingsWriter::Write` otherwise. The write-side walk never
// asks what a term's postings cost, so it owes no record -- a separate
// contract rather than a mode of `TermIterator`.
struct TermOnlyIterator : Iterator<bytes_view, AttributeProvider> {
  using ptr = memory::managed_ptr<TermOnlyIterator>;

  // Return the associated posting list with the requested features.
  [[nodiscard]] virtual TermPostings::ptr postings(
    IndexFeatures features) const = 0;

  [[nodiscard]] virtual TermPostings::ptr ReusePostings(
    IndexFeatures features, TermPostings::ptr /*reuse*/) const {
    return postings(features);
  }

  // Columnar in-memory readers expose the current term's postings as
  // in-place row views so a postings writer can consume them without
  // per-doc iterator dispatch; file-backed and merge iterators keep
  // `postings`.
  // Batched term pull: fills a prefix of the parallel `terms`/`postings`
  // arrays with consecutive terms. Returns how many terms were filled
  // (0 = exhausted). Term views and row data stay valid until the following
  // NextTermsWithPostings call. A reader without a batched pull is
  // compaction-only and must never reach the flush path, so the default
  // refuses rather than reporting an empty field.
  virtual size_t NextTermsWithPostings(std::span<bytes_view> /*terms*/,
                                       std::span<PostingRows> /*postings*/,
                                       IndexFeatures /*features*/) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("term reader has no batched postings pull"));
  }
};

struct TermIterator : TermOnlyIterator {
  using ptr = memory::managed_ptr<TermIterator>;

  // Where the current term's postings live and how big they are. Decoding
  // happens here, once, so statistics collection and posting-list construction
  // share one parse of the entry. Answers the term the iterator stands on, so
  // it is called per term -- a pointer kept across a move reports the term it
  // was taken on. The reference is the iterator's own storage and dies with the
  // next move; copy to keep it.
  [[nodiscard]] virtual const PostingMeta& cookie() const = 0;
};

// Represents a result of seek operation
enum class SeekResult {
  // Exact value is found
  Found = 0,
  // Exact value is not found, an iterator is positioned at the next
  // greater value.
  NotFound,
  // No value greater than a target found, eof
  End,
};

// An iterator providing random and sequential access to term
// dictionary.
struct SeekTermIterator : TermIterator {
  using ptr = memory::managed_ptr<SeekTermIterator>;

  [[nodiscard]] static SeekTermIterator::ptr empty() noexcept;

  // Position iterator at a value that is not less than the specified
  // one. Returns seek result.
  virtual SeekResult seek_ge(bytes_view value) = 0;

  // Position iterator at `value` exactly. Returns `true` when the dictionary
  // holds it, `false` otherwise -- and on `false` the iterator is left wherever
  // answering took it, so its value must not be read.
  //
  // Not `seek_ge` plus a comparison: a miss is answered as soon as the block
  // that would hold the key says it has no terms, where `seek_ge` still has to
  // read the block after it to have somewhere to stand. Every exact-match
  // filter goes through here for that reason.
  virtual bool seek(bytes_view value) = 0;
};

// Position iterator to the specified min term or to the next term
// after the min term depending on the specified `Include` value.
// Returns true in case if iterator has been successfully positioned,
// false otherwise.
template<bool Include>
bool seek_min(SeekTermIterator& it, bytes_view min) {
  const auto res = it.seek_ge(min);

  return SeekResult::End != res &&
         (Include || SeekResult::Found != res || it.next());
}

// Position iterator `count` items after the current position.
// Returns true if the iterator has been successfully positioned
template<typename Iterator>
bool skip(Iterator& itr, size_t count) {
  while (count--) {
    if (!itr.next()) {
      return false;
    }
  }

  return true;
}

}  // namespace irs
