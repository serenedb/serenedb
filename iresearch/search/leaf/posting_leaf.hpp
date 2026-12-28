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

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <memory>
#include <span>

#ifdef __AVX2__
#include <immintrin.h>
#endif

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting/block_index.hpp"
#include "iresearch/formats/posting/block_io.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/leaf/enc_buf.hpp"
#include "iresearch/search/leaf/landings.hpp"
#include "iresearch/search/scorers/column_collector.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_provider.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/attribute_provider.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::detail {

constexpr block_io::FillLeaf::Kind InlineKindOf(
  const PostingMeta& meta) noexcept {
  using enum block_io::FillLeaf::Kind;
  return ShapeOf(meta) == PostingShape::Range ? Run : DocsTail;
}

enum class LeafReads : uint8_t {
  Grows,
  Whole,
};

struct LeafShape {
  bool scored = false;
  bool defer = false;
  bool freqs = false;
  bool gather = false;
  bool cursor = false;
  bool enc = false;
  bool delta = false;
  bool holes = false;
  bool docs = true;
  LeafReads reads = LeafReads::Grows;
};

inline constexpr LeafShape kFillShape{.cursor = true, .holes = true};

inline constexpr LeafShape kBatchShape{.docs = false};

inline constexpr LeafShape kScoredBatchShape{
  .scored = true,
  .freqs = true,
  .docs = false,
};

inline constexpr LeafShape kPosShape{.freqs = true, .delta = true};

inline constexpr LeafShape kCountShape{
  .delta = true,
  .reads = LeafReads::Whole,
};

inline constexpr LeafShape kWindowScoredShape{
  .scored = true,
  .freqs = true,
  .enc = true,
  .reads = LeafReads::Whole,
};

inline constexpr LeafShape kCursorShape{
  .cursor = true,
  .delta = true,
};

inline constexpr LeafShape kCursorScoredShape{
  .defer = true,
  .freqs = true,
  .gather = true,
  .cursor = true,
  .delta = true,
};

inline constexpr LeafShape kProbeShape{.cursor = true};

inline constexpr LeafShape kProbeScoredShape{
  .defer = true,
  .freqs = true,
  .gather = true,
  .cursor = true,
};

struct FreqLen {
  uint32_t value = 0;
};

struct DocSpan {
  doc_id_t first;
  doc_id_t last;
};

struct BlockRun {
  uint32_t first;
  uint32_t last;
};

inline constexpr size_t kMostSpans = 2 * BlockIndex::kRun;

struct LeafScore {
  ColumnArgsFetcher* fetcher = nullptr;
  ScoreFunction score;
  doc_id_t next_last = doc_limits::kInvalid;
  PostingBits bits;
};

struct LeafCursor {
  doc_id_t base = doc_limits::kInvalid;
};

template<ScoreMergeType MergeType, bool Counts>
IRS_FORCE_INLINE void AddDoc(doc_id_t doc, score_t score, doc_id_t min,
                             uint32_t* IRS_RESTRICT counts,
                             uint64_t* IRS_RESTRICT mask,
                             score_t* IRS_RESTRICT window) noexcept {
  static constexpr auto kBits = BitsRequired<uint64_t>();
  const uint32_t offset = doc - min;
  if constexpr (Counts) {
    ++counts[offset];
  }
  SetBit(mask[offset / kBits], offset % kBits);
  irs::Merge<MergeType>(window[offset], score);
}

template<ScoreMergeType MergeType, bool Counts>
IRS_FORCE_INLINE void AddWhole(const doc_id_t* begin, const doc_id_t* end,
                               const score_t* IRS_RESTRICT scores, doc_id_t min,
                               uint32_t* IRS_RESTRICT counts,
                               uint64_t* IRS_RESTRICT mask,
                               score_t* IRS_RESTRICT window) noexcept {
  const auto len = static_cast<uint32_t>(end - begin);
  if (len == doc_limits::kBlockSize) [[likely]] {
    VisitDocs<doc_limits::kBlockSize>(
      doc_limits::kBlockSize, [&](uint32_t i) IRS_FORCE_INLINE {
        AddDoc<MergeType, Counts>(begin[i], scores[i], min, counts, mask,
                                  window);
      });
  } else {
    for (uint32_t i = 0; i != len; ++i) {
      AddDoc<MergeType, Counts>(begin[i], scores[i], min, counts, mask, window);
    }
  }
}

template<ScoreMergeType MergeType, bool Counts>
IRS_FORCE_INLINE const doc_id_t* AddUntil(
  const doc_id_t* begin, const doc_id_t* end,
  const score_t* IRS_RESTRICT scores, doc_id_t min, doc_id_t max,
  uint32_t* IRS_RESTRICT counts, uint64_t* IRS_RESTRICT mask,
  score_t* IRS_RESTRICT window) noexcept {
  SDB_ASSERT(begin != end && *(end - 1) >= max);
  for (; *begin < max; ++begin, ++scores) {
    AddDoc<MergeType, Counts>(*begin, *scores, min, counts, mask, window);
  }
  return begin;
}

#ifdef __AVX2__
template<ScoreMergeType MergeType>
IRS_TARGET_AVX512 void MergeBits(const byte_type* IRS_RESTRICT words,
                                 uint32_t count,
                                 const score_t* IRS_RESTRICT scores,
                                 score_t* IRS_RESTRICT window) noexcept {
  constexpr uint32_t kLanes = sizeof(__m512) / sizeof(score_t);
  for (uint32_t w = 0; w != count; ++w) {
    const auto word = absl::little_endian::Load64(words + w * sizeof(uint64_t));
    for (uint32_t shift = 0; shift != BitsRequired<uint64_t>();
         shift += kLanes, window += kLanes) {
      const auto live = static_cast<__mmask16>(word >> shift);
      const uint32_t n = std::popcount(live);
      const auto args = _mm512_maskz_expand_ps(
        live, _mm512_maskz_loadu_ps(
                static_cast<__mmask16>(_bzhi_u32(0xFFFF, n)), scores));
      auto bucket = _mm512_loadu_ps(window);
      if constexpr (MergeType == ScoreMergeType::Sum) {
        bucket = _mm512_mask_add_ps(bucket, live, bucket, args);
      } else {
        static_assert(MergeType == ScoreMergeType::Max);
        bucket = _mm512_mask_max_ps(bucket, live, bucket, args);
      }
      _mm512_storeu_ps(window, bucket);
      scores += n;
    }
  }
}
#endif

template<ScoreMergeType MergeType>
IRS_FORCE_INLINE bool AddBits(const doc_id_t* docs,
                              const score_t* IRS_RESTRICT scores, doc_id_t min,
                              PostingBits bits, uint64_t* IRS_RESTRICT mask,
                              score_t* IRS_RESTRICT window) noexcept {
  if (bits.count == 0 || bits.origin < min) {
    return false;
  }
  const uint32_t at = bits.origin - min;
  if (at / kWindowBits + bits.count + (at % kWindowBits != 0 ? 1 : 0) >
      kWindowWords) {
    return false;
  }
  OrBlock(mask, at, reinterpret_cast<const UnalignedWord*>(bits.words),
          bits.count);
#ifdef __AVX2__
  if (HasAvx512()) {
    MergeBits<MergeType>(bits.words, bits.count, scores, window + at);
    return true;
  }
#endif
  VisitDocs<doc_limits::kBlockSize>(
    doc_limits::kBlockSize, [&](uint32_t i) IRS_FORCE_INLINE {
      const uint32_t offset = docs[i] - min;
      irs::Merge<MergeType>(window[offset], scores[i]);
    });
  return true;
}

template<typename InputType, LeafShape Shape>
class PostingLeaf {
 public:
  static constexpr bool kDefaultInit = true;

  PostingLeaf() = default;

  PostingLeaf(const PostingLeaf&) = delete;
  PostingLeaf& operator=(const PostingLeaf&) = delete;
  PostingLeaf(PostingLeaf&&) = delete;
  PostingLeaf& operator=(PostingLeaf&&) = delete;

  IRS_FORCE_INLINE doc_id_t Next() {
    if (_left_in_leaf == 0) [[unlikely]] {
      if (_left_in_list == 0) [[unlikely]] {
        return _doc = doc_limits::kEOF;
      }
      ReadLeafDelta(_last);
    }
    _doc = *(std::end(_docs) - _left_in_leaf);
    --_left_in_leaf;
    return _doc;
  }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    static_assert(Shape.cursor && Shape.delta);
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }

    if (_last < target && !ReadToDelta(target)) [[unlikely]] {
      _left_in_leaf = 0;
      return _doc = doc_limits::kEOF;
    }

    if (_left_in_list != 0) [[likely]] {
      const auto* it =
        BranchlessLowerBound<doc_limits::kBlockSize>(std::begin(_docs), target);
      _left_in_leaf = static_cast<uint32_t>(std::end(_docs) - it) - 1;
      return _doc = *it;
    }

    return Scan(target);
  }

  IRS_FORCE_INLINE doc_id_t Seek(doc_id_t target) {
    static_assert(Shape.cursor && Shape.delta);
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }

    if (_last < target && !ReadToDelta(target)) [[unlikely]] {
      _left_in_leaf = 0;
      return _doc = doc_limits::kEOF;
    }

    return Scan(target);
  }

  const ScoreInputs* Inputs() const noexcept
    requires(Shape.defer && Shape.gather)
  {
    return &_provider;
  }

 protected:
  static constexpr bool kEnc = Shape.enc || !InputType::CONTIGUOUS;
  static constexpr bool kLandings = Shape.cursor && !Shape.delta;
  static constexpr uint32_t kBlock = doc_limits::kBlockSize;
  static constexpr auto kBits = BitsRequired<uint64_t>();
  static constexpr doc_id_t kHintDocs = doc_id_t{1} << 16;

  IRS_FORCE_INLINE InputType& In() noexcept { return _in; }

  IRS_FORCE_INLINE uint32_t* Enc() noexcept {
    if constexpr (kEnc) {
      return _enc.data;
    } else {
      return nullptr;
    }
  }

  IRS_FORCE_INLINE uint64_t* Holes() noexcept {
    if constexpr (Shape.holes) {
      return _holes.data;
    } else {
      return nullptr;
    }
  }

  IRS_FORCE_INLINE score_t* Scores() noexcept {
    static_assert(Shape.enc && sizeof(score_t) == sizeof(uint32_t));
    return reinterpret_cast<score_t*>(_enc.data);
  }

  IRS_FORCE_INLINE const score_t* Scores() const noexcept {
    static_assert(Shape.enc && sizeof(score_t) == sizeof(uint32_t));
    return reinterpret_cast<const score_t*>(_enc.data);
  }

  IRS_FORCE_INLINE const score_t* ScoresAt(const doc_id_t* doc) const noexcept {
    return Scores() + (doc - std::cbegin(_docs));
  }

  IRS_FORCE_INLINE const UnalignedWord* StableBitset(
    const block_io::FillLeaf& leaf) noexcept {
    SDB_ASSERT(!leaf.IsBitset() || leaf.words <= _docs.size() *
                                                   sizeof(doc_id_t) /
                                                   sizeof(uint64_t));
    return block_io::StableBitset<InputType>(leaf, _docs.begin());
  }

  void OpenInput(const PostingMeta& meta, const duckdb::InputFile& doc_in,
                 bool scans = false) {
    _in = OpenDocInput<InputType>(meta, doc_in,
                                  scans ? duckdb::ReadAheadSteps::SCANNING
                                  : Shape.reads == LeafReads::Grows
                                    ? duckdb::ReadAheadSteps::SKIPPING
                                    : duckdb::ReadAheadSteps::NONE);
    if constexpr (Shape.reads == LeafReads::Whole) {
      PrefetchDocs(doc_in, meta);
      _hinted_end = 0;
    }
    _before = meta.first - 1;
    _last = doc_limits::kInvalid;
    _left_in_list = meta.docs_count;
  }

  IRS_FORCE_INLINE doc_id_t BaseOf(doc_id_t prev) const noexcept {
    return doc_limits::valid(prev) ? prev : _before;
  }

  IRS_FORCE_INLINE doc_id_t LeafSpanFrom(doc_id_t base) const noexcept {
    return _last - (base == _before ? doc_limits::kInvalid : base);
  }

  IRS_FORCE_INLINE doc_id_t LeafSpan() const noexcept {
    static_assert(Shape.cursor);
    return LeafSpanFrom(_cursor.base);
  }

  void ArmWalk(const PostingMeta& meta, IndexFeatures layout, bool bounds) {
    if (meta.docs_count > kBlock) {
      _walk.Arm(meta, BlockIndexShapeOf(layout, bounds));
    }
  }

  bool OpenList(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                IndexFeatures layout, bool bounds, bool scans = false) {
    SDB_ASSERT(meta.docs_count != 0);
    if (IsInline(meta)) {
      return false;
    }
    OpenInput(meta, *doc_in, scans);
    ArmWalk(meta, layout, bounds);
    return true;
  }

  IRS_FORCE_INLINE bool Armed() const noexcept { return _walk.Armed(); }

  IRS_FORCE_INLINE BlockCursor<InputType>& Walk() noexcept { return _walk; }

  IRS_FORCE_INLINE BlockLanding SeekLanding() {
    return _walk.template SeekLanding<Shape.freqs>(_in);
  }

  IRS_NO_INLINE void Land(doc_id_t min) {
    auto& walk = Walk();
    const auto left = walk.Seek(min, _in);
    _left_in_leaf = 0;
    _left_in_list = left;
    if (left == 0) [[unlikely]] {
      _doc = doc_limits::kEOF;
      return;
    }
    _last = SeekLanding().doc;
  }

  IRS_FORCE_INLINE bool Start(doc_id_t min, doc_id_t max) {
    if (_doc >= max) {
      return false;
    }
    if (min - _last > static_cast<doc_id_t>(doc_limits::kBlockSize) && Armed())
      [[unlikely]] {
      Land(min);
      if (doc_limits::eof(_doc)) {
        return false;
      }
    }
    if constexpr (Shape.reads == LeafReads::Whole) {
      if (max > _hinted_end - kHintDocs / 2 && Armed() && !_walk.Pending())
        [[unlikely]] {
        HintFrom(std::max(min, _hinted_end), max);
      }
    }
    return true;
  }

  IRS_NO_INLINE void HintFrom(doc_id_t from, doc_id_t max) {
    _hinted_end = max + std::min(kHintDocs, doc_limits::kEOF - max);
    const DocSpan span{.first = from, .last = _hinted_end - 1};
    HintSpans({&span, 1});
  }

  IRS_FORCE_INLINE void SetFreqLen(bool has_freq) noexcept {
    static_assert(!Shape.freqs);
    _freq_len.value = has_freq ? kBlock : 0;
  }

  IRS_FORCE_INLINE doc_id_t SetInline(const PostingMeta& meta) noexcept {
    static_assert(Shape.docs);
    if constexpr (Shape.freqs) {
      _left_in_leaf =
        InlineDocs<true>(meta, std::end(_docs), std::end(_freqs.data));
    } else {
      _left_in_leaf = InlineDocs<false>(meta, std::end(_docs), nullptr);
    }
    _before = meta.first - 1;
    if constexpr (Shape.cursor) {
      _cursor.base = _before;
    }
    if constexpr (Shape.scored) {
      _score.bits = {};
    }
    _last = meta.last;
    _left_in_list = 0;
    return meta.first;
  }

  void MakeScore(const SegmentView& segment, const TermReader& field,
                 const ScoreArgs& args) {
    static_assert(Shape.scored && Shape.freqs);
    _score.fetcher = args.fetcher;
    _provider.freq.value = _freqs.data;
    _score.score = PrepareScore(args, segment, field.meta(), _provider);
  }

  IRS_FORCE_INLINE void SetRecipe(const SegmentView& segment,
                                  const TermReader& field,
                                  const ScoreArgs& args) noexcept {
    static_assert(Shape.defer);
    _provider.recipe = {.segment = &segment, .field = &field, .args = args};
  }

  ScoreFunction MakeDeferredScore() {
    static_assert(Shape.defer && Shape.gather);
    _provider.freq.value = _gather.data;
    const auto& recipe = _provider.recipe;
    SDB_ASSERT(recipe.segment != nullptr && recipe.field != nullptr);
    return PrepareScore(recipe.args, *recipe.segment, recipe.field->meta(),
                        _provider);
  }

  IRS_FORCE_INLINE void SkipFreqs(uint32_t len) {
    static_assert(!Shape.freqs);
    SDB_ASSERT(len != 0);
    if (len == _freq_len.value) {
      block_io::SkipBlock(In());
    }
  }

  IRS_FORCE_INLINE void TakeFreqs(uint32_t len) {
    if constexpr (Shape.freqs) {
      block_io::ReadTail<block_io::kFreqBias>(len, In(), Enc(), _freqs.data);
    } else {
      SkipFreqs(len);
    }
  }

  void ReadLeafDelta(doc_id_t prev);

  template<bool Score = true>
  bool ReadLeafBelow(uint32_t len, doc_id_t min) {
    static_assert(Shape.scored && Shape.freqs && Shape.enc);
    auto& in = In();
    _score.bits =
      block_io::ReadTailDelta(len, in, _enc.data, _docs, BaseOf(_last));
    _last = *(std::cend(_docs) - 1);
    if (_last < min) {
      block_io::SkipTail(len, in);
      return false;
    }
    block_io::ReadTail<block_io::kFreqBias>(len, in, _enc.data, _freqs.data);
    if constexpr (Score) {
      _score.next_last = NextLast();
      ScoreLeaf(kBlock - len, len);
    }
    return true;
  }

  IRS_FORCE_INLINE doc_id_t NextLast() const noexcept {
    if (_left_in_list == 0 || !_walk.Armed() || _walk.Pending()) {
      return doc_limits::kInvalid;
    }
    return _walk.Index().Last(_walk.NextBlock(_left_in_list));
  }

  IRS_FORCE_INLINE void ScoreLeaf(uint32_t offset, uint32_t len) {
    static_assert(Shape.scored && Shape.freqs && Shape.enc);
    const auto* const docs = _docs + offset;
    if (len == kBlock) {
      FetchAndScorePostingBlock(*_score.fetcher, _score.score, docs, Scores(),
                                _score.next_last, _score.bits);
      return;
    }
    _provider.freq.value = _freqs.data + offset;
    FetchAndScore(*_score.fetcher, _score.score, docs, Scores() + offset, len);
    _provider.freq.value = _freqs.data;
  }

  template<ScoreMergeType MergeType>
  const doc_id_t* ScoreMasked(const doc_id_t* begin, const doc_id_t* end,
                              doc_id_t min, doc_id_t max,
                              const uint64_t* IRS_RESTRICT mask,
                              score_t* IRS_RESTRICT window) {
    static_assert(Shape.scored && Shape.freqs);
    doc_id_t docs[kBlock];
    uint32_t freqs[kBlock];
    uint32_t offsets[kBlock];
    uint32_t hits = 0;
    const auto* const first = std::cbegin(_docs);
    for (; begin != end && *begin < max; ++begin) {
      const auto offset = static_cast<uint32_t>(*begin - min);
      docs[hits] = *begin;
      freqs[hits] = _freqs.data[begin - first];
      offsets[hits] = offset;
      hits +=
        static_cast<uint32_t>(CheckBit(mask[offset / kBits], offset % kBits));
    }
    if (hits != 0) {
      score_t scores[kBlock];
      _provider.freq.value = freqs;
      FetchAndScore(*_score.fetcher, _score.score, docs, scores, hits);
      _provider.freq.value = _freqs.data;
      for (uint32_t i = 0; i != hits; ++i) {
        irs::Merge<MergeType>(window[offsets[i]], scores[i]);
      }
    }
    return begin;
  }

  doc_id_t Scan(doc_id_t target) {
    const auto* const end = std::cend(_docs);
    SDB_ASSERT(_left_in_leaf != 0 && _last >= target);
    auto left = _left_in_leaf;
    auto doc = *(end - left);
    if (doc < target) [[unlikely]] {
      do {
        doc = *(end - --left);
      } while (doc < target);
    }
    _left_in_leaf = left - 1;
    return _doc = doc;
  }

  template<typename Read>
  IRS_FORCE_INLINE bool SeekToLeaf(doc_id_t target, Read&& read) {
    static_assert(Shape.cursor);
    if (_walk.Armed() && !_walk.Pending()) {
      if (_left_in_list == 0) [[unlikely]] {
        return false;
      }
      const auto next = _walk.NextBlock(_left_in_list);
      const auto block = _walk.Index().Find(next, target);
      if (block == next) {
        read(_last);
        return true;
      }
      _left_in_list = _walk.MoveTo(block);
      if (_left_in_list == 0) [[unlikely]] {
        return false;
      }
      ReadLanded(read);
      return true;
    }
    const auto span = LeafSpan();
    const bool avoid_seek = target - span <= _last ||
                            target <= _walk.UpperBound() ||
                            target <= doc_limits::kMin;

    if (avoid_seek) [[unlikely]] {
      if (_left_in_list == 0) [[unlikely]] {
        return false;
      }
      read(_last);
      if (target <= _last) [[likely]] {
        return true;
      }
      if (_left_in_list == 0) [[unlikely]] {
        return false;
      }
    }

    _left_in_list = _walk.Seek(target, _in);
    if (_left_in_list == 0) [[unlikely]] {
      return false;
    }
    ReadLanded(read);
    return target <= _last;
  }

  template<typename Read>
  IRS_FORCE_INLINE void ReadLanded(Read&& read) {
    const auto landing = SeekLanding();
    if constexpr (kLandings) {
      _landed = true;
    }
    read(landing.doc);
  }

  bool ReadToDelta(doc_id_t target);

  uint32_t Landings(const doc_id_t* in, uint32_t n, uint32_t* blocks) {
    static_assert(Shape.cursor);
    if (!_walk.Armed() || _walk.Pending() || n < 2 || in[n - 1] <= _last ||
        (in[n - 1] - in[0]) / (n - 1) <= static_cast<uint32_t>(LeafSpan())) {
      return 0;
    }
    const auto block = _walk.NextBlock(_left_in_list);
    const auto landings = PlanLandings(
      _walk.Index(),
      {.block = block, .next = block, .upper = _last, .cap = kBlock}, in, n,
      blocks, [&](uint32_t landed) IRS_FORCE_INLINE {
        if constexpr (InputType::CONTIGUOUS) {
          const auto* const at = In().Data() + _walk.BlockStart(landed);
          __builtin_prefetch(at, 0, 2);
          __builtin_prefetch(at + ABSL_CACHELINE_SIZE, 0, 2);
        }
      });
    if (landings != 0 && !InMemory(blocks[landings - 1])) {
      HintBlocks({blocks, landings});
    }
    return landings;
  }

  void HintSpans(std::span<const DocSpan> spans) {
    BlockRun runs[kMostSpans];
    if (const auto count = RunsToHint(spans, runs); count != 0) {
      HintRuns({runs, count});
    }
  }

  uint32_t RunsToHint(std::span<const DocSpan> spans, BlockRun* runs) {
    SDB_ASSERT(!spans.empty() && spans.size() <= kMostSpans);
    if (spans.back().last <= _last || _left_in_list == 0 || !_walk.Armed()) {
      return 0;
    }
    return ArmedRunsToHint(spans, runs);
  }

  IRS_NO_INLINE uint32_t ArmedRunsToHint(std::span<const DocSpan> spans,
                                         BlockRun* runs) {
    const auto& index = _walk.Loaded(In());
    const auto n = index.Size();
    auto block = _walk.NextBlock(_left_in_list);
    if (InMemory(std::min(index.Find(block, spans.back().last), n - 1))) {
      return 0;
    }
    uint32_t count = 0;
    for (const auto& span : spans) {
      if (span.last <= _last) {
        continue;
      }
      const auto first = index.Find(block, std::max(span.first, _last + 1));
      if (first == n) {
        break;
      }
      block = std::min(index.Find(first, span.last), n - 1);
      runs[count++] = {.first = first, .last = block};
    }
    return count;
  }

  IRS_NO_INLINE void HintRuns(std::span<const BlockRun> runs) {
    SDB_ASSERT(runs.size() <= kBlock);
    duckdb::FileRange ranges[kBlock];
    for (size_t i = 0; i != runs.size(); ++i) {
      const auto start = _walk.BlockStart(runs[i].first);
      ranges[i] = {.offset = start,
                   .size = _walk.BlockEnd(runs[i].last) - start};
    }
    In().File()->Hint(std::span{ranges, runs.size()});
  }

  bool InMemory(uint32_t block) {
    const auto start = _walk.BlockStart(block);
    return In().File()->IsResident(start, _walk.BlockEnd(block) - start);
  }

  IRS_NO_INLINE void HintBlocks(std::span<const uint32_t> blocks) {
    BlockRun runs[kBlock];
    for (size_t i = 0; i != blocks.size(); ++i) {
      runs[i] = {.first = blocks[i], .last = blocks[i]};
    }
    HintRuns({runs, blocks.size()});
  }

  template<typename Read>
  IRS_FORCE_INLINE void LandOn(uint32_t block, Read&& read) {
    static_assert(Shape.cursor);
    if (block == _walk.NextBlock(_left_in_list)) {
      read(_last);
      return;
    }
    _left_in_list = _walk.MoveTo(block);
    ReadLanded(read);
  }

  struct FillRead {
    block_io::FillLeaf leaf;
    const UnalignedWord* bitset;
    uint32_t len;
  };

  IRS_FORCE_INLINE FillRead ReadLeafFill(doc_id_t prev) {
    static_assert(Shape.cursor && !Shape.delta);
    prev = BaseOf(prev);
    auto& in = In();
    in.Advance();
    const auto len = std::min(_left_in_list, kBlock);
    const bool landed = std::exchange(_landed, false);
    const auto leaf = block_io::ReadTailForFill(
      len, in, Enc(), Holes(), _docs, prev,
      landed ? _walk.UpperBound() : doc_limits::kInvalid);
    _left_in_list -= len;
    const auto* const bitset = StableBitset(leaf);
    if constexpr (!Shape.freqs) {
      if (landed) {
        in.Seek(_walk.BlockEnd(_walk.Block()));
      } else {
        SkipFreqs(len);
      }
    } else {
      TakeFreqs(len);
    }
    _cursor.base = prev;
    _last = leaf.max;
    return {.leaf = leaf, .bitset = bitset, .len = len};
  }

  [[no_unique_address]] utils::Need<kEnc, EncBuf> _enc;
  [[no_unique_address]] utils::Need<Shape.holes, HoleBuf> _holes;
  [[no_unique_address]] utils::Need<Shape.freqs, FreqBuf> _freqs;
  [[no_unique_address]] utils::Need<Shape.gather, GatherBuf> _gather;
  [[no_unique_address]] utils::Need<Shape.docs, DocsBuf> _docs;
  InputType _in;
  doc_id_t _doc = doc_limits::kInvalid;
  doc_id_t _last = doc_limits::kInvalid;
  doc_id_t _before = doc_limits::kInvalid;
  uint32_t _left_in_leaf = 0;
  uint32_t _left_in_list = 0;
  [[no_unique_address]] utils::Need<!Shape.freqs, FreqLen> _freq_len;
  [[no_unique_address]] utils::Need<Shape.scored, LeafScore> _score;
  [[no_unique_address]] utils::Need<
    Shape.scored || Shape.defer,
    std::conditional_t<Shape.defer, FreqProvider<ScoreInputs>, LeafProvider>>
    _provider;
  [[no_unique_address]] utils::Need<Shape.cursor, LeafCursor> _cursor;
  [[no_unique_address]] utils::Need<Shape.reads == LeafReads::Whole, doc_id_t>
    _hinted_end{};
  BlockCursor<InputType> _walk;
  [[no_unique_address]] utils::Need<kLandings, bool> _landed{};
};

template<typename InputType, LeafShape Shape>
void PostingLeaf<InputType, Shape>::ReadLeafDelta(doc_id_t prev) {
  static_assert(Shape.delta);
  prev = BaseOf(prev);
  if constexpr (Shape.cursor) {
    _cursor.base = prev;
  }
  auto& in = In();
  if constexpr (Shape.reads == LeafReads::Grows) {
    in.Advance();
  }
  if (_left_in_list >= kBlock) [[likely]] {
    const auto bits = block_io::ReadBlockDelta(in, Enc(), _docs, prev);
    _left_in_leaf = kBlock;
    _left_in_list -= kBlock;
    TakeFreqs(kBlock);
    if constexpr (Shape.scored) {
      _score.next_last = NextLast();
      _score.bits = bits;
    }
  } else {
    const auto tail = _left_in_list;
    block_io::ReadTailDelta(tail, in, Enc(), _docs, prev);
    _left_in_leaf = tail;
    _left_in_list = 0;
    TakeFreqs(tail);
    if constexpr (Shape.scored) {
      _score.bits = {};
    }
  }
  _last = *(std::end(_docs) - 1);
}

template<typename InputType, LeafShape Shape>
bool PostingLeaf<InputType, Shape>::ReadToDelta(doc_id_t target) {
  return SeekToLeaf(target, [this](doc_id_t prev) IRS_FORCE_INLINE {
    if constexpr (InputType::CONTIGUOUS) {
      if (prev != _last) [[unlikely]] {
        In().Landed();
      }
    }
    ReadLeafDelta(prev);
  });
}

}  // namespace irs::detail
