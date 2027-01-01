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

#include <absl/algorithm/container.h>
#include <roaring/bitset_util.h>

#include <algorithm>
#include <optional>
#include <ranges>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/posting/block_io.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/search/leaf/enc_buf.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

inline constexpr uint64_t kBitsetDensity = 8;

inline uint64_t SegmentWords(uint32_t docs_count) noexcept {
  return docs_count / BitsetStorage::kBits + 1;
}

inline uint64_t SegmentWindows(uint32_t docs_count) noexcept {
  return docs_count / kWindowDocs + 1;
}

inline bool DensePosting(uint64_t docs, uint32_t docs_count) noexcept {
  return docs * kBitsetDensity >= docs_count;
}

inline uint64_t FoldRead(uint64_t docs, uint32_t docs_count,
                         uint64_t words) noexcept {
  return DensePosting(docs, docs_count) ? words : docs;
}

inline constexpr uint64_t kProbePostings = 20;

inline bool ProbeBeatsFold(uint32_t rarest, uint32_t densest,
                           uint32_t docs_count) noexcept {
  const auto words = SegmentWords(docs_count);
  return rarest * kProbePostings <= words +
                                      FoldRead(rarest, docs_count, words) +
                                      FoldRead(densest, docs_count, words);
}

template<typename Term>
bool AppliedInPlace(std::span<const Term> clause,
                    doc_id_t docs_count) noexcept {
  return clause.size() == 1 &&
         DensePosting(CookieOf(clause.front()).docs_count, docs_count);
}

struct OrBits {
  static constexpr auto kBits = BitsetStorage::kBits;
  static constexpr bool kOrdered = false;

  uint64_t* IRS_RESTRICT words;

  IRS_FORCE_INLINE void Run(doc_id_t prev, uint32_t len) noexcept {
    const uint32_t first = prev + 1;
    roaring::internal::bitset_set_range(words, first, first + len);
  }

  IRS_FORCE_INLINE void Bitset(doc_id_t prev,
                               const UnalignedWord* IRS_RESTRICT src,
                               uint32_t n, doc_id_t) noexcept {
    OrBlock(words, block_codec::BitsetBase(prev), src, n);
  }

  IRS_FORCE_INLINE void Doc(uint32_t doc) noexcept {
    SetBit(words[doc / kBits], doc % kBits);
  }

  IRS_FORCE_INLINE void Finish(uint32_t) noexcept {}
};

struct OrMarkedBits : OrBits {
  explicit OrMarkedBits(BitsetStorage& set) noexcept
    : OrBits{set.Words()}, own{set.Words()}, marked{set.Marked()->Words()} {}

  IRS_FORCE_INLINE void Begin(const auto& term) noexcept {
    words = term.is_marked ? marked : own;
  }

  uint64_t* own;
  uint64_t* marked;
};

struct OrBitsWithin {
  static constexpr auto kBits = BitsetStorage::kBits;
  static constexpr bool kOrdered = true;

  OrBitsWithin(BitsetStorage& set, doc_id_t begin, doc_id_t end) noexcept
    : words{set.Words()},
      own{set.Words()},
      marked{set.Marked() ? set.Marked()->Words() : nullptr},
      begin{static_cast<uint32_t>(begin)},
      end{static_cast<uint32_t>(end)} {
    SDB_ASSERT(this->begin % kBits == 0);
  }

  IRS_FORCE_INLINE bool Wants(const PostingMeta& meta) const noexcept {
    return static_cast<uint32_t>(meta.last) >= begin &&
           static_cast<uint32_t>(meta.first) < end;
  }

  IRS_FORCE_INLINE void Begin(const auto& term) noexcept {
    if constexpr (requires { term.is_marked; }) {
      words = term.is_marked ? marked : own;
    }
  }

  IRS_FORCE_INLINE void Run(doc_id_t prev, uint32_t len) noexcept {
    const uint32_t first = prev + 1;
    const auto from = std::max(first, begin);
    const auto to = std::min(first + len, end);
    if (from < to) {
      roaring::internal::bitset_set_range(words, from, to);
    }
  }

  IRS_FORCE_INLINE void Bitset(doc_id_t prev,
                               const UnalignedWord* IRS_RESTRICT src,
                               uint32_t n, doc_id_t) noexcept {
    const uint32_t base = block_codec::BitsetBase(prev);
    for (uint32_t i = 0; i != n; ++i) {
      const auto at = base + i * kBits;
      if (at >= begin && at < end) {
        words[at / kBits] |= src[i];
      }
    }
  }

  IRS_FORCE_INLINE void Doc(uint32_t doc) noexcept {
    if (doc >= begin && doc < end) {
      SetBit(words[doc / kBits], doc % kBits);
    }
  }

  template<size_t>
  IRS_FORCE_INLINE void Docs(const doc_id_t* IRS_RESTRICT docs,
                             uint32_t len) noexcept {
    const auto place_of = [&](uint32_t doc) {
      return static_cast<uint32_t>(PartitionIndex(0, len, [&](size_t i) {
        return static_cast<uint32_t>(docs[i]) < doc;
      }));
    };
    const auto from =
      static_cast<uint32_t>(docs[0]) < begin ? place_of(begin) : 0;
    const auto to =
      static_cast<uint32_t>(docs[len - 1]) >= end ? place_of(end) : len;
    for (auto i = from; i < to; ++i) {
      const uint32_t doc = docs[i];
      SetBit(words[doc / kBits], doc % kBits);
    }
  }

  uint64_t* words;
  uint64_t* own;
  uint64_t* marked;
  uint32_t begin;
  uint32_t end;
};

struct ClearBits {
  static constexpr auto kBits = BitsetStorage::kBits;
  static constexpr bool kOrdered = false;

  uint64_t* IRS_RESTRICT words;

  IRS_FORCE_INLINE void Run(doc_id_t prev, uint32_t len) noexcept {
    const uint32_t first = prev + 1;
    roaring::internal::bitset_reset_range(words, first, first + len);
  }

  IRS_FORCE_INLINE void Bitset(doc_id_t prev,
                               const UnalignedWord* IRS_RESTRICT src,
                               uint32_t n, doc_id_t) noexcept {
    ClearBlock(words, block_codec::BitsetBase(prev), src, n);
  }

  IRS_FORCE_INLINE void Doc(uint32_t doc) noexcept {
    UnsetBit(words[doc / kBits], doc % kBits);
  }

  IRS_FORCE_INLINE void Finish(uint32_t) noexcept {}
};

struct RetainBits {
  static constexpr auto kBits = BitsetStorage::kBits;
  static constexpr bool kOrdered = true;

  uint64_t* IRS_RESTRICT words;
  uint32_t at = 0;
  uint64_t keep = 0;

  static IRS_FORCE_INLINE uint64_t Between(uint64_t first,
                                           uint64_t last) noexcept {
    return ((uint64_t{2} << last) - 1) & (~uint64_t{0} << first);
  }

  static constexpr uint32_t kBulkGap = 16;

  IRS_FORCE_INLINE void Reach(uint32_t offset) noexcept {
    const auto word = offset / kBits;
    if (word == at) {
      return;
    }
    words[at] &= keep;
    keep = 0;
    auto gap = at + 1;
    at = word;
    if (word - gap >= kBulkGap) [[unlikely]] {
      std::fill(words + gap, words + word, uint64_t{0});
      return;
    }
    for (; gap != word; ++gap) {
      words[gap] = 0;
    }
  }

  IRS_FORCE_INLINE void Run(doc_id_t prev, uint32_t len) noexcept {
    const uint32_t first = prev + 1;
    const uint32_t last = prev + len;
    Reach(first);
    const auto word = last / kBits;
    if (word == at) {
      keep |= Between(first % kBits, last % kBits);
      return;
    }
    words[at] &= keep | (~uint64_t{0} << (first % kBits));
    at = word;
    keep = (uint64_t{2} << (last % kBits)) - 1;
  }

  IRS_FORCE_INLINE void Bitset(doc_id_t prev,
                               const UnalignedWord* IRS_RESTRICT src,
                               uint32_t n, doc_id_t last) noexcept {
    const uint32_t first = prev + 1;
    const uint32_t max = last;
    Reach(first);
    words[at] &= keep | (~uint64_t{0} << (first % kBits));
    RetainBlock(words, block_codec::BitsetBase(prev), first, src, n, max);
    at = max / kBits;
    keep = (uint64_t{2} << (max % kBits)) - 1;
  }

  IRS_FORCE_INLINE void Doc(uint32_t doc) noexcept {
    Reach(doc);
    keep |= uint64_t{1} << (doc % kBits);
  }

  static constexpr uint32_t kSpanWords = 64;

  template<size_t N>
  IRS_FORCE_INLINE void Docs(const doc_id_t* IRS_RESTRICT docs,
                             uint32_t len) noexcept {
    const uint32_t first = docs[0] / kBits;
    const uint32_t last = docs[len - 1] / kBits;
    if (last - first >= kSpanWords) [[unlikely]] {
      for (uint32_t i = 0; i != len; ++i) {
        Doc(docs[i]);
      }
      return;
    }
    Reach(docs[0]);
    uint64_t local[kSpanWords]{};
    local[0] = keep;
    VisitDocs<N>(len, [&](uint32_t i) IRS_FORCE_INLINE {
      const uint32_t doc = docs[i];
      local[doc / kBits - first] |= uint64_t{1} << (doc % kBits);
    });
    const auto span = last - first;
    for (uint32_t w = 0; w != span; ++w) {
      words[first + w] &= local[w];
    }
    at = last;
    keep = local[span];
  }

  IRS_FORCE_INLINE void Finish(uint32_t word_count) noexcept {
    if (at >= word_count) {
      return;
    }
    words[at] &= keep;
    std::fill(words + at + 1, words + word_count, uint64_t{0});
    at = word_count;
    keep = 0;
  }
};

inline constexpr uint64_t kFillPrefetch = 512;

template<typename Input, typename Sink>
void ReadPosting(const PostingMeta& meta, Input& in, uint32_t* IRS_RESTRICT enc,
                 uint64_t* IRS_RESTRICT holes, doc_id_t* IRS_RESTRICT docs,
                 bool has_freq, Sink& sink) {
  SDB_ASSERT(!IsInline(meta));

  [[maybe_unused]] const byte_type* at = nullptr;
  [[maybe_unused]] const byte_type* fetched = nullptr;
  if constexpr (Input::CONTIGUOUS) {
    at = in.Current();
    fetched = at;
  }

  const auto read_leaf = [&]<size_t N>(uint32_t len,
                                       doc_id_t prev) IRS_FORCE_INLINE {
    const auto leaf = [&] IRS_FORCE_INLINE {
      if constexpr (Input::CONTIGUOUS) {
        const auto* const from = std::max(fetched, at);
        for (uint64_t offset = 0; offset != kFillPrefetch;
             offset += ABSL_CACHELINE_SIZE) {
          __builtin_prefetch(from + offset);
        }
        fetched = at + kFillPrefetch;
        return block_io::FillView(in, at, len, holes, docs, prev,
                                  has_freq && len == doc_limits::kBlockSize);
      } else {
        return block_io::ReadTailForFill(len, in, enc, holes, docs, prev);
      }
    }();
    if (leaf.IsRun()) {
      sink.Run(prev, len);
    } else if (leaf.IsBitset()) {
      sink.Bitset(prev, leaf.bitset, leaf.words, leaf.max);
    } else {
      const auto* const data = docs + doc_limits::kBlockSize - len;
      if constexpr (requires { sink.template Docs<N>(data, len); }) {
        sink.template Docs<N>(data, len);
      } else if constexpr (Sink::kOrdered) {
        for (uint32_t i = 0; i != len; ++i) {
          sink.Doc(data[i]);
        }
      } else {
        VisitDocs<N>(len,
                     [&](uint32_t i) IRS_FORCE_INLINE { sink.Doc(data[i]); });
      }
    }
    if constexpr (!Input::CONTIGUOUS) {
      if (has_freq && len == doc_limits::kBlockSize) {
        block_io::SkipBlock(in);
      }
    }
    return leaf.max;
  };

  auto prev = meta.first - 1;
  for (auto blocks = meta.docs_count / doc_limits::kBlockSize; blocks--;) {
    prev = read_leaf.template operator()<doc_limits::kBlockSize>(
      doc_limits::kBlockSize, prev);
  }
  if (const auto tail = meta.docs_count % doc_limits::kBlockSize; tail != 0) {
    read_leaf.template operator()<std::dynamic_extent>(tail, prev);
  }
}

template<typename Input>
class PostingReader {
 public:
  explicit PostingReader(const duckdb::InputFile* doc) noexcept
    : _in{doc ? Input{*doc} : Input{}} {}

  const duckdb::InputFile& File() const noexcept { return *_in.File().get(); }

  template<typename Sink>
  void Read(const PostingMeta& meta, bool has_freq, Sink& sink) {
    auto& in = _in;
    PrefetchDocs(File(), meta);
    in.Seek(meta.doc_start);
    in.ReadAheadUntil(meta.doc_start + DocExtent(meta));
    ReadPosting(meta, in, Enc(), Holes(), Docs(), has_freq, sink);
  }

 private:
  uint32_t* Enc() noexcept { return EncOf<Input>(_enc); }

  uint64_t* Holes() noexcept { return _holes.data; }

  doc_id_t* Docs() noexcept { return _buf; }

  Input _in;
  DocsBuf _buf;
  HoleBuf _holes;
  [[no_unique_address]] NeedEnc<Input> _enc;
};

template<typename Sink>
IRS_FORCE_INLINE void ReadInline(const PostingMeta& meta, Sink& sink) {
  switch (ShapeOf(meta)) {
    case PostingShape::Single:
      sink.Doc(meta.first);
      break;
    case PostingShape::Pair:
      sink.Doc(meta.first);
      sink.Doc(meta.last);
      break;
    default:
      SDB_ASSERT(ShapeOf(meta) == PostingShape::Range);
      sink.Run(meta.first - 1, meta.docs_count);
      break;
  }
}

template<typename Term, typename Sink, typename Input>
IRS_FORCE_INLINE void ReadTerm(const Term& term, const TermReader* field,
                               PostingReader<Input>& r, Sink& sink) {
  const auto& meta = CookieOf(term);
  SDB_ASSERT(meta.docs_count != 0);
  if constexpr (requires { sink.Wants(meta); }) {
    if (!sink.Wants(meta)) {
      return;
    }
  }
  if constexpr (requires { sink.Begin(term); }) {
    sink.Begin(term);
  }
  if (IsInline(meta)) {
    ReadInline(meta, sink);
  } else {
    r.Read(meta, FreqOf(FieldOf(term, field)), sink);
  }
}

template<typename Term, typename Sink, typename Input>
void ReadTerms(std::span<const Term> terms, const TermReader* field,
               PostingReader<Input>& r, Sink& sink) {
  const auto metas =
    terms | std::views::transform([](const Term& term) -> const PostingMeta& {
      return CookieOf(term);
    });
  if (absl::c_any_of(
        metas, [](const PostingMeta& meta) { return DocExtent(meta) != 0; })) {
    PrefetchDocExtents(r.File(), metas);
  }
  for (const auto& term : terms) {
    ReadTerm(term, field, r, sink);
  }
}

inline void ReadFill(FillNode& node, doc_id_t end,
                     uint64_t* IRS_RESTRICT words) {
  constexpr auto kBits = BitsetStorage::kBits;
  for (auto min = doc_limits::kMin; min < end;) {
    const auto next = node.FillOr(min, min + kWindowDocs, words + min / kBits);
    if (next >= end) {
      break;
    }
    min = std::max(min + kWindowDocs, BitsetStorage::WindowMin(next));
  }
}

struct BitsetBuckets {
  std::vector<std::vector<PostingClause>> must;
  std::vector<PostingClause> must_not;
  std::vector<FillNode::ptr> fills;
  std::vector<FillNode::ptr> exclude_fills;
  const SegmentView* masked = nullptr;

  size_t Seed(doc_id_t docs_count) const noexcept {
    if (must.empty() || must.front().size() > 1) {
      return 0;
    }
    if (!AppliedInPlace(std::span<const PostingClause>{must.front()},
                        docs_count)) {
      return 0;
    }
    for (size_t i = 1; i != must.size(); ++i) {
      if (must[i].size() > 1) {
        return i;
      }
    }
    return 0;
  }

  bool NeedsSet() const noexcept {
    if (!fills.empty() || !exclude_fills.empty()) {
      return true;
    }
    for (const auto& clause : must) {
      if (clause.size() > 1) {
        return true;
      }
    }
    return false;
  }

  bool DenseLead(doc_id_t docs_count) const noexcept {
    return must.size() == 1 &&
           AppliedInPlace(std::span<const PostingClause>{must.front()},
                          docs_count);
  }
};

BitsetStorage BuildBitset(BitsetBuckets& buckets, const duckdb::InputFile* doc,
                          doc_id_t docs_count);

}  // namespace irs::detail
