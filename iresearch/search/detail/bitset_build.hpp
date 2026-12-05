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
#include "iresearch/search/detail/bitset_storage.hpp"
#include "iresearch/search/detail/enc_buf.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

inline constexpr uint64_t kBitsetDensity = 8;

inline uint64_t SegmentWords(doc_id_t docs_count) noexcept {
  return static_cast<uint32_t>(docs_count) / BitsetStorage::kBits + 1;
}

inline uint64_t SegmentWindows(doc_id_t docs_count) noexcept {
  return static_cast<uint32_t>(docs_count) / kWindowDocs + 1;
}

inline bool DensePosting(uint64_t docs, doc_id_t docs_count) noexcept {
  return docs * kBitsetDensity >= static_cast<uint64_t>(docs_count);
}

inline uint64_t FoldRead(uint64_t docs, doc_id_t docs_count,
                         uint64_t words) noexcept {
  return DensePosting(docs, docs_count) ? words : docs;
}

inline constexpr uint64_t kProbePostings = 20;

inline bool ProbeBeatsFold(doc_id_t rarest, doc_id_t densest,
                           doc_id_t docs_count) noexcept {
  const auto words = SegmentWords(docs_count);
  return static_cast<uint64_t>(rarest) * kProbePostings <=
         words + FoldRead(rarest, docs_count, words) +
           FoldRead(densest, docs_count, words);
}

inline uint64_t BitsetOrigin(uint64_t prev) noexcept {
  return static_cast<uint64_t>(
    block_codec::BitsetBase(static_cast<doc_id_t>(prev)));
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

  IRS_FORCE_INLINE void Run(uint64_t prev, uint32_t len) noexcept {
    const auto first = static_cast<uint32_t>(prev + 1);
    roaring::internal::bitset_set_range(words, first, first + len);
  }

  IRS_FORCE_INLINE void Bitset(uint64_t prev,
                               const UnalignedWord* IRS_RESTRICT src,
                               uint32_t n, uint64_t) noexcept {
    OrBlock(words, BitsetOrigin(prev), src, n);
  }

  IRS_FORCE_INLINE void Doc(uint32_t doc) noexcept {
    SetBit(words[doc / kBits], doc % kBits);
  }

  IRS_FORCE_INLINE void Finish(uint32_t) noexcept {}
};

struct ClearBits {
  static constexpr auto kBits = BitsetStorage::kBits;
  static constexpr bool kOrdered = false;

  uint64_t* IRS_RESTRICT words;

  IRS_FORCE_INLINE void Run(uint64_t prev, uint32_t len) noexcept {
    const auto first = static_cast<uint32_t>(prev + 1);
    roaring::internal::bitset_reset_range(words, first, first + len);
  }

  IRS_FORCE_INLINE void Bitset(uint64_t prev,
                               const UnalignedWord* IRS_RESTRICT src,
                               uint32_t n, uint64_t) noexcept {
    ClearBlock(words, BitsetOrigin(prev), src, n);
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

  IRS_FORCE_INLINE void Reach(uint64_t offset) noexcept {
    const auto word = static_cast<uint32_t>(offset / kBits);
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

  IRS_FORCE_INLINE void Run(uint64_t prev, uint32_t len) noexcept {
    const uint64_t first = prev + 1;
    const uint64_t last = prev + len;
    Reach(first);
    const auto word = static_cast<uint32_t>(last / kBits);
    if (word == at) {
      keep |= Between(first % kBits, last % kBits);
      return;
    }
    words[at] &= keep | (~uint64_t{0} << (first % kBits));
    at = word;
    keep = (uint64_t{2} << (last % kBits)) - 1;
  }

  IRS_FORCE_INLINE void Bitset(uint64_t prev,
                               const UnalignedWord* IRS_RESTRICT src,
                               uint32_t n, uint64_t max) noexcept {
    const auto first = prev + 1;
    Reach(first);
    words[at] &= keep | (~uint64_t{0} << (first % kBits));
    RetainBlock(words, BitsetOrigin(prev), first, src, n, max);
    at = static_cast<uint32_t>(max / kBits);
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
    const auto first = static_cast<uint32_t>(docs[0] / kBits);
    const auto last = static_cast<uint32_t>(docs[len - 1] / kBits);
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
      const auto doc = static_cast<uint32_t>(docs[i]);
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
  for (size_t i = 0; i != terms.size(); ++i) {
    const auto& meta = CookieOf(terms[i]);
    SDB_ASSERT(meta.docs_count != 0);
    if (IsInline(meta)) {
      ReadInline(meta, sink);
      continue;
    }
    r.Read(meta, FreqOf(FieldOf(terms[i], field)), sink);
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

void FillBitset(BitsetBuckets& buckets, const duckdb::InputFile* doc,
                doc_id_t docs_count, BitsetStorage& bits);

template<typename P = NoPins>
BitsetStorage BuildBitset(BitsetBuckets& buckets, const duckdb::InputFile* doc,
                          doc_id_t docs_count) {
  SDB_ASSERT(!buckets.must.empty() || !buckets.fills.empty());
  SDB_ASSERT(buckets.fills.empty() || buckets.must.size() <= 1);
  BitsetStorage bits{docs_count};
  FillBitset(buckets, doc, docs_count, bits);
  auto* const words = bits.Words();

  if constexpr (P::template Pinned<MaskedAxis>(false)) {
    SDB_ASSERT(buckets.masked == nullptr);
  } else if (buckets.masked != nullptr) {
    ResolveDocsMask<P>(*buckets.masked, [&]<DocsMaskType Mask>(Mask mask) {
      mask.Remove(doc_limits::kMin, bits.End(), words);
    });
  }
  bits.Trim();
  return bits;
}

}  // namespace irs::detail
