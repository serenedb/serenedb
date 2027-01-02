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

#include <algorithm>
#include <bit>
#include <cmath>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/build.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/fill/bitset_docs.hpp"
#include "iresearch/search/lead/bitset_docs.hpp"
#include "iresearch/search/lead/constant_scored.hpp"
#include "iresearch/search/leaf/posting_fill.hpp"
#include "iresearch/search/plan/collect.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/probe/bitset_docs.hpp"
#include "iresearch/search/probe/constant_scored.hpp"

namespace irs::detail {

inline constexpr bool kFoldOnlyWhenSmaller = false;

inline constexpr double kCostBlock = 512.0;
inline constexpr double kSparseProbeCost = 0.3;
inline constexpr double kLeafProbeCost = 1.0;
inline constexpr double kErasedProbeCost = 1.2;
inline constexpr double kMultiProbeCost = 16.0;
inline constexpr double kBlockProbeCost = 10.0;
inline constexpr double kBlockSeekCost = 1000.0;
inline constexpr double kBlockChildProbeCost = 60.0;
inline constexpr double kBlockPhraseProbeCost = 200.0;
inline constexpr double kStepBaseCost = 8.0;
inline constexpr double kStepJumpCost = 24.0;
inline constexpr double kDecodeCost = 0.25;
inline constexpr double kPositionalMatchCost = 110.0;
inline constexpr double kPositionalLeastCost = 8.0;
inline constexpr double kBooleanHitCost = 32.0;
inline constexpr double kBooleanFillWeight = 1.0;
inline constexpr double kHitCost = 1.5;
inline constexpr double kWindowRefillCost = 100.0;
inline constexpr double kWindowChildRefillCost = 60.0;
inline constexpr double kWindowChildSeekCost = 250.0;
inline constexpr double kWindowNestedRefillCost = 800.0;
inline constexpr double kEagerNestedWindowCost = 300.0;
inline constexpr double kProbedLeadCost = 2.0;
inline constexpr double kFilledCost = 1.0;
inline constexpr double kClearCost = 0.9;
inline constexpr double kEmitWordCost = 6.0;
inline constexpr double kLazyFillCost = 5.0;
inline constexpr double kWindowTestCost = 1.2;
inline constexpr double kWindowBlockCost = 2.0;
inline constexpr double kWindowDirtyTestCost = 2.0;
inline constexpr double kBitClearCost = 0.25;
inline constexpr double kBitTestCost = 1.0;
inline constexpr double kBitsetBatchCost = 20.0;
inline constexpr double kBitsetCandidateCost = 2.0;
inline constexpr double kEagerChildWindowCost = 50.0;
inline constexpr double kWindowLeadFillCost = 0.5;
inline constexpr double kWindowLeadCost = 200.0;
inline constexpr double kWindowChildLeadCost = 50.0;
inline constexpr double kBitsetProbeCost = 1.5;
inline constexpr double kBuildCost = 0.6;
inline constexpr double kSeedBuildCost = 0.65;
inline constexpr double kDenseBuildWordCost = 3.0;
inline constexpr double kFoldWordCost = 0.25;
inline constexpr uint64_t kPhraseMatchShare = 16;
inline constexpr double kMaskWordProbeCost = 0.3;
inline constexpr double kMaskCursorProbeCost = 0.4;
inline constexpr double kMaskBlockProbeCost = 2.0;
inline constexpr double kMaskScatterCost = 1.0;
inline constexpr double kMaskRunCost = 2.0;
inline constexpr double kMaskWindowCost = 8.0;
inline constexpr double kPlanListCost = 320.0;
inline constexpr double kPlanVisitCost = 16.0;
inline constexpr double kPlanProbeCost = 3.0;
inline constexpr double kPlanMissCost = 1.0;
inline constexpr double kPlanClusterCost = 8.0;
inline constexpr uint64_t kPlanReadCost = 32;
inline constexpr uint64_t kLeastJointRead = uint64_t{1} << 15;
inline constexpr uint64_t kMostReadByEach = uint64_t{1} << 18;
inline constexpr uint64_t kReadPerFiller = uint64_t{1} << 15;
inline constexpr double kFoldMargin = 1.25;
inline constexpr double kFoldProbeMargin = 1.7;
inline constexpr double kFoldExcludeMargin = 2.0;

enum class ExcludeUse {
  PerDoc,
  PerBlock,
};

struct ClauseCost {
  uint64_t docs;
  double matches;
  double sparse;
  double fill;
  double lazy_fill;
  double probe;
  double block_probe;
  double hit;
  uint64_t leaves;
  bool exact;
  bool nested;
  bool mask = false;
};

inline double PostingBuildCost(uint64_t docs, doc_id_t docs_count,
                               double per_doc) noexcept {
  const auto d = static_cast<double>(std::max<uint64_t>(docs, 1));
  const auto words = static_cast<double>(SegmentWords(docs_count));
  return std::min(per_doc * d, kDenseBuildWordCost * words *
                                 static_cast<double>(docs_count) / d);
}

inline double DocsEmitCost(double docs, double words) noexcept {
  return kEmitWordCost * words * (1.0 - std::exp(-docs / words));
}

inline constexpr double kLeafDocsReadCost =
  kStepBaseCost + kStepJumpCost +
  static_cast<double>(doc_limits::kBlockSize) * kDecodeCost;
inline constexpr double kLeafReadCost =
  kLeafDocsReadCost + static_cast<double>(doc_limits::kBlockSize) * kDecodeCost;
inline constexpr double kNormFetchCost = kStepJumpCost;
inline constexpr double kBoundCheckCost =
  kStepJumpCost + kNormFetchCost + kHitCost;

inline double LeadLocateCost(uint64_t lead_docs, uint64_t docs) noexcept {
  return std::min(1.0,
                  static_cast<double>(docs) /
                    static_cast<double>(std::max<uint64_t>(lead_docs, 1))) *
         kStepBaseCost;
}

inline double LeadLeafReads(uint64_t lead_docs, uint64_t docs) noexcept {
  return static_cast<double>(docs) /
         static_cast<double>(std::max<uint64_t>(lead_docs, 1)) /
         static_cast<double>(doc_limits::kBlockSize);
}

inline double BoundCheckSaving(double share, double read, double locate,
                               double pass, double match) noexcept {
  const auto admitted = share * pass;
  const auto none = std::exp(-admitted);
  const auto checked = admitted > 0 ? (1.0 - none) / admitted : 1.0;
  const auto unread =
    share > 0 ? (none - std::exp(-share)) / share : 1.0 - pass;
  return read * unread +
         checked * ((1.0 - pass) * (locate + match * kStepBaseCost) -
                    (1.0 - match) * kBoundCheckCost - match * kHitCost);
}

inline ClauseCost TermClauseCost(uint64_t docs, doc_id_t docs_count) noexcept {
  const auto d = static_cast<double>(docs);
  return {.docs = docs,
          .matches = d,
          .sparse = d,
          .fill = PostingBuildCost(docs, docs_count, kBuildCost),
          .lazy_fill = kLazyFillCost * d,
          .probe = kSparseProbeCost,
          .block_probe = kBlockProbeCost,
          .hit = kHitCost,
          .leaves = 1,
          .exact = true,
          .nested = false};
}

ClauseCost MaskClauseCost(const SegmentView& segment,
                          doc_id_t docs_count) noexcept;

ClauseCost ChildClauseCost(const QueryBuilder& child,
                           doc_id_t docs_count) noexcept;

struct FoldEmit {
  double word;
  double sparse_lead;
  bool docs;
};

template<typename Result>
inline constexpr uint64_t kFoldPostings = [] {
  static_assert(false,
                "this position has not said what a window costs it; a probed "
                "one is decided by TakeProbeBitset");
  return 0;
}();

template<>
inline constexpr uint64_t kFoldPostings<FillNode::ptr> = 4;
template<>
inline constexpr uint64_t kFoldPostings<LeadNode::ptr> = 4;

template<typename Result>
inline constexpr FoldEmit kFoldEmit{0.0, 1.0, true};

template<>
inline constexpr FoldEmit kFoldEmit<FillNode::ptr>{0.5, 6.0, false};

template<typename Terms>
uint64_t SumDocs(Terms terms) noexcept {
  uint64_t docs = 0;
  for (size_t i = 0; i != terms.size(); ++i) {
    docs += CookieOf(terms[i]).docs_count;
  }
  return docs;
}

inline uint64_t DocsOfLongList(double ranges) noexcept {
  constexpr double kDocsPerRange = doc_limits::kBlockSize / 2;
  return static_cast<uint64_t>(kDocsPerRange * ranges);
}

template<typename Terms>
ListExtents SumExtents(Terms terms, doc_id_t docs_count,
                       uint64_t docs_of_long) noexcept {
  ListExtents sum;
  sum.build = static_cast<double>(SegmentWords(docs_count));
  const auto share_of_doc = 1.0 / static_cast<double>(docs_count);
  double left = 1.0;
  for (size_t i = 0; i != terms.size(); ++i) {
    const PostingMeta& meta = CookieOf(terms[i]);
    const uint64_t docs = meta.docs_count;
    const uint64_t span = meta.last - meta.first + 1;
    sum.docs += static_cast<double>(docs);
    double read = 0;
    if (DensePosting(docs, static_cast<uint32_t>(span))) {
      const auto blocks = static_cast<double>(docs / doc_limits::kBlockSize);
      read =
        static_cast<double>(SegmentWords(static_cast<uint32_t>(span))) + blocks;
      if (!DensePosting(docs, docs_count)) {
        sum.build += kPlanClusterCost * blocks;
      }
    } else {
      read = static_cast<double>(docs + (docs > 2 ? kPlanReadCost : 0));
    }
    sum.read += read;
    sum.long_read += docs >= docs_of_long ? read : 0;
    sum.windows += static_cast<double>(std::min(docs, span / kWindowDocs + 1));
    sum.probe +=
      left * (kPlanMissCost +
              kPlanProbeCost * static_cast<double>(span) * share_of_doc);
    left *= 1.0 - static_cast<double>(docs) * share_of_doc;
  }
  return sum;
}

template<typename Terms>
std::vector<double> SpreadOverDocs(Terms terms, doc_id_t part_docs,
                                   size_t parts, double cost_of_list) {
  std::vector<double> work(parts + 1);
  const auto part_of = [&](uint32_t doc) {
    return std::min<size_t>(doc / static_cast<uint32_t>(part_docs), parts - 1);
  };
  for (size_t i = 0; i != terms.size(); ++i) {
    const PostingMeta& meta = CookieOf(terms[i]);
    const auto first = part_of(meta.first);
    const auto last = part_of(meta.last);
    const auto each = (static_cast<double>(meta.docs_count) + cost_of_list) /
                      static_cast<double>(last - first + 1);
    work[first] += each;
    work[last + 1] -= each;
  }
  double own = 0;
  for (auto& part : work) {
    own += part;
    part = own;
  }
  work.pop_back();
  return work;
}

inline bool FoldIsFaster(uint64_t per_window, size_t terms, uint64_t docs,
                         uint32_t docs_count) noexcept {
  return terms * docs >= per_window * SegmentWindows(docs_count);
}

template<typename Leaf>
inline constexpr size_t kWindowLeafBytes =
  sizeof(Leaf) + sizeof(Leaf*) + sizeof(doc_id_t);

inline bool FoldIsSmaller(size_t terms, const duckdb::InputFile* doc,
                          uint32_t docs_count) noexcept {
  const uint64_t leaf = Resolve(doc, []<typename Input> -> uint64_t {
    return kWindowLeafBytes<PostingFill<Input>>;
  });
  return terms * leaf >= docs_count / 8;
}

inline bool TakeFold(bool faster, size_t terms, const duckdb::InputFile* doc,
                     doc_id_t docs_count) noexcept {
  if (!faster) {
    return false;
  }
  if constexpr (kFoldOnlyWhenSmaller) {
    return FoldIsSmaller(terms, doc, docs_count);
  } else {
    return true;
  }
}

inline bool TakeWholeFold(bool faster, size_t terms,
                          const duckdb::InputFile* doc,
                          doc_id_t docs_count) noexcept {
  return FoldReachesSegment(docs_count) &&
         TakeFold(faster, terms, doc, docs_count);
}

template<typename Terms>
FoldKey TermsKey(Terms terms) noexcept {
  return {.terms = terms.data(), .term_count = terms.size()};
}

inline constexpr double kFewThreads = 4;

template<typename Terms>
ListExtents ExtentsOf(Terms terms, doc_id_t docs_count) {
  auto* const folds = gFoldReach.folds;
  const auto threads = folds ? folds->Threads() : 1.0;
  const auto sum = [&] {
    return SumExtents(
      terms, docs_count,
      DocsOfLongList(threads <= kFewThreads ? std::ceil(threads)
                                            : JointFold::kMostRanges));
  };
  return folds ? folds->Extents(TermsKey(terms), sum) : sum();
}

inline bool EachReadsAllLists(double read, double threads) noexcept {
  return threads <= kFewThreads || read <= kMostReadByEach;
}

inline double OwnReadOfFold(const ListExtents& lists) noexcept {
  constexpr double kSplitCost = 2;
  const auto* const folds = gFoldReach.folds;
  if (!folds || folds->Threads() < 2 || lists.read < 2 * kLeastJointRead) {
    return lists.read;
  }
  const auto threads = folds->Threads();
  const auto part_of_short =
    EachReadsAllLists(lists.read, threads)
      ? (1.0 + 1.0 / threads) / 2
      : kSplitCost / std::min(threads, lists.read / kReadPerFiller);
  return lists.long_read / threads +
         (lists.read - lists.long_read) * part_of_short;
}

template<typename Terms>
bool SharedFoldIsFaster(Terms terms, double share, doc_id_t docs_count) {
  const auto lists = ExtentsOf(terms, docs_count);
  const auto planned = kPlanListCost * static_cast<double>(terms.size()) +
                       kPlanVisitCost * share * lists.windows;
  const auto extra = std::max(OwnReadOfFold(lists) - share * lists.read, 0.0);
  return planned >= kFoldMargin * (extra + lists.build);
}

template<typename Terms>
bool TakeBitset(Terms terms, const duckdb::InputFile* doc, doc_id_t docs_count,
                uint64_t fold_postings) {
  if (terms.size() < 2) {
    return false;
  }
  const bool faster = [&] {
    if (FoldReachesSegment(docs_count)) {
      return FoldIsFaster(fold_postings, terms.size(), SumDocs(terms),
                          docs_count);
    }
    const auto share = FoldShare(docs_count);
    return share > 0 && (FoldIsBuilt(TermsKey(terms)) ||
                         SharedFoldIsFaster(terms, share, docs_count));
  }();
  return TakeFold(faster, terms.size(), doc, docs_count);
}

template<typename Term>
bool FoldProbeIsFaster(std::span<const Term> terms, double interrogations,
                       double share, doc_id_t docs_count, double margin) {
  const auto lists = ExtentsOf(terms, docs_count);
  const auto probed =
    kPlanListCost * (1.0 - share) * static_cast<double>(terms.size()) +
    share * interrogations * lists.probe;
  return probed >= margin * (OwnReadOfFold(lists) + lists.build);
}

template<typename Term>
bool TakeProbeBitset(std::span<const Term> terms, const duckdb::InputFile* doc,
                     doc_id_t docs_count, uint64_t interrogations) {
  if (terms.size() < 2) {
    return false;
  }
  const bool faster = [&] {
    if (FoldReachesSegment(docs_count)) {
      return interrogations * terms.size() >=
             SumDocs(terms) + SegmentWords(docs_count);
    }
    const auto share = FoldShare(docs_count);
    const auto rows = static_cast<double>(interrogations);
    const auto matches = ExtentsOf(terms, docs_count).docs;
    return share > 0 &&
           (FoldIsBuilt(TermsKey(terms)) ||
            FoldProbeIsFaster(terms, rows * matches / (docs_count + matches),
                              share, docs_count, kFoldProbeMargin));
  }();
  return TakeFold(faster, terms.size(), doc, docs_count);
}

uint64_t FoldConjunctionCost(
  std::span<const std::vector<PostingClause>> clauses, size_t lead, size_t seed,
  doc_id_t docs_count) noexcept;

uint64_t WalkConjunctionCost(
  std::span<const std::vector<PostingClause>> clauses, size_t lead,
  uint64_t candidates) noexcept;

template<typename DocsOf>
bool FoldBeatsWindow(size_t terms, DocsOf&& docs_of,
                     uint32_t docs_count) noexcept {
  if (terms < 3) {
    return false;
  }
  const uint64_t docs = docs_count;
  const uint64_t pair = docs_of(0) * docs_of(1) / std::max<uint64_t>(docs, 1);
  return pair * kWindowDocs >= docs;
}

bool TakeTermsFold(const BitsetBuckets& buckets, const duckdb::InputFile* doc,
                   doc_id_t docs_count) noexcept;

bool TakeConjunctionFold(const BitsetBuckets& buckets,
                         const duckdb::InputFile* doc, doc_id_t docs_count,
                         uint64_t candidates) noexcept;

template<typename Result>
struct BitsetNode;

template<>
struct BitsetNode<FillNode::ptr> {
  template<typename Set>
  static FillNode::ptr Make(Set&& set, TableFilter*) {
    return std::make_unique<fill::Impl<fill::BitsetDocs>>(
      std::forward<Set>(set));
  }
};

template<>
struct BitsetNode<LeadNode::ptr> {
  static LeadNode::ptr Make(FoldPtr set, TableFilter*) {
    return std::make_unique<lead::Impl<lead::BitsetDocs>>(std::move(set));
  }
};

template<typename Result>
Result MakeBitsetNode(BitsetBuckets&& buckets, const duckdb::InputFile* doc,
                      doc_id_t docs_count, TableFilter* table) {
  auto set = BuildBitset(buckets, doc, docs_count);
  if constexpr (std::is_same_v<Result, FillNode::ptr>) {
    return BitsetNode<Result>::Make(std::move(set), table);
  } else {
    return BitsetNode<Result>::Make(BitsetStorage::Share(std::move(set), false),
                                    table);
  }
}

template<typename Term>
BitsetBuckets DisjunctionBuckets(std::span<const Term> terms,
                                 const TermReader* field) {
  BitsetBuckets buckets;
  auto& clause = buckets.must.emplace_back();
  clause.reserve(terms.size());
  for (size_t i = 0; i != terms.size(); ++i) {
    clause.emplace_back(ClauseOf(terms[i], field));
  }
  return buckets;
}

template<typename Term>
bool HasMarks(std::span<const Term> terms) noexcept {
  if constexpr (requires(const Term& term) { term.is_marked; }) {
    return absl::c_any_of(terms,
                          [](const Term& term) { return term.is_marked; });
  } else {
    return false;
  }
}

template<typename Term>
BitsetStorage TermsBitset(std::span<const Term> terms, const TermReader* field,
                          const duckdb::InputFile* doc, doc_id_t docs_count) {
  BitsetStorage set{docs_count};
  const bool has_marks = HasMarks(terms);
  if (has_marks) {
    set.Mark(BitsetStorage{docs_count});
  }
  Resolve(doc, [&]<typename Input> {
    PostingReader<Input> reader{doc};
    if constexpr (requires(const Term& term) { term.is_marked; }) {
      if (has_marks) {
        OrMarkedBits bits{set};
        ReadTerms(terms, field, reader, bits);
        set.AddMarked(0, set.WordCount());
        return;
      }
    }
    OrBits bits{set.Words()};
    ReadTerms(terms, field, reader, bits);
  });
  set.Trim();
  return set;
}

template<typename Term>
std::vector<doc_id_t> RangesOfEqualWork(std::span<const Term> terms,
                                        uint32_t ranges, doc_id_t docs_count,
                                        double read_of_words) {
  constexpr uint32_t kMostParts = 1024;
  constexpr uint32_t kWindow = kWindowDocs;
  const uint32_t all = docs_count;
  const auto windows = (all + kWindow - 1) / kWindow;
  const auto part_docs = (windows + kMostParts - 1) / kMostParts * kWindow;
  const auto parts = (all - 1) / part_docs + 1;
  const auto work = SpreadOverDocs(terms, static_cast<doc_id_t>(part_docs),
                                   parts, kPlanReadCost);
  double left = absl::c_accumulate(work, read_of_words);
  double own = 0;
  std::vector<doc_id_t> begins;
  begins.reserve(ranges);
  begins.push_back(0);
  for (uint32_t part = 0; part + 1 != parts && begins.size() != ranges;
       ++part) {
    own += work[part] + read_of_words / parts;
    const auto rest = static_cast<double>(ranges - begins.size() + 1);
    if (own * rest >= left) {
      begins.push_back(static_cast<doc_id_t>((part + 1) * part_docs));
      left -= std::exchange(own, 0);
    }
  }
  return begins;
}

template<typename Term>
FoldSplit SplitFold(std::span<const Term> terms, double threads,
                    doc_id_t docs_count) {
  constexpr uint32_t kLeastRanges = 16;
  constexpr uint64_t kRangesPerThread = 4;
  constexpr uint64_t kPartsPerThread = 8;
  constexpr uint64_t kWordsPerRead = 4;
  const auto workers = static_cast<uint64_t>(std::ceil(threads));
  const auto read = SumDocs(terms) + kPlanReadCost * terms.size();
  const bool has_marks = HasMarks(terms);
  const auto words = (has_marks ? 2 : 1) * SegmentWords(docs_count);
  if (workers < 2 || read + words / kWordsPerRead < kLeastJointRead) {
    return {};
  }
  FoldSplit split{.has_marks = has_marks};
  const bool reads_all = EachReadsAllLists(static_cast<double>(read), threads);
  if (reads_all) {
    split.begins =
      RangesOfEqualWork(terms,
                        static_cast<uint32_t>(
                          std::min<uint64_t>(workers, JointFold::kMostRanges)),
                        docs_count, static_cast<double>(words) / kWordsPerRead);
    split.ranges = static_cast<uint32_t>(split.begins.size());
  } else {
    split.fillers =
      static_cast<uint32_t>(std::min(workers, read / kReadPerFiller));
    const auto ranges = std::bit_ceil(std::clamp<uint64_t>(
      kRangesPerThread * split.fillers, kLeastRanges, JointFold::kMostRanges));
    const uint32_t all = docs_count;
    split.range_docs =
      std::max<uint32_t>(kWindowDocs, std::bit_ceil(all) / ranges);
    split.ranges = (all - 1) / static_cast<uint32_t>(split.range_docs) + 1;
  }
  while (split.long_lists != terms.size() &&
         CookieOf(terms[split.long_lists]).docs_count >=
           DocsOfLongList(split.ranges)) {
    ++split.long_lists;
  }
  if (!reads_all) {
    split.parts = static_cast<uint32_t>(std::min(
      kPartsPerThread * split.fillers, terms.size() - split.long_lists));
  }
  return split;
}

template<typename Term>
FoldPtr FoldTerms(std::span<const Term> terms, const TermReader* field,
                  const duckdb::InputFile* doc, doc_id_t docs_count) {
  const auto key = TermsKey(terms);
  const auto alone = [&](bool shared) {
    return BitsetStorage::Share(TermsBitset(terms, field, doc, docs_count),
                                shared);
  };
  auto* const folds = gFoldReach.folds;
  const auto split = folds && !folds->Has(key)
                       ? SplitFold(terms, folds->Threads(), docs_count)
                       : FoldSplit{};
  if (split.ranges == 0) {
    return MakeFold(key, alone);
  }
  const FoldReachScope whole{0};
  return folds->GetTogether(
    key,
    [&](JointFold& fold) {
      const auto long_lists = terms.first(split.long_lists);
      const auto short_lists = terms.subspan(split.long_lists);
      Resolve(doc, [&]<typename Input> {
        PostingReader<Input> reader{doc};
        fold.Join(
          docs_count, split,
          [&](uint32_t part, JointFold::Splitter& docs) {
            for (size_t i = part; i < short_lists.size(); i += split.parts) {
              ReadTerm(short_lists[i], field, reader, docs);
            }
          },
          [&](doc_id_t begin, doc_id_t end, BitsetStorage& set) {
            const auto at = static_cast<uint32_t>(begin) / BitsetStorage::kBits;
            for (const auto& term : long_lists) {
              const auto& own = FieldOf(term, field);
              auto* words = set.Words();
              if constexpr (requires { term.is_marked; }) {
                words = term.is_marked ? set.Marked()->Words() : words;
              }
              PostingFill<Input>{CookieOf(term), doc, LayoutOf(own),
                                 BoundsOf(own), FreqOf(own)}
                .FillOr(begin, end, words + at);
            }
            if (split.parts == 0) {
              OrBitsWithin bits{set, begin, end};
              for (const auto& term : short_lists) {
                ReadTerm(term, field, reader, bits);
              }
            }
          });
      });
    },
    [&] { return alone(/*shared=*/true); });
}

template<typename Result, typename Term>
Result MakeBitsetOf(std::span<const Term> terms, const TermReader* field,
                    const duckdb::InputFile* doc, doc_id_t docs_count,
                    TableFilter* table) {
  if (!TakeBitset(terms, doc, docs_count, kFoldPostings<Result>)) {
    return {};
  }
  if constexpr (std::is_same_v<Result, FillNode::ptr>) {
    if (!gFoldReach.folds) {
      return BitsetNode<Result>::Make(
        TermsBitset(terms, field, doc, docs_count), table);
    }
  }
  return BitsetNode<Result>::Make(FoldTerms(terms, field, doc, docs_count),
                                  table);
}

}  // namespace irs::detail
