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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstdint>
#include <numeric>
#include <random>
#include <span>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/index/merge/progress.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/memory.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "tests/iresearch/index/merge/support/live_bytes.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

struct Doc {
  irs::doc_id_t doc;
  std::vector<uint32_t> pos;
};

uint32_t OffsStart(uint32_t pos) { return pos * 10; }

uint32_t OffsLen(uint32_t pos) { return pos % 7 + 1; }

struct FakeTerms {
  const irs::PostingMeta& cookie() const { return meta; }
  irs::PostingPositions positions() const { return {}; }

  std::vector<Doc> docs;
  std::vector<uint32_t> stream;
  irs::PostingMeta meta;
  uint32_t block = 3;
};

class FakePostings final : public irs::PostingsCursor {
 public:
  explicit FakePostings(const FakeTerms& terms) : _terms{terms} {}

  void Reset(const irs::PostingMeta&, const irs::PostingPositions&) final {
    _next = 0;
    _announced = 0;
    _read = 0;
  }

  uint32_t NextDocs(irs::doc_id_t* docs, uint32_t* freqs) final {
    const auto n = std::min<size_t>(_terms.docs.size() - _next, _terms.block);
    for (size_t i = 0; i != n; ++i) {
      const auto& doc = _terms.docs[_next + i];
      docs[i] = doc.doc;
      freqs[i] = static_cast<uint32_t>(doc.pos.size());
      _announced += doc.pos.size();
    }
    _next += n;
    return static_cast<uint32_t>(n);
  }

  void NextPositions(uint32_t* pos, uint32_t* offs_start, uint32_t* offs_len,
                     uint32_t n) final {
    EXPECT_LE(_read + n, _announced);
    for (uint32_t i = 0; i != n; ++i) {
      const auto p = _terms.stream[_read + i];
      pos[i] = p;
      if (offs_start) {
        offs_start[i] = OffsStart(p);
        offs_len[i] = OffsLen(p);
      }
    }
    _read += n;
  }

  void SkipPositions(uint64_t n) final {
    EXPECT_LE(_read + n, _announced);
    _read += n;
  }

 private:
  const FakeTerms& _terms;
  size_t _next = 0;
  size_t _announced = 0;
  size_t _read = 0;
};

void Seal(FakeTerms& terms) {
  terms.stream.clear();
  for (const auto& doc : terms.docs) {
    terms.stream.insert(terms.stream.end(), doc.pos.begin(), doc.pos.end());
  }
  terms.meta.docs_count = static_cast<uint32_t>(terms.docs.size());
  terms.meta.freq = static_cast<uint32_t>(terms.stream.size());
}

void FillReversed(uint32_t docs, FakeTerms& terms, irs::DocRemap& remap) {
  remap.id_map.resize(docs);
  for (uint32_t doc = 0; doc != docs; ++doc) {
    auto& entry = terms.docs.emplace_back();
    entry.doc = doc;
    entry.pos.push_back(doc + 1);
    remap.id_map[doc] = docs - 1 - doc;
  }
  terms.block = irs::doc_limits::kBlockSize;
  Seal(terms);
}

struct FakeInput {
  const FakeTerms* it;
  irs::PostingsCursor::ptr postings;
  const irs::DocRemap* remap;
};

FakeInput MakeInput(const FakeTerms& terms, const irs::DocRemap& remap) {
  return {
    .it = &terms,
    .postings = std::make_unique<FakePostings>(terms),
    .remap = &remap,
  };
}

struct Drained {
  std::vector<irs::doc_id_t> docs;
  std::vector<uint32_t> freqs;
  std::vector<uint32_t> pos;
  std::vector<uint32_t> offs_start;
  std::vector<uint32_t> offs_len;
};

Drained Drain(irs::TermPostings& postings, irs::IndexFeatures features) {
  const bool freq = irs::IsSubsetOf(irs::IndexFeatures::Freq, features);
  const bool pos = irs::IsSubsetOf(irs::IndexFeatures::Pos, features);
  const bool offs = irs::IsSubsetOf(irs::IndexFeatures::Offs, features);
  Drained out;
  irs::doc_id_t docs[irs::doc_limits::kBlockSize];
  uint32_t freqs[irs::doc_limits::kBlockSize];
  while (const auto n = postings.NextDocs(docs, freqs)) {
    uint64_t positions = 0;
    for (uint32_t i = 0; i != n; ++i) {
      out.docs.push_back(docs[i]);
      if (freq) {
        out.freqs.push_back(freqs[i]);
        positions += freqs[i];
      }
    }
    while (pos && positions != 0) {
      const auto take = static_cast<uint32_t>(std::min<uint64_t>(positions, 2));
      uint32_t p[2];
      uint32_t start[2];
      uint32_t len[2];
      postings.NextPositions(p, offs ? start : nullptr, offs ? len : nullptr,
                             take);
      out.pos.insert(out.pos.end(), p, p + take);
      if (offs) {
        out.offs_start.insert(out.offs_start.end(), start, start + take);
        out.offs_len.insert(out.offs_len.end(), len, len + take);
      }
      positions -= take;
    }
  }
  return out;
}

class MergedPostingsTest : public ::testing::Test {
 protected:
  Drained Expected(std::span<const size_t> group,
                   irs::IndexFeatures features) const {
    const bool freq = irs::IsSubsetOf(irs::IndexFeatures::Freq, features);
    const bool pos = irs::IsSubsetOf(irs::IndexFeatures::Pos, features);
    const bool offs = irs::IsSubsetOf(irs::IndexFeatures::Offs, features);
    std::vector<std::pair<irs::doc_id_t, const Doc*>> live;
    for (const auto i : group) {
      for (const auto& doc : _terms[i].docs) {
        if (!_remaps[i].IsMasked(doc.doc)) {
          live.emplace_back(_remaps[i].Remap(doc.doc), &doc);
        }
      }
    }
    absl::c_sort(live, [](const auto& lhs, const auto& rhs) {
      return lhs.first < rhs.first;
    });
    Drained out;
    for (const auto& [target, doc] : live) {
      out.docs.push_back(target);
      if (freq) {
        out.freqs.push_back(static_cast<uint32_t>(doc->pos.size()));
      }
      if (pos) {
        out.pos.insert(out.pos.end(), doc->pos.begin(), doc->pos.end());
      }
      for (const auto p : doc->pos) {
        if (offs) {
          out.offs_start.push_back(OffsStart(p));
          out.offs_len.push_back(OffsLen(p));
        }
      }
    }
    return out;
  }

  template<typename Postings>
  void ExpectDrained(Postings& postings, std::span<const size_t> group,
                     irs::IndexFeatures features) {
    postings.Reset(_inputs, group, features);
    const auto actual = Drain(postings, features);
    const auto expected = Expected(group, features);
    EXPECT_EQ(expected.docs, actual.docs);
    EXPECT_EQ(expected.freqs, actual.freqs);
    EXPECT_EQ(expected.pos, actual.pos);
    EXPECT_EQ(expected.offs_start, actual.offs_start);
    EXPECT_EQ(expected.offs_len, actual.offs_len);
    EXPECT_FALSE(postings.Aborted());
  }

  std::vector<FakeTerms> _terms;
  std::vector<irs::DocRemap> _remaps;
  std::vector<FakeInput> _inputs;
  const irs::MergeProgress _progress = [] { return true; };
};

class ReorderedPostingsTest : public MergedPostingsTest {
 protected:
  void SetUp() final {
    const std::vector<std::pair<size_t, std::vector<irs::doc_id_t>>> shapes{
      {8, {0, 2, 5}},
      {5, {4}},
      {4, {}},
    };
    size_t live = 0;
    for (const auto& [docs, masked] : shapes) {
      live += docs - masked.size();
    }
    std::vector<irs::doc_id_t> targets(live);
    std::iota(targets.begin(), targets.end(), irs::doc_limits::kMin);
    std::shuffle(targets.begin(), targets.end(), std::mt19937{5});
    size_t next = 0;
    for (size_t i = 0; i != shapes.size(); ++i) {
      const auto& [docs, masked] = shapes[i];
      auto& terms = _terms.emplace_back();
      auto& remap = _remaps.emplace_back();
      remap.id_map.assign(docs, irs::doc_limits::kEOF);
      for (uint32_t doc = 0; doc != docs; ++doc) {
        auto& entry = terms.docs.emplace_back();
        entry.doc = doc;
        for (uint32_t k = 0; k != 1 + (doc + i) % 3; ++k) {
          entry.pos.push_back(static_cast<uint32_t>(i * 1000 + doc * 10 + k));
        }
        if (!absl::c_linear_search(masked, entry.doc)) {
          remap.id_map[doc] = targets[next++];
        }
      }
      Seal(terms);
    }
    for (size_t i = 0; i != _terms.size(); ++i) {
      _inputs.push_back(MakeInput(_terms[i], _remaps[i]));
    }
  }
};

struct SortedShape {
  size_t inputs;
  uint32_t docs;
  uint32_t stretch;
  uint32_t term_every;
  uint32_t masked_every;
  uint32_t block;
};

class SortedPostingsTest : public MergedPostingsTest {
 protected:
  void Make(const SortedShape& shape, uint32_t seed) {
    std::mt19937 rng{seed};
    _terms.assign(shape.inputs, {});
    _remaps.assign(shape.inputs, {});
    _inputs.clear();
    irs::doc_id_t target = 0;
    for (uint32_t doc = 0; doc < shape.docs;) {
      const size_t input = rng() % shape.inputs;
      const uint32_t stretch = 1 + rng() % shape.stretch;
      for (uint32_t i = 0; i != stretch; ++i, ++doc) {
        auto& map = _remaps[input].id_map;
        const auto source = static_cast<irs::doc_id_t>(map.size());
        const bool masked =
          shape.masked_every != 0 && rng() % shape.masked_every == 0;
        map.push_back(masked ? irs::doc_limits::kEOF : target++);
        if (rng() % shape.term_every != 0) {
          continue;
        }
        auto& entry = _terms[input].docs.emplace_back();
        entry.doc = source;
        for (uint32_t k = 0, count = 1 + rng() % 3; k != count; ++k) {
          entry.pos.push_back(rng() % 100000);
        }
      }
    }
    for (size_t i = 0; i != _terms.size(); ++i) {
      _terms[i].block = shape.block;
      Seal(_terms[i]);
    }
    for (size_t i = 0; i != _terms.size(); ++i) {
      _inputs.push_back(MakeInput(_terms[i], _remaps[i]));
    }
  }
};

TEST_F(SortedPostingsTest, DocsOfAllInputsComeInOrderWithTheirPositions) {
  constexpr auto kPos = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
  irs::SortedPostings postings{_progress};
  uint32_t seed = 0;
  for (const auto& shape : {
         SortedShape{1, 1000, 1, 1, 0, 256},
         SortedShape{2, 3000, 1, 1, 0, 256},
         SortedShape{2, 3000, 2000, 1, 3, 256},
         SortedShape{10, 20000, 1, 1, 0, 256},
         SortedShape{10, 20000, 30, 2, 5, 256},
         SortedShape{10, 20000, 5, 3, 2, 7},
         SortedShape{64, 5000, 3, 40, 10, 256},
         SortedShape{300, 50000, 500, 1, 4, 256},
         SortedShape{300, 400, 1, 1, 0, 1},
       }) {
    Make(shape, ++seed);
    std::vector<size_t> group(shape.inputs);
    absl::c_iota(group, size_t{0});
    for (const auto features :
         {irs::IndexFeatures::None, irs::IndexFeatures::Freq, kPos,
          kPos | irs::IndexFeatures::Offs}) {
      SCOPED_TRACE(seed);
      ExpectDrained(postings, group, features);
    }
    std::vector<size_t> some;
    for (size_t i = 0; i < shape.inputs; i += 3) {
      some.push_back(i);
    }
    ExpectDrained(postings, some, kPos);
  }
}

TEST_F(SortedPostingsTest, AStoppedMergeYieldsNoDocs) {
  Make({3, 2 * irs::SortedPostings::kProgressStepDocs, 1, 1, 0, 256}, 1);
  const std::vector<size_t> group{0, 1, 2};
  const irs::MergeProgress stop = [] { return false; };
  irs::SortedPostings postings{stop};
  postings.Reset(_inputs, group, irs::IndexFeatures::Freq);
  const auto drained = Drain(postings, irs::IndexFeatures::Freq);
  EXPECT_TRUE(postings.Aborted());
  EXPECT_LE(drained.docs.size(), irs::SortedPostings::kProgressStepDocs);
  irs::doc_id_t docs[irs::doc_limits::kBlockSize];
  uint32_t freqs[irs::doc_limits::kBlockSize];
  EXPECT_EQ(0, postings.NextDocs(docs, freqs));
}

TEST_F(SortedPostingsTest, AListOfAnotherLengthThanItsTermEndsWithAnError) {
  const std::vector<size_t> group{0, 1, 2};
  for (const int difference : {-1, 1}) {
    SCOPED_TRACE(difference);
    Make({3, 3000, 1, 1, 0, 256}, 1);
    _terms[1].meta.docs_count += difference;
    irs::SortedPostings postings{_progress};
    EXPECT_THROW(
      {
        postings.Reset(_inputs, group, irs::IndexFeatures::Freq);
        Drain(postings, irs::IndexFeatures::Freq);
      },
      irs::SqlException);
  }
}

TEST_F(ReorderedPostingsTest, MoreDocsThanTheTermsHoldEndWithAnError) {
  const std::vector<size_t> group{0, 1, 2};
  for (auto& terms : _terms) {
    terms.meta.docs_count = 1;
  }
  irs::ReorderedPostings postings{_progress};
  EXPECT_THROW(postings.Reset(_inputs, group, irs::IndexFeatures::Freq),
               irs::SqlException);
}

TEST_F(ReorderedPostingsTest, DocsComeInTargetOrderWithPositionsAndOffsets) {
  irs::ReorderedPostings postings{_progress};
  const std::vector<size_t> all{0, 1, 2};
  const auto features = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                        irs::IndexFeatures::Offs;
  ExpectDrained(postings, all, features);
  const std::vector<size_t> some{2, 0};
  ExpectDrained(postings, some, features);
}

TEST_F(ReorderedPostingsTest, PositionsWithoutOffsets) {
  irs::ReorderedPostings postings{_progress};
  const std::vector<size_t> all{0, 1, 2};
  ExpectDrained(postings, all,
                irs::IndexFeatures::Freq | irs::IndexFeatures::Pos);
}

TEST_F(ReorderedPostingsTest, DocsWithoutPositions) {
  irs::ReorderedPostings postings{_progress};
  const std::vector<size_t> all{0, 1, 2};
  ExpectDrained(postings, all, irs::IndexFeatures::Freq);
  ExpectDrained(postings, all, irs::IndexFeatures::None);
}

TEST_F(ReorderedPostingsTest, AStoppedMergeYieldsNoDocs) {
  FakeTerms big;
  irs::DocRemap remap;
  FillReversed(3 * irs::ReorderedPostings::kProgressStepDocs, big, remap);
  std::vector<FakeInput> inputs;
  inputs.push_back(MakeInput(big, remap));
  const std::vector<size_t> group{0};
  const irs::MergeProgress stop = [] { return false; };
  irs::ReorderedPostings postings{stop};
  postings.Reset(inputs, group,
                 irs::IndexFeatures::Freq | irs::IndexFeatures::Pos);
  EXPECT_TRUE(postings.Aborted());
  irs::doc_id_t docs[irs::doc_limits::kBlockSize];
  uint32_t freqs[irs::doc_limits::kBlockSize];
  EXPECT_EQ(0, postings.NextDocs(docs, freqs));
}

TEST(TermFootprintTest, ATermOfSeveralInputsIsSortedWithOneSpareBuffer) {
  constexpr uint64_t kInputs = 10;
  constexpr uint64_t kDocs = 1'000'000;
  const auto features = irs::IndexFeatures::Freq;
  const auto entry_bytes =
    irs::ReorderedPostings::EntryBytes(kDocs, 0, features);
  irs::TermFootprint total;
  for (uint64_t input = 0; input != kInputs; ++input) {
    total.Add({.docs = kDocs, .entry_bytes = entry_bytes});
  }
  EXPECT_EQ(
    kInputs * entry_bytes + irs::ReorderedPostings::SpareBytes(kInputs * kDocs),
    total.Bytes());
  EXPECT_LT(total.Bytes(), kInputs * entry_bytes * 5 / 4);
  EXPECT_EQ(0, irs::TermFootprint{}.Bytes());
}

TEST_F(ReorderedPostingsTest, ATermBuffersItsPostingsOnceUntilCleared) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr uint32_t kDocs = 8193;
  FakeTerms big;
  irs::DocRemap remap;
  FillReversed(kDocs, big, remap);
  std::vector<FakeInput> inputs;
  inputs.push_back(MakeInput(big, remap));
  const std::vector<size_t> group{0};
  const auto features = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                        irs::IndexFeatures::Offs;
  const auto exact = static_cast<int64_t>(
    irs::ReorderedPostings::EntryBytes(kDocs, kDocs, features) +
    irs::ReorderedPostings::SpareBytes(kDocs));
  irs::ReorderedPostings postings{_progress};
  const auto before = tests::merge::LiveBytes();
  postings.Reset(inputs, group, features);
  EXPECT_LT(tests::merge::LiveBytes() - before, exact * 3 / 2);
  postings.Clear();
  EXPECT_LT(tests::merge::LiveBytes() - before, 1024);
#endif
}

}  // namespace
