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
#include <iresearch/formats/posting_meta.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/merge/doc_map.hpp>
#include <iresearch/index/merge/merge_progress.hpp>
#include <iresearch/index/merge/merged_postings.hpp>
#include <iresearch/utils/memory.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <numeric>
#include <random>
#include <span>
#include <vector>

#include "index/merge/support/live_bytes.hpp"
#include "tests_shared.hpp"

namespace {

struct Doc {
  irs::doc_id_t doc;
  std::vector<uint32_t> pos;
};

uint32_t OffsStart(uint32_t pos) { return pos * 10; }

uint32_t OffsLen(uint32_t pos) { return pos % 7 + 1; }

class FakePostings : public irs::TermPostings {
 public:
  FakePostings(std::span<const Doc> docs, std::span<const uint32_t> stream,
               uint32_t block)
    : _docs{docs}, _stream{stream}, _block{block} {}

  uint32_t NextDocs(irs::doc_id_t* docs, uint32_t* freqs) final {
    const auto n = std::min<size_t>(_docs.size() - _next, _block);
    for (size_t i = 0; i != n; ++i) {
      const auto& doc = _docs[_next + i];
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
      const auto p = _stream[_read + i];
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
  std::span<const Doc> _docs;
  std::span<const uint32_t> _stream;
  uint32_t _block;
  size_t _next = 0;
  size_t _announced = 0;
  size_t _read = 0;
};

struct FakeTerms {
  irs::TermPostings::ptr ReusePostings(irs::IndexFeatures,
                                       irs::TermPostings::ptr) const {
    return irs::memory::make_managed<irs::TermPostings, FakePostings>(
      std::span<const Doc>{docs}, std::span<const uint32_t>{stream}, block);
  }

  const irs::PostingMeta& cookie() const { return meta; }

  std::vector<Doc> docs;
  std::vector<uint32_t> stream;
  irs::PostingMeta meta;
  uint32_t block = 3;
};

void Seal(FakeTerms& terms) {
  terms.stream.clear();
  for (const auto& doc : terms.docs) {
    terms.stream.insert(terms.stream.end(), doc.pos.begin(), doc.pos.end());
  }
  terms.meta.docs_count = static_cast<uint32_t>(terms.docs.size());
  terms.meta.freq = static_cast<uint32_t>(terms.stream.size());
}

struct FakeInput {
  const FakeTerms* it;
  irs::TermPostings::ptr postings;
  const irs::DocRemap* remap;
};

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

class ReorderedPostingsTest : public ::testing::Test {
 protected:
  void SetUp() final {
    const std::vector<std::pair<size_t, std::vector<irs::doc_id_t>>> shapes{
      {8, {1, 3, 6}},
      {5, {5}},
      {4, {}},
    };
    size_t live = 0;
    for (const auto& [docs, masked] : shapes) {
      live += docs - masked.size();
    }
    std::vector<irs::doc_id_t> targets(live);
    std::iota(targets.begin(), targets.end(), irs::doc_limits::min());
    std::shuffle(targets.begin(), targets.end(), std::mt19937{5});
    size_t next = 0;
    for (size_t i = 0; i != shapes.size(); ++i) {
      const auto& [docs, masked] = shapes[i];
      auto& terms = _terms.emplace_back();
      auto& remap = _remaps.emplace_back(irs::IResourceManager::gNoop);
      remap.id_map.assign(docs + irs::doc_limits::min(),
                          irs::doc_limits::eof());
      for (irs::doc_id_t doc = irs::doc_limits::min(); doc <= docs; ++doc) {
        auto& entry = terms.docs.emplace_back(Doc{.doc = doc});
        for (uint32_t k = 0; k != 1 + (doc + i) % 3; ++k) {
          entry.pos.push_back(static_cast<uint32_t>(i * 1000 + doc * 10 + k));
        }
        if (!absl::c_linear_search(masked, doc)) {
          remap.id_map[doc] = targets[next++];
        }
      }
      Seal(terms);
    }
    for (size_t i = 0; i != _terms.size(); ++i) {
      _inputs.push_back({.it = &_terms[i], .remap = &_remaps[i]});
    }
  }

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

  void ExpectDrained(irs::ReorderedPostings& postings,
                     std::span<const size_t> group,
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
  irs::DocRemap remap{irs::IResourceManager::gNoop};
  constexpr auto kDocs =
    static_cast<irs::doc_id_t>(3 * irs::ReorderedPostings::kProgressStepDocs);
  remap.id_map.resize(kDocs + irs::doc_limits::min());
  for (irs::doc_id_t doc = irs::doc_limits::min(); doc <= kDocs; ++doc) {
    big.docs.push_back(Doc{.doc = doc, .pos = {doc}});
    remap.id_map[doc] = kDocs + irs::doc_limits::min() - doc;
  }
  big.block = irs::doc_limits::kBlockSize;
  Seal(big);
  std::vector<FakeInput> inputs;
  inputs.push_back({.it = &big, .remap = &remap});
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

TEST_F(ReorderedPostingsTest, ATermBuffersItsPostingsOnceUntilCleared) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr irs::doc_id_t kDocs = 8193;
  FakeTerms big;
  irs::DocRemap remap{irs::IResourceManager::gNoop};
  remap.id_map.resize(kDocs + irs::doc_limits::min());
  for (irs::doc_id_t doc = irs::doc_limits::min(); doc <= kDocs; ++doc) {
    big.docs.push_back(Doc{.doc = doc, .pos = {doc}});
    remap.id_map[doc] = kDocs + irs::doc_limits::min() - doc;
  }
  big.block = irs::doc_limits::kBlockSize;
  Seal(big);
  std::vector<FakeInput> inputs;
  inputs.push_back({.it = &big, .remap = &remap});
  const std::vector<size_t> group{0};
  const auto features = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                        irs::IndexFeatures::Offs;
  const auto exact = static_cast<int64_t>(
    irs::ReorderedPostings::BufferBytes(kDocs, kDocs, features));
  irs::ReorderedPostings postings{_progress};
  const auto before = tests::merge::LiveBytes();
  postings.Reset(inputs, group, features);
  EXPECT_LT(tests::merge::LiveBytes() - before, exact * 3 / 2);
  postings.Clear();
  EXPECT_LT(tests::merge::LiveBytes() - before, 1024);
#endif
}

}  // namespace
