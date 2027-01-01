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

#include <algorithm>
#include <numeric>
#include <random>
#include <utility>
#include <vector>

#include "iresearch/search/leaf/masked.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::doc_id_t;
using irs::block_io::FillLeaf;
using irs::detail::MaskedLeaf;

constexpr uint32_t kBlock = MaskedLeaf::kBlock;
constexpr uint32_t kBits = irs::BitsRequired<uint64_t>();
constexpr doc_id_t kPrev = 1000;
constexpr uint32_t kLead = kPrev + 1 - irs::block_codec::BitsetBase(kPrev);
static_assert(kLead != 0);
constexpr doc_id_t kPacked[kBlock]{};

struct BitsetLeaf {
  std::vector<doc_id_t> docs;
  std::vector<uint64_t> words;

  FillLeaf Fill() const {
    return {reinterpret_cast<const irs::UnalignedWord*>(words.data()),
            static_cast<uint32_t>(words.size()), docs.back(),
            FillLeaf::Kind::Bitset};
  }
};

bool Fits(uint32_t words, uint32_t len) { return len + kLead <= words * kBits; }

BitsetLeaf MakeBitsetLeaf(uint32_t words, uint32_t len, std::mt19937& rng) {
  const auto span = std::uniform_int_distribution<uint32_t>{
    std::max((words - 1) * kBits + 1, len + kLead) - kLead,
    words * kBits - kLead}(rng);
  std::vector<uint32_t> offsets(span - 1);
  std::iota(offsets.begin(), offsets.end(), 0);
  std::shuffle(offsets.begin(), offsets.end(), rng);
  offsets.resize(len - 1);
  offsets.push_back(span - 1);
  std::sort(offsets.begin(), offsets.end());
  BitsetLeaf leaf{.words = std::vector<uint64_t>(words)};
  for (const auto offset : offsets) {
    leaf.docs.push_back(kPrev + 1 + offset);
    const auto bit = kLead + offset;
    leaf.words[bit / kBits] |= uint64_t{1} << (bit % kBits);
  }
  return leaf;
}

uint32_t Rank(const std::vector<doc_id_t>& docs, doc_id_t target) {
  const auto it = std::lower_bound(docs.begin(), docs.end(), target);
  return static_cast<uint32_t>(kBlock - docs.size() + (it - docs.begin()));
}

void ExpectFind(MaskedLeaf& leaf, const std::vector<doc_id_t>& docs,
                doc_id_t target) {
  const auto it = std::lower_bound(docs.begin(), docs.end(), target);
  ASSERT_NE(docs.end(), it);
  EXPECT_EQ(*it, leaf.Find(kPacked, kPrev, target)) << target;
  EXPECT_EQ(Rank(docs, target), leaf.Index()) << target;
}

TEST(masked_leaf_test, bitset_leaves_find_every_target) {
  std::mt19937 rng{42};
  MaskedLeaf leaf;
  for (uint32_t words = 1; words <= irs::block_codec::kMaxBitsetWords;
       ++words) {
    for (const uint32_t len : {1U, 2U, 31U, 64U, 100U, kBlock}) {
      if (!Fits(words, len)) {
        continue;
      }
      const auto bitset = MakeBitsetLeaf(words, len, rng);
      const auto fill = bitset.Fill();
      leaf.Reset(fill, fill.bitset, len);
      for (auto target = kPrev - 1; target <= fill.max; ++target) {
        ExpectFind(leaf, bitset.docs, target);
      }
      leaf.Reset(fill, fill.bitset, len);
      for (auto target = kPrev + 1; target <= fill.max;
           target += 1 + rng() % (2 * kBits)) {
        ExpectFind(leaf, bitset.docs, target);
      }
    }
  }
}

TEST(masked_leaf_test, run_leaves_find_every_target) {
  MaskedLeaf leaf;
  for (const uint32_t len : {1U, 2U, 63U, 64U, 65U, kBlock}) {
    std::vector<doc_id_t> docs(len);
    std::iota(docs.begin(), docs.end(), kPrev + 1);
    leaf.Reset({nullptr, 0, docs.back(), FillLeaf::Kind::Run}, nullptr, len);
    for (auto target = kPrev - 1; target <= docs.back(); ++target) {
      ExpectFind(leaf, docs, target);
    }
  }
}

void ExpectTest(MaskedLeaf& leaf, const std::vector<doc_id_t>& docs,
                doc_id_t target) {
  const bool member = std::binary_search(docs.begin(), docs.end(), target);
  doc_id_t next = irs::doc_limits::kInvalid;
  EXPECT_EQ(member, leaf.Test(kPacked, kPrev, target, next)) << target;
  EXPECT_LE(target, next) << target;
  EXPECT_LE(next, *std::lower_bound(docs.begin(), docs.end(), target))
    << target;
  if (member) {
    EXPECT_EQ(target, next);
    EXPECT_EQ(Rank(docs, target), leaf.Index()) << target;
  }
}

TEST(masked_leaf_test, bitset_and_run_leaves_test_every_target) {
  std::mt19937 rng{11};
  MaskedLeaf leaf;
  for (uint32_t words = 1; words <= irs::block_codec::kMaxBitsetWords;
       ++words) {
    for (const uint32_t len : {1U, 2U, 31U, 100U, kBlock}) {
      if (!Fits(words, len)) {
        continue;
      }
      const auto bitset = MakeBitsetLeaf(words, len, rng);
      const auto fill = bitset.Fill();
      leaf.Reset(fill, fill.bitset, len);
      for (auto target = kPrev - 1; target <= fill.max; ++target) {
        ExpectTest(leaf, bitset.docs, target);
      }
    }
  }
  for (const uint32_t len : {1U, 2U, 64U, kBlock}) {
    std::vector<doc_id_t> docs(len);
    std::iota(docs.begin(), docs.end(), kPrev + 1);
    leaf.Reset({nullptr, 0, docs.back(), FillLeaf::Kind::Run}, nullptr, len);
    for (auto target = kPrev - 1; target <= docs.back(); ++target) {
      ExpectTest(leaf, docs, target);
    }
  }
}

TEST(masked_leaf_test, run_leaves_match_batches) {
  constexpr uint32_t kBatch = 32;
  MaskedLeaf leaf;
  for (const uint32_t len : {1U, 2U, 63U, 64U, 65U, kBlock}) {
    std::vector<doc_id_t> docs(len);
    std::iota(docs.begin(), docs.end(), kPrev + 1);
    std::vector<doc_id_t> targets{kPrev - 1, kPrev};
    for (uint32_t i = 0; i < len && targets.size() != kBatch; i += 1 + i % 3) {
      targets.push_back(docs[i]);
    }
    const auto n = static_cast<uint32_t>(targets.size());
    uint32_t hits = 0;
    uint32_t index[kBatch];
    leaf.Reset({nullptr, 0, docs.back(), FillLeaf::Kind::Run}, nullptr, len);
    const auto doc =
      leaf.Match<kBatch>(kPacked, kPrev, targets.data(), 0, n, hits, index);
    for (uint32_t i = 0; i != n; ++i) {
      EXPECT_EQ(targets[i] > kPrev, ((hits >> i) & 1) != 0) << targets[i];
      EXPECT_EQ(Rank(docs, targets[i]), index[i]) << targets[i];
    }
    EXPECT_EQ(targets[n - 1], doc);
  }
}

TEST(masked_leaf_test, bitset_leaves_match_batches) {
  constexpr uint32_t kBatch = 32;
  std::mt19937 rng{7};
  MaskedLeaf leaf;
  for (uint32_t words = 1; words <= irs::block_codec::kMaxBitsetWords;
       ++words) {
    const auto len = std::min(kBlock, (words * kBits - kLead) / 2);
    const auto bitset = MakeBitsetLeaf(words, len, rng);
    const auto fill = bitset.Fill();
    std::vector<doc_id_t> targets(fill.max - kPrev);
    std::iota(targets.begin(), targets.end(), kPrev + 1);
    std::shuffle(targets.begin(), targets.end(), rng);
    targets.resize(std::min<size_t>(targets.size(), kBatch - 2));
    targets.push_back(kPrev - 1);
    targets.push_back(kPrev);
    std::sort(targets.begin(), targets.end());
    const auto n = static_cast<uint32_t>(targets.size());
    uint32_t hits = 0;
    uint32_t index[kBatch];
    leaf.Reset(fill, fill.bitset, len);
    const auto doc =
      leaf.Match<kBatch>(kPacked, kPrev, targets.data(), 0, n, hits, index);
    for (uint32_t i = 0; i != n; ++i) {
      const bool member =
        std::binary_search(bitset.docs.begin(), bitset.docs.end(), targets[i]);
      EXPECT_EQ(member, ((hits >> i) & 1) != 0) << targets[i];
      EXPECT_EQ(Rank(bitset.docs, targets[i]), index[i]) << targets[i];
    }
    EXPECT_EQ(
      *std::lower_bound(bitset.docs.begin(), bitset.docs.end(), targets[n - 1]),
      doc);
  }
}

TEST(masked_leaf_test, array_leaves_match_batches) {
  constexpr uint32_t kBatch = 32;
  std::mt19937 rng{5};
  MaskedLeaf leaf;
  const auto check = [&](const doc_id_t* block, uint32_t len,
                         std::vector<doc_id_t> targets, uint32_t middle) {
    const std::vector<doc_id_t> docs(block + kBlock - len, block + kBlock);
    const auto n = static_cast<uint32_t>(targets.size());
    targets.resize(kBatch, irs::doc_limits::kEOF);
    uint32_t hits = 0;
    uint32_t index[kBatch];
    leaf.Reset(
      {nullptr, 0, docs.back(),
       len == kBlock ? FillLeaf::Kind::DocsBlock : FillLeaf::Kind::DocsTail},
      nullptr, len);
    for (const auto& [first, end] :
         {std::pair{0U, middle}, std::pair{middle, n}}) {
      if (first == end) {
        continue;
      }
      const auto doc = leaf.Match<kBatch>(block, kPrev, targets.data(), first,
                                          end, hits, index);
      ASSERT_EQ(0, uint64_t{hits} >> end);
      ASSERT_LE(targets[end - 1], doc);
      ASSERT_EQ(Rank(docs, doc), leaf.Index());
      ASSERT_LE(leaf.Index(), Rank(docs, targets[end - 1] + 1));
    }
    for (uint32_t i = 0; i != kBatch; ++i) {
      const bool member =
        std::binary_search(docs.begin(), docs.end(), targets[i]);
      ASSERT_EQ(member, ((hits >> i) & 1) != 0) << targets[i];
      if (member) {
        ASSERT_EQ(Rank(docs, targets[i]), index[i]) << targets[i];
      }
    }
  };
  for (const uint32_t len : {1U, 2U, 31U, 100U, kBlock}) {
    for (const uint32_t gap : {1U, 5U, 300U}) {
      doc_id_t block[kBlock];
      auto last = kPrev;
      for (auto i = kBlock - len; i != kBlock; ++i) {
        last += 1 + rng() % gap;
        block[i] = last;
      }
      std::vector<doc_id_t> edges;
      for (auto i = kBlock - len; i != kBlock; ++i) {
        if (i % 16 == 0 || i % 16 == 15) {
          edges.push_back(block[i]);
        }
      }
      for (uint32_t middle = 0; middle != edges.size(); ++middle) {
        check(block, len, edges, middle);
      }
      for (uint32_t n = 1; n <= kBatch; ++n) {
        for (const uint32_t room : {2 * n, 40 * n, 5000 * n}) {
          const auto from = kPrev + rng() % (last - kPrev);
          const auto to = std::min<uint32_t>(last, from + room);
          std::vector<doc_id_t> targets{block[kBlock - 1 - rng() % len]};
          for (uint32_t i = 1; i != n; ++i) {
            targets.push_back(from + rng() % (to - from + 1));
          }
          std::sort(targets.begin(), targets.end());
          targets.erase(std::unique(targets.begin(), targets.end()),
                        targets.end());
          check(block, len, targets, 0);
          check(block, len, targets, targets.size() / 2);
        }
      }
    }
  }
}

}  // namespace
