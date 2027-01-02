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

#include <cstdint>
#include <random>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/search/lead/two_phase.hpp"
#include "iresearch/search/match/verified_batch.hpp"
#include "iresearch/search/probe/two_phase.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

bool Accepts(irs::doc_id_t doc) noexcept { return doc % 3 == 0; }

class Approx {
 public:
  explicit Approx(std::vector<irs::doc_id_t> docs) : _docs{std::move(docs)} {}

  irs::doc_id_t Next() {
    ++_pos;
    return Current();
  }

  irs::doc_id_t Seek(irs::doc_id_t target) {
    if (_pos < 0) {
      _pos = 0;
    }
    while (static_cast<size_t>(_pos) < _docs.size() && _docs[_pos] < target) {
      ++_pos;
    }
    return Current();
  }

 private:
  irs::doc_id_t Current() const {
    return static_cast<size_t>(_pos) < _docs.size() ? _docs[_pos]
                                                    : irs::doc_limits::kEOF;
  }

  std::vector<irs::doc_id_t> _docs;
  int64_t _pos = -1;
};

struct Verifier {
  void Check(std::span<const irs::doc_id_t> docs, auto& matched) {
    sizes.push_back(docs.size());
    for (size_t i = 0; i < docs.size(); ++i) {
      matched[i] = Accepts(docs[i]);
    }
  }

  std::vector<size_t> sizes;
};

struct BatchedSlots {
  explicit BatchedSlots(Approx docs) : approx{std::move(docs)} {}

  irs::doc_id_t Seek(irs::doc_id_t target) {
    return batch.Seek(approx, verifier, target);
  }
  irs::doc_id_t Next(irs::doc_id_t) { return batch.Next(approx, verifier); }
  bool Match(irs::doc_id_t doc) const { return batch.Match(doc); }

  Approx approx;
  Verifier verifier;
  irs::detail::VerifiedBatch<Verifier> batch;
};

struct PlainSlots {
  explicit PlainSlots(Approx docs) : approx{std::move(docs)} {}

  irs::doc_id_t Seek(irs::doc_id_t target) { return approx.Seek(target); }
  irs::doc_id_t Next(irs::doc_id_t) { return approx.Next(); }
  bool Match(irs::doc_id_t doc) const { return Accepts(doc); }

  Approx approx;
};

std::vector<irs::doc_id_t> Candidates(std::mt19937_64& rng, size_t count) {
  std::vector<irs::doc_id_t> docs;
  irs::doc_id_t doc = irs::doc_limits::kMin;
  for (size_t i = 0; i < count; ++i) {
    doc += 1 + static_cast<irs::doc_id_t>(rng() % 9);
    docs.push_back(doc);
  }
  return docs;
}

TEST(VerifiedBatchTest, NextReturnsWhatOneByOneChecksReturn) {
  std::mt19937_64 rng{11};
  const auto docs = Candidates(rng, 5000);
  irs::lead::TwoPhaseDocs<BatchedSlots> batched{Approx{docs}};
  irs::lead::TwoPhaseDocs<PlainSlots> plain{Approx{docs}};
  for (;;) {
    const auto want = plain.Next();
    ASSERT_EQ(want, batched.Next());
    if (irs::doc_limits::eof(want)) {
      break;
    }
  }
}

TEST(VerifiedBatchTest, SeeksAndNextsReturnWhatOneByOneChecksReturn) {
  std::mt19937_64 rng{17};
  for (int round = 0; round < 50; ++round) {
    const auto docs = Candidates(rng, 2000);
    irs::lead::TwoPhaseDocs<BatchedSlots> batched{Approx{docs}};
    irs::lead::TwoPhaseDocs<PlainSlots> plain{Approx{docs}};
    irs::doc_id_t target = irs::doc_limits::kMin;
    for (;;) {
      irs::doc_id_t want;
      irs::doc_id_t got;
      if (rng() % 3 == 0) {
        target += static_cast<irs::doc_id_t>(rng() % 400);
        want = plain.Seek(target);
        got = batched.Seek(target);
      } else {
        want = plain.Next();
        got = batched.Next();
      }
      ASSERT_EQ(want, got);
      if (irs::doc_limits::eof(want)) {
        break;
      }
      target = std::max(target, want);
    }
  }
}

TEST(VerifiedBatchTest, NextGrowsTheBatchAndFarSeeksShrinkIt) {
  std::vector<irs::doc_id_t> docs;
  for (irs::doc_id_t doc = 1; doc <= 100000; ++doc) {
    docs.push_back(doc);
  }
  BatchedSlots slots{Approx{docs}};
  for (int i = 0; i < 1000; ++i) {
    ASSERT_FALSE(irs::doc_limits::eof(slots.Next(0)));
  }
  EXPECT_EQ(irs::detail::kMostVerified, slots.verifier.sizes.back());

  irs::doc_id_t target = 2000;
  for (int i = 0; i < 10; ++i) {
    target += 5000;
    ASSERT_EQ(target, slots.Seek(target));
  }
  EXPECT_EQ(1u, slots.verifier.sizes.back());
}

class ApproxProbe {
 public:
  explicit ApproxProbe(std::vector<irs::doc_id_t> docs, bool is_exact)
    : _docs{std::move(docs)}, _is_exact{is_exact} {}

  irs::doc_id_t Probe(irs::doc_id_t target) {
    EXPECT_LE(_asked, target);
    _asked = target;
    const auto found = absl::c_lower_bound(_docs, target);
    if (found == _docs.end()) {
      return irs::doc_limits::kEOF;
    }
    return _is_exact || *found == target ? *found : target + 1;
  }

 private:
  std::vector<irs::doc_id_t> _docs;
  irs::doc_id_t _asked = irs::doc_limits::kMin;
  bool _is_exact;
};

struct ProbedSlots {
  ProbedSlots(std::vector<irs::doc_id_t> docs, bool is_exact)
    : approx{std::move(docs), is_exact} {}

  irs::doc_id_t Probe(irs::doc_id_t target) {
    return batch.Probe(approx, target);
  }
  bool Match(irs::doc_id_t doc) { return batch.Match(approx, verifier, doc); }

  ApproxProbe approx;
  Verifier verifier;
  irs::detail::ProbedBatch<Verifier> batch;
};

TEST(ProbedBatchTest, AnswersAsIfEachDocWereCheckedAlone) {
  std::mt19937 rng{7};
  for (const size_t count : {0, 1, 2, 130, 3000}) {
    for (const int gap : {1, 3, 40}) {
      for (const bool is_exact : {true, false}) {
        SCOPED_TRACE(testing::Message() << count << " docs, every " << gap);
        std::vector<irs::doc_id_t> docs;
        irs::doc_id_t doc = irs::doc_limits::kMin;
        for (size_t i = 0; i != count; ++i) {
          doc += 1 + static_cast<irs::doc_id_t>(rng() % gap);
          docs.push_back(doc);
        }
        irs::probe::TwoPhaseDocs<ProbedSlots> probe{docs, is_exact};
        const auto last = doc + 100;
        for (irs::doc_id_t target = irs::doc_limits::kMin; target < last;
             target += 1 + static_cast<irs::doc_id_t>(
                             rng() % (target % 1000 < 500 ? 2 : 90))) {
          const bool is_found =
            absl::c_binary_search(docs, target) && Accepts(target);
          const auto found = probe.Probe(target);
          ASSERT_EQ(is_found, found == target) << target;
          ASSERT_LE(target, found);
          const auto next = absl::c_find_if(docs, [&](irs::doc_id_t candidate) {
            return candidate >= target && Accepts(candidate);
          });
          ASSERT_LE(found, next == docs.end() ? irs::doc_limits::kEOF : *next);
        }
      }
    }
  }
}

TEST(ProbedBatchTest, ChecksAheadOnlyWhileItIsAsked) {
  std::vector<irs::doc_id_t> docs;
  for (irs::doc_id_t doc = 1; doc <= 100000; ++doc) {
    docs.push_back(doc);
  }
  ProbedSlots slots{docs, true};
  const auto ask = [&](irs::doc_id_t doc) {
    ASSERT_EQ(doc, slots.Probe(doc));
    ASSERT_EQ(Accepts(doc), slots.Match(doc));
  };
  for (irs::doc_id_t doc = 1; doc != 1000; ++doc) {
    ask(doc);
  }
  EXPECT_EQ(irs::detail::kMostVerified, slots.verifier.sizes.back());

  slots.verifier.sizes.clear();
  for (irs::doc_id_t doc = 5000; doc != 15000; doc += 1000) {
    ask(doc);
  }
  EXPECT_EQ(10, slots.verifier.sizes.size());
  EXPECT_EQ(1, slots.verifier.sizes.back());
}

}  // namespace
