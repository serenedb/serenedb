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
#include <iterator>
#include <memory>
#include <numeric>
#include <random>
#include <vector>

#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/probe/leaves.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::doc_id_t;
using irs::score_t;
using irs::ScoreFunction;
using irs::ScoreMergeType;
using irs::probe::Erased;

struct Clause {
  std::vector<doc_id_t> docs;
  score_t score;
};

class ClauseNode : public irs::probe::Node {
 public:
  ClauseNode(const Clause& clause, doc_id_t slack, uint32_t& asked)
    : _clause{clause}, _slack{slack}, _asked{asked} {}

  doc_id_t Probe(doc_id_t target) final {
    EXPECT_LE(_last, target);
    _last = target;
    ++_asked;
    const auto next = absl::c_lower_bound(_clause.docs, target);
    if (next == _clause.docs.end()) {
      return irs::doc_limits::kEOF;
    }
    return *next == target ? target : std::min(*next, target + _slack);
  }

  void FetchScoreArgs(uint32_t) final {
    EXPECT_TRUE(absl::c_binary_search(_clause.docs, _last));
  }

  ScoreFunction PrepareScore() final {
    return ScoreFunction::Constant(_clause.score);
  }

 private:
  const Clause& _clause;
  doc_id_t _slack;
  uint32_t& _asked;
  doc_id_t _last = irs::doc_limits::kInvalid;
};

struct Clauses {
  Clauses(std::mt19937& rng, size_t size, doc_id_t range) : asked(size) {
    std::vector<doc_id_t> all(range);
    std::iota(all.begin(), all.end(), irs::doc_limits::kMin);
    for (size_t i = 0; i != size; ++i) {
      auto& clause = clauses.emplace_back();
      const auto len = range >> std::uniform_int_distribution{0, 10}(rng);
      std::sample(all.begin(), all.end(), std::back_inserter(clause.docs), len,
                  rng);
      clause.score = static_cast<score_t>(1 + i % 7);
    }
    slack = std::uniform_int_distribution<doc_id_t>{1, 100}(rng);
  }

  auto Init() {
    return [this](Erased& leaf, size_t i) {
      leaf = Erased{std::make_unique<ClauseNode>(clauses[i], slack, asked[i])};
    };
  }

  uint32_t Matches(doc_id_t doc) const {
    return static_cast<uint32_t>(absl::c_count_if(
      clauses,
      [&](const Clause& c) { return absl::c_binary_search(c.docs, doc); }));
  }

  score_t Score(doc_id_t doc) const {
    score_t sum = 0;
    for (const auto& clause : clauses) {
      if (absl::c_binary_search(clause.docs, doc)) {
        sum += clause.score;
      }
    }
    return sum;
  }

  std::vector<Clause> clauses;
  std::vector<uint32_t> asked;
  doc_id_t slack;
};

template<typename Leaves>
void CheckDecides(Leaves& leaves, const Clauses& clauses, uint32_t min_match,
                  doc_id_t range, doc_id_t step) {
  constexpr bool kScored = requires { leaves.FetchScoreArgs(0); };
  ScoreFunction score;
  if constexpr (kScored) {
    score = leaves.PrepareScore(ScoreMergeType::Sum, score_t{0});
  }
  for (doc_id_t doc = 0; doc < range;) {
    const auto next = leaves.Probe(doc);
    if (clauses.Matches(doc) >= min_match) {
      ASSERT_EQ(doc, next);
      if constexpr (kScored) {
        leaves.FetchScoreArgs(0);
        ASSERT_EQ(clauses.Score(doc), score.Score());
      }
      doc += step;
      continue;
    }
    ASSERT_LT(doc, next);
    for (auto skipped = doc; skipped < std::min(next, range); ++skipped) {
      ASSERT_GT(min_match, clauses.Matches(skipped));
    }
    doc = next;
  }
}

template<typename Check>
void ForEachCase(Check&& check) {
  std::mt19937 rng{20261223};
  for (const size_t size : {1, 2, 3, 7, 8, 9, 16, 17, 33, 64, 200}) {
    for (const doc_id_t range : {1, 64, 1000}) {
      for (const doc_id_t step : {1, 3, 40}) {
        SCOPED_TRACE(testing::Message{} << "size " << size << " range " << range
                                        << " step " << step);
        Clauses clauses{rng, size, range};
        check(clauses, size, range, step);
      }
    }
  }
}

}  // namespace

TEST(ProbeLeavesTest, or_matches_what_any_clause_matches) {
  ForEachCase([](Clauses& clauses, size_t size, doc_id_t range, doc_id_t step) {
    const auto check = [&]<size_t N, bool Remembers> {
      irs::probe::OrLeaves<Erased, N, true, Remembers> scored{size,
                                                              clauses.Init()};
      CheckDecides(scored, clauses, 1, range, step);
      irs::probe::OrLeaves<Erased, N, false, Remembers> leaves{size,
                                                               clauses.Init()};
      CheckDecides(leaves, clauses, 1, range, step);
    };
    check.template operator()<0, false>();
    if (size > irs::probe::kFewLeaves) {
      check.template operator()<0, true>();
    }
    if (size == 2) {
      check.template operator()<2, false>();
    }
  });
}

TEST(ProbeLeavesTest, threshold_matches_what_enough_clauses_match) {
  ForEachCase([](Clauses& clauses, size_t size, doc_id_t range, doc_id_t step) {
    if (size == 1) {
      return;
    }
    const auto all = static_cast<uint32_t>(size);
    for (const uint32_t min_match : {2U, all / 2 + 1, all}) {
      irs::probe::ThresholdLeaves<Erased, 0, true> scored{size, clauses.Init(),
                                                          min_match};
      CheckDecides(scored, clauses, min_match, range, step);
      irs::probe::ThresholdLeaves<Erased> leaves{size, clauses.Init(),
                                                 min_match};
      CheckDecides(leaves, clauses, min_match, range, step);
    }
  });
}

TEST(ProbeLeavesTest, boost_adds_every_matching_clause) {
  ForEachCase([](Clauses& clauses, size_t size, doc_id_t range, doc_id_t step) {
    const auto check = [&]<size_t N, bool Remembers> {
      irs::probe::BoostLeaves<Erased, N, Remembers> leaves{size,
                                                           clauses.Init()};
      auto score = leaves.PrepareScore(ScoreMergeType::Sum);
      for (doc_id_t doc = 0; doc < range; doc += step) {
        ASSERT_EQ(doc, leaves.Probe(doc));
        leaves.FetchScoreArgs(0);
        ASSERT_EQ(clauses.Score(doc), score.Score());
      }
    };
    check.template operator()<0, true>();
    check.template operator()<0, false>();
    if (size == 1) {
      check.template operator()<1, false>();
    }
  });
}

TEST(ProbeLeavesTest, next_docs_report_matches_until_one_stops) {
  ForEachCase([](Clauses& clauses, size_t size, doc_id_t range, doc_id_t step) {
    if (size <= irs::probe::kFewLeaves) {
      return;
    }
    irs::containers::Fixed<Erased> leaves{size, clauses.Init()};
    irs::probe::NextDocs next{size};
    for (doc_id_t doc = 0; doc < range; doc += step) {
      std::vector<size_t> found;
      const auto at = next.Find(leaves, 0, doc, [&](size_t i) {
        found.push_back(i);
        return i % 3 == 2;
      });
      std::vector<size_t> expected;
      bool stops = false;
      for (size_t i = 0; i != size && !stops; ++i) {
        if (absl::c_binary_search(clauses.clauses[i].docs, doc)) {
          expected.push_back(i);
          stops = i % 3 == 2;
        }
      }
      ASSERT_EQ(expected, found);
      ASSERT_EQ(!expected.empty(), at == doc);
    }
  });
}

TEST(ProbeLeavesTest, asks_a_clause_only_where_it_can_match) {
  constexpr doc_id_t kRange = 1000;
  std::mt19937 rng{7};
  for (const size_t size : {2, 8, 16, 100}) {
    Clauses clauses{rng, size, kRange};
    for (auto& clause : clauses.clauses) {
      std::erase(clause.docs, 0);
    }
    clauses.clauses.back().docs.clear();
    clauses.slack = kRange;
    const auto check = [&](auto&& ask) {
      absl::c_fill(clauses.asked, 0);
      for (doc_id_t doc = 0; doc != kRange; ++doc) {
        ask(doc);
      }
      for (size_t i = 0; i != size; ++i) {
        EXPECT_GE(2 * clauses.clauses[i].docs.size() + 2, clauses.asked[i]);
      }
    };
    if (size > irs::probe::kFewLeaves) {
      irs::probe::OrLeaves<Erased, 0, false, true> any{size, clauses.Init()};
      check([&](doc_id_t doc) { any.Probe(doc); });
    }
    irs::probe::BoostLeaves<Erased, 0, true> boost{size, clauses.Init()};
    check([&](doc_id_t doc) {
      boost.Probe(doc);
      boost.FetchScoreArgs(0);
    });
  }
}

TEST(ProbeLeavesTest, asks_every_clause_where_even_the_last_can_match) {
  constexpr doc_id_t kRange = 100;
  std::mt19937 rng{7};
  for (const size_t size : {9, 17, 40}) {
    for (const size_t rare : {size_t{0}, size - 1}) {
      SCOPED_TRACE(testing::Message{} << "size " << size << " rare " << rare);
      Clauses clauses{rng, size, kRange};
      clauses.slack = kRange;
      for (size_t i = 0; i != size; ++i) {
        auto& docs = clauses.clauses[i].docs;
        docs.clear();
        for (doc_id_t doc = 0; doc != kRange; ++doc) {
          if (i == rare ? doc % 40 == 0
                        : (static_cast<size_t>(doc) + i) % 10 != 0) {
            docs.push_back(doc);
          }
        }
      }
      const auto check = [&](auto&& run) {
        absl::c_fill(clauses.asked, 0);
        run();
        if (rare == 0) {
          EXPECT_EQ(kRange, clauses.asked[rare]);
        } else {
          EXPECT_GE(2 * clauses.clauses[rare].docs.size() + 1,
                    clauses.asked[rare]);
        }
      };
      check([&] {
        irs::probe::OrLeaves<Erased, 0, true, true> scored{size,
                                                           clauses.Init()};
        CheckDecides(scored, clauses, 1, kRange, 1);
      });
      check([&] {
        irs::probe::OrLeaves<Erased, 0, false, true> any{size, clauses.Init()};
        CheckDecides(any, clauses, 1, kRange, 1);
      });
      check([&] {
        irs::probe::BoostLeaves<Erased, 0, true> boost{size, clauses.Init()};
        auto score = boost.PrepareScore(ScoreMergeType::Sum);
        for (doc_id_t doc = 0; doc != kRange; ++doc) {
          ASSERT_EQ(doc, boost.Probe(doc));
          boost.FetchScoreArgs(0);
          ASSERT_EQ(clauses.Score(doc), score.Score());
        }
      });
    }
  }
}

TEST(ProbeLeavesTest, nothing_matches_after_the_last_document) {
  std::mt19937 rng{7};
  for (const size_t size : {2, 9, 17, 100}) {
    Clauses clauses{rng, size, 64};
    irs::probe::OrLeaves<Erased> leaves{size, clauses.Init()};
    EXPECT_TRUE(irs::doc_limits::eof(leaves.Probe(irs::doc_limits::kEOF)));
    if (size > irs::probe::kFewLeaves) {
      irs::probe::OrLeaves<Erased, 0, false, true> many{size, clauses.Init()};
      EXPECT_TRUE(irs::doc_limits::eof(many.Probe(irs::doc_limits::kEOF)));
    }
  }
}
