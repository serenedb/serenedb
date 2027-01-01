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

#include <absl/strings/str_cat.h>
#include <re2/re2.h>
#include <simdutf.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <iterator>
#include <limits>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/search/filters/automaton.hpp"
#include "iresearch/search/filters/split_walk.hpp"
#include "iresearch/search/filters/wildcard.hpp"
#include "iresearch/search/scorers/collectors.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/search/terms/acceptor.hpp"
#include "iresearch/search/terms/pattern_cache.hpp"
#include "iresearch/utils/automaton/conjunction_acceptor.hpp"
#include "iresearch/utils/automaton/levenshtein_acceptor.hpp"
#include "iresearch/utils/automaton/levenshtein_description.hpp"
#include "iresearch/utils/automaton/regexp_acceptor.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/icu/utf8_count.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "tests/iresearch/formats/empty_term_reader.hpp"
#include "tests/iresearch/index/index_test.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/utils/automaton/edit_distance.hpp"

using namespace std::literals;

using WholeConjunction = irs::FuzzyConjunctionOf<
  irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>;
using PrefixConjunction = irs::FuzzyConjunctionOf<
  irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character>>;

class AcceptorWalkIndexTestCase : public tests::IndexTestBase {
 protected:
  static const irs::TermReader* StringsOf(const irs::SegmentView& segment,
                                          irs::field_id id) {
    return segment.Field(id, irs::StringLayout::kStrings);
  }

  template<typename Acceptor>
  static std::vector<std::pair<irs::bstring, irs::byte_type>> BruteForce(
    const Acceptor& acceptor, const irs::TermReader& field) {
    std::vector<std::pair<irs::bstring, irs::byte_type>> accepted;
    auto terms = field.iterator();
    EXPECT_NE(nullptr, terms);
    while (terms->next()) {
      const auto term = terms->value();
      if constexpr (Acceptor::kMayBeUnknown) {
        typename Acceptor::PayloadType payload{};
        bool matches = false;
        if constexpr (Acceptor::kHasPayload) {
          matches = acceptor.Matches(term, payload);
        } else {
          matches = acceptor.Matches(term);
        }
        if (matches) {
          accepted.emplace_back(term, payload);
        }
        continue;
      }
      auto state = acceptor.Start();
      bool alive = true;
      for (const auto label : term) {
        state = acceptor.Step(state, label);
        if (!Acceptor::Alive(state)) {
          alive = false;
          break;
        }
      }
      if (!alive) {
        continue;
      }
      typename Acceptor::PayloadType payload{};
      if (acceptor.Accept(state, payload)) {
        accepted.emplace_back(term, payload);
      }
    }
    return accepted;
  }

  static void AssertSameWalk(
    const std::vector<std::pair<irs::bstring, irs::byte_type>>& expected,
    irs::SeekTermIterator& walk, bool expect_payload) {
    const auto* payload = irs::get<irs::PayAttr>(walk);
    if (expect_payload) {
      ASSERT_NE(nullptr, payload);
    }
    for (const auto& [term, distance] : expected) {
      SCOPED_TRACE(testing::Message("Expected term: '")
                   << irs::ViewCast<char>(irs::bytes_view{term}) << "'");
      ASSERT_TRUE(walk.next());
      ASSERT_EQ(irs::bytes_view{term}, walk.value());
      if (expect_payload) {
        ASSERT_EQ(1, payload->value.size());
        ASSERT_EQ(distance, payload->value[0]);
      }
    }
    ASSERT_FALSE(walk.next());
  }

  template<typename MakeWalk>
  void AssertSameParts(const MakeWalk& make_walk) {
    struct Match {
      irs::bstring term;
      irs::bstring payload;
      uint32_t docs;

      bool operator==(const Match&) const = default;
    };
    const auto collect = [](irs::SeekTermIterator& walk,
                            std::vector<Match>& matches) {
      const auto* payload = irs::get<irs::PayAttr>(walk);
      while (walk.next()) {
        matches.push_back({
          .term = irs::bstring{walk.value()},
          .payload = irs::bstring{payload ? payload->value : irs::bytes_view{}},
          .docs = walk.cookie().docs_count,
        });
      }
    };
    std::vector<Match> whole;
    collect(*make_walk({}), whole);
    constexpr uint32_t kRefusals = 10;
    constexpr std::array<uint32_t, 3> kParts{1, 2, 7};
    auto refusals = _splits % kRefusals;
    const auto parts = kParts[_splits / kRefusals % kParts.size()];
    const auto ask_loads = 1 + _splits % 3;
    ++_splits;
    SCOPED_TRACE(testing::Message("Refusals: ")
                 << refusals << ", parts: " << parts
                 << ", loads per question: " << ask_loads);
    bool split = false;
    irs::TermBlocks rest;
    const auto budget = [&](uint32_t passed, irs::TermBlocks left) {
      EXPECT_FALSE(split);
      EXPECT_NE(0, passed);
      EXPECT_LT(left.begin, left.end);
      split = refusals == 0;
      refusals -= !split;
      rest = left;
      return split ? 0 : ask_loads;
    };
    std::vector<Match> matches;
    collect(*make_walk({.budget = budget}), matches);
    for (uint32_t i = 0; split && i != parts; ++i) {
      collect(*make_walk({.blocks = rest.Part(i, parts)}), matches);
    }
    ASSERT_EQ(whole.size(), matches.size());
    ASSERT_TRUE(whole == matches);
  }

  template<typename Acceptor>
  void AssertWalk(std::span<const irs::SegmentView> reader,
                  const Acceptor& acceptor, bool expect_payload) {
    for (auto& segment : reader) {
      for (auto field_id : segment.FieldIds()) {
        const auto* field = StringsOf(segment, field_id);
        if (!field) {
          continue;
        }
        SCOPED_TRACE(testing::Message("Field: ") << field_id);

        const auto expected = BruteForce(acceptor, *field);
        auto walk = field->iterator(acceptor);
        ASSERT_NE(nullptr, walk);
        AssertSameWalk(expected, *walk, expect_payload);
        AssertSameParts([&](const irs::TermWalk& part) {
          return field->iterator(acceptor, part);
        });
      }
    }
  }

  template<typename Acceptor>
  void AssertSourceMatchesWalk(std::span<const irs::SegmentView> reader,
                               const Acceptor& acceptor,
                               const irs::TermAcceptorSource& source) {
    const auto predicate = source.Predicate();
    ASSERT_NE(nullptr, predicate);
    for (auto& segment : reader) {
      for (auto field_id : segment.FieldIds()) {
        const auto* field = StringsOf(segment, field_id);
        if (!field) {
          continue;
        }
        SCOPED_TRACE(testing::Message("Field: ") << field_id);
        std::vector<irs::bstring> walked;
        for (auto it = field->iterator(acceptor); it->next();) {
          walked.emplace_back(it->value());
        }
        std::vector<irs::bstring> sourced;
        for (auto it = source.Iterator(*field); it->next();) {
          sourced.emplace_back(it->value());
        }
        EXPECT_EQ(walked, sourced);
        AssertSameParts([&](const irs::TermWalk& part) {
          return source.Iterator(*field, part);
        });
        auto walk = field->iterator(acceptor);
        auto seek = source.Iterator(*field);
        for (auto it = field->iterator(); it->next();) {
          const auto term = it->value();
          EXPECT_EQ(acceptor.Matches(term), predicate->Accepts(term));
          const auto expected = walk->seek_ge(term);
          EXPECT_EQ(expected, seek->seek_ge(term));
          if (expected != irs::SeekResult::End) {
            EXPECT_EQ(walk->value(), seek->value());
          }
        }
      }
    }
  }

  void AddEuroparl() {
    tests::EuroparlDocTemplate doc;
    tests::DelimDocGenerator gen(resource("europarl.subset.txt"), doc);
    add_segment(gen);
  }

  static constexpr irs::field_id kTermFieldId = 42;

  class TermListGenerator final : public tests::DocGeneratorBase {
   public:
    explicit TermListGenerator(std::span<const std::string_view> terms) noexcept
      : _terms{terms} {}

    const tests::Document* next() final {
      if (_next == _terms.size()) {
        return nullptr;
      }
      _doc.clear();
      auto field =
        std::make_shared<tests::StringField>("term", _terms[_next++]);
      field->id = kTermFieldId;
      _doc.insert(field);
      return &_doc;
    }

    void reset() final { _next = 0; }

   private:
    std::span<const std::string_view> _terms;
    tests::Document _doc;
    size_t _next{0};
  };

  void AddTerms(std::span<const std::string_view> terms) {
    TermListGenerator gen{terms};
    add_segment(gen);
  }

  void AssertRe2Perl(size_t part, size_t parts);

  static std::shared_ptr<const irs::RegexpAcceptor> CompilePattern(
    const irs::RegexpAcceptor::Part& part) {
    using Kind = irs::RegexpAcceptor::PartKind;
    switch (part.kind) {
      case Kind::Term:
      case Kind::Prefix:
        return nullptr;
      case Kind::Wildcard:
        return std::make_shared<const irs::RegexpAcceptor>(
          irs::RegexpAcceptor::WildcardTag{}, part.pattern);
      case Kind::Perl:
        return std::make_shared<const irs::RegexpAcceptor>(part.pattern);
      case Kind::PosixEre:
        return std::make_shared<const irs::RegexpAcceptor>(
          part.pattern, irs::RegexpSyntax::PosixEre);
      case Kind::WildcardBytes:
      case Kind::PerlBytes:
      case Kind::PosixEreBytes:
        return std::make_shared<const irs::RegexpAcceptor>(std::span{&part, 1});
    }
    SDB_UNREACHABLE();
  }

  void AssertEditDistanceOracle(std::span<const irs::SegmentView> reader,
                                const irs::ParametricDescription& description,
                                std::string_view target) {
    AssertEditDistanceOracle(reader, description, false, {}, target);
  }

  void AssertEditDistanceOracle(std::span<const irs::SegmentView> reader,
                                const irs::ParametricDescription& description,
                                bool transpositions, std::string_view prefix,
                                std::string_view target) {
    const auto fuzzy = std::make_shared<
      const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
      description, irs::ViewCast<irs::byte_type>(prefix),
      irs::ViewCast<irs::byte_type>(target));
    AssertEditDistanceWalk(reader, *fuzzy, description, transpositions, prefix,
                           target);
    const auto dfa = WholeConjunction::Make(fuzzy);
    ASSERT_NE(nullptr, dfa);
    AssertEditDistanceWalk(reader, *dfa, description, transpositions, prefix,
                           target);
    for (const size_t max_mem : {size_t{16384}, size_t{0}}) {
      SCOPED_TRACE(testing::Message("Budget: ") << max_mem);
      const WholeConjunction budgeted{{}, fuzzy, max_mem};
      AssertEditDistanceWalk(reader, budgeted, description, transpositions,
                             prefix, target);
    }
  }

  template<typename Acceptor>
  void AssertEditDistanceWalk(std::span<const irs::SegmentView> reader,
                              const Acceptor& acceptor,
                              const irs::ParametricDescription& description,
                              bool transpositions, std::string_view prefix,
                              std::string_view target) {
    const auto target_bytes = irs::ViewCast<irs::byte_type>(target);
    const auto prefix_bytes = irs::ViewCast<irs::byte_type>(prefix);
    std::u32string target_chars;
    irs::utf8_utils::ToUTF32<false>(target_bytes,
                                    std::back_inserter(target_chars));

    for (auto& segment : reader) {
      for (auto field_id : segment.FieldIds()) {
        const auto* field = StringsOf(segment, field_id);
        if (!field) {
          continue;
        }
        SCOPED_TRACE(testing::Message("Field: ") << field_id);

        auto expected_terms = field->iterator();
        ASSERT_NE(nullptr, expected_terms);
        auto actual_terms = field->iterator(acceptor);
        ASSERT_NE(nullptr, actual_terms);

        while (expected_terms->next()) {
          const auto expected_term = expected_terms->value();
          if (!expected_term.starts_with(prefix_bytes)) {
            continue;
          }

          std::u32string expected_chars;
          if (!irs::utf8_utils::ToUTF32<true>(
                expected_term.substr(prefix_bytes.size()),
                std::back_inserter(expected_chars))) {
            continue;
          }
          const auto edit_distance = tests::ReferenceFuzzyDistance(
            expected_chars, target_chars, transpositions);
          if (edit_distance > description.max_distance()) {
            continue;
          }
          if (!simdutf::validate_utf8(
                reinterpret_cast<const char*>(expected_term.data()),
                expected_term.size())) {
            continue;
          }

          SCOPED_TRACE(testing::Message("Expected term: '")
                       << irs::ViewCast<char>(expected_term) << "'");
          ASSERT_TRUE(actual_terms->next());
          ASSERT_EQ(expected_term, actual_terms->value());
          const auto* payload = irs::get<irs::PayAttr>(*actual_terms);
          ASSERT_NE(nullptr, payload);
          ASSERT_EQ(1, payload->value.size());
          ASSERT_EQ(edit_distance, payload->value[0]);
        }
        ASSERT_FALSE(actual_terms->next());
      }
    }
  }

  static bool IsUtf8(irs::bytes_view term) {
    return simdutf::validate_utf8(reinterpret_cast<const char*>(term.data()),
                                  term.size());
  }

  static size_t PrefixDistance(irs::bytes_view term, std::u32string_view target,
                               bool transpositions) {
    auto valid = term.size();
    while (!IsUtf8(term.substr(0, valid))) {
      --valid;
    }
    std::u32string chars;
    irs::utf8_utils::ToUTF32<false>(term.substr(0, valid),
                                    std::back_inserter(chars));
    return tests::ReferenceFuzzyDistance(chars, target, transpositions, true);
  }

  void AssertPrefixDistanceOracle(std::span<const irs::SegmentView> reader,
                                  const irs::ParametricDescription& description,
                                  bool transpositions, std::string_view prefix,
                                  std::string_view target, bool check_source) {
    const auto fuzzy = std::make_shared<
      const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
      description, irs::ViewCast<irs::byte_type>(prefix),
      irs::ViewCast<irs::byte_type>(target));
    const auto acceptor = std::make_shared<
      const irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character>>(
      fuzzy);
    const auto dfa = PrefixConjunction::Make(acceptor);
    ASSERT_NE(nullptr, dfa);
    const PrefixConjunction small{{}, acceptor, 16384};
    const PrefixConjunction none{{}, acceptor, 0};
    const auto prefix_bytes = irs::ViewCast<irs::byte_type>(prefix);
    std::u32string target_chars;
    irs::utf8_utils::ToUTF32<false>(irs::ViewCast<irs::byte_type>(target),
                                    std::back_inserter(target_chars));

    for (auto& segment : reader) {
      for (auto field_id : segment.FieldIds()) {
        const auto* field = StringsOf(segment, field_id);
        if (!field) {
          continue;
        }
        SCOPED_TRACE(testing::Message("Field: ") << field_id);

        std::vector<std::pair<irs::bstring, irs::byte_type>> expected;
        for (auto terms = field->iterator(); terms->next();) {
          const auto term = terms->value();
          if (!term.starts_with(prefix_bytes)) {
            continue;
          }
          const auto distance = PrefixDistance(term.substr(prefix_bytes.size()),
                                               target_chars, transpositions);
          if (distance <= description.max_distance()) {
            expected.emplace_back(term, static_cast<irs::byte_type>(distance));
          }
        }
        const auto check = [&](const auto& a) {
          for (const auto& [term, distance] : expected) {
            irs::byte_type payload{};
            EXPECT_TRUE(a.Matches(term, payload));
            EXPECT_EQ(distance, payload);
          }
          auto walk = field->iterator(a);
          ASSERT_NE(nullptr, walk);
          AssertSameWalk(expected, *walk, true);
        };
        check(*acceptor);
        check(*dfa);
        check(small);
        check(none);
      }
    }
    if (check_source) {
      const auto source = irs::MakeFuzzySource(fuzzy, true);
      ASSERT_NE(nullptr, source);
      AssertSourceMatchesWalk(reader, *acceptor, *source);
    }
  }

  template<irs::TextUnit kUnit, typename Oracle>
  void AssertFuzzyOracle(std::span<const irs::SegmentView> reader,
                         const irs::ParametricDescription& description,
                         std::string_view target, bool starts_with,
                         Oracle&& oracle) {
    using Fuzzy = irs::BasicLevenshteinAcceptor<kUnit>;
    using Prefix = irs::BasicLevenshteinPrefixAcceptor<kUnit>;
    const auto fuzzy = std::make_shared<const Fuzzy>(
      description, irs::kEmptyStringView<irs::byte_type>,
      irs::ViewCast<irs::byte_type>(target));
    for (auto& segment : reader) {
      for (auto field_id : segment.FieldIds()) {
        const auto* field = StringsOf(segment, field_id);
        if (!field) {
          continue;
        }
        std::vector<std::pair<irs::bstring, irs::byte_type>> expected;
        for (auto terms = field->iterator(); terms->next();) {
          const auto distance = oracle(terms->value());
          if (distance <= description.max_distance()) {
            expected.emplace_back(terms->value(),
                                  static_cast<irs::byte_type>(distance));
          }
        }
        const auto check = [&](const auto& a) {
          for (const auto& [term, distance] : expected) {
            irs::byte_type payload{};
            EXPECT_TRUE(a.Matches(term, payload));
            EXPECT_EQ(distance, payload);
          }
          auto walk = field->iterator(a);
          ASSERT_NE(nullptr, walk);
          AssertSameWalk(expected, *walk, true);
        };
        if (starts_with) {
          const auto acceptor = std::make_shared<const Prefix>(fuzzy);
          check(*acceptor);
          const auto dfa = irs::FuzzyConjunctionOf<Prefix>::Make(acceptor);
          ASSERT_NE(nullptr, dfa);
          check(*dfa);
          const irs::FuzzyConjunctionOf<Prefix> small{{}, acceptor, 16384};
          check(small);
          const irs::FuzzyConjunctionOf<Prefix> none{{}, acceptor, 0};
          check(none);
        } else {
          check(*fuzzy);
          const auto dfa = irs::FuzzyConjunctionOf<Fuzzy>::Make(fuzzy);
          ASSERT_NE(nullptr, dfa);
          check(*dfa);
          const irs::FuzzyConjunctionOf<Fuzzy> small{{}, fuzzy, 16384};
          check(small);
          const irs::FuzzyConjunctionOf<Fuzzy> none{{}, fuzzy, 0};
          check(none);
        }
      }
    }
  }

  static std::string LikeRegex(std::string_view pattern) {
    static constexpr std::string_view kMeta = "\\[](){}.*+?|^$";
    std::string regex = "\\A";
    bool escaped = false;
    for (const auto c : pattern) {
      if (escaped) {
        escaped = false;
      } else if (c == '\\') {
        escaped = true;
        continue;
      } else if (c == '%') {
        regex += ".*";
        continue;
      } else if (c == '_') {
        regex += '.';
        continue;
      }
      if (kMeta.find(c) != std::string_view::npos) {
        regex += '\\';
      }
      regex += c;
    }
    regex += "\\z";
    return regex;
  }

  template<typename Acceptor, typename Covers, typename Oracle>
  void AssertOracle(std::span<const irs::SegmentView> reader,
                    const Acceptor& acceptor, Covers&& covers,
                    Oracle&& oracle) {
    for (auto& segment : reader) {
      for (auto field_id : segment.FieldIds()) {
        const auto* field = StringsOf(segment, field_id);
        if (!field) {
          continue;
        }
        SCOPED_TRACE(testing::Message("Field: ") << field_id);

        std::vector<irs::bstring> expected;
        auto terms = field->iterator();
        ASSERT_NE(nullptr, terms);
        while (terms->next()) {
          const auto term = terms->value();
          if (covers(term) && oracle(irs::ViewCast<char>(term))) {
            expected.emplace_back(term);
          }
        }
        std::vector<irs::bstring> walked;
        auto walk = field->iterator(acceptor);
        ASSERT_NE(nullptr, walk);
        while (walk->next()) {
          if (const auto term = walk->value(); covers(term)) {
            walked.emplace_back(term);
          }
        }
        ASSERT_EQ(expected, walked);
      }
    }
  }

  uint32_t _splits = 0;
};

TEST_P(AcceptorWalkIndexTestCase, levenshtein_walk_matches_scan) {
  const irs::ParametricDescription descriptions[]{
    irs::MakeParametricDescription(1, false),
    irs::MakeParametricDescription(2, false),
    irs::MakeParametricDescription(3, false),
  };

  constexpr std::string_view kTargets[]{
    "atlas", "bloom", "burden", "del", "survenius", "surbenus", ""};

  AddEuroparl();

  auto reader = open_reader();

  for (const auto& description : descriptions) {
    for (const auto target : kTargets) {
      SCOPED_TRACE(testing::Message("Target: '")
                   << target << testing::Message("', Edit distance: ")
                   << size_t(description.max_distance()));
      const auto fuzzy = std::make_shared<
        const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
        description, irs::kEmptyStringView<irs::byte_type>,
        irs::ViewCast<irs::byte_type>(target));
      AssertWalk(reader, *fuzzy, true);
      const auto dfa = WholeConjunction::Make(fuzzy);
      ASSERT_NE(nullptr, dfa);
      AssertWalk(reader, *dfa, true);
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, levenshtein_payload_is_edit_distance) {
  const auto description = irs::MakeParametricDescription(2, false);
  constexpr std::string_view kTarget = "burden";

  AddEuroparl();

  auto reader = open_reader();

  std::u32string target_chars;
  irs::utf8_utils::ToUTF32<false>(irs::ViewCast<irs::byte_type>(kTarget),
                                  std::back_inserter(target_chars));

  const auto fuzzy = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    description, irs::kEmptyStringView<irs::byte_type>,
    irs::ViewCast<irs::byte_type>(kTarget));
  const auto dfa = WholeConjunction::Make(fuzzy);
  ASSERT_NE(nullptr, dfa);

  size_t checked = 0;
  for (auto& segment : reader) {
    for (auto field_id : segment.FieldIds()) {
      const auto* field = StringsOf(segment, field_id);
      if (!field) {
        continue;
      }
      auto walk = field->iterator(*dfa);
      ASSERT_NE(nullptr, walk);
      const auto* payload = irs::get<irs::PayAttr>(*walk);
      ASSERT_NE(nullptr, payload);
      while (walk->next()) {
        const auto term = walk->value();
        std::u32string chars;
        ASSERT_TRUE(
          irs::utf8_utils::ToUTF32<true>(term, std::back_inserter(chars)));
        SCOPED_TRACE(testing::Message("Term: '")
                     << irs::ViewCast<char>(term) << "'");
        ASSERT_EQ(1, payload->value.size());
        ASSERT_EQ(tests::ReferenceFuzzyDistance(chars, target_chars, false),
                  payload->value[0]);
        ++checked;
      }
    }
  }
  ASSERT_NE(0, checked);
}

TEST_P(AcceptorWalkIndexTestCase, levenshtein_walk_is_the_edit_distance_set) {
  const irs::ParametricDescription descriptions[]{
    irs::MakeParametricDescription(1, false),
    irs::MakeParametricDescription(2, false),
    irs::MakeParametricDescription(3, false),
  };

  constexpr std::string_view kTargets[]{
    "atlas", "bloom", "burden", "del", "survenius", "surbenus", ""};

  AddEuroparl();

  auto reader = open_reader();

  for (const auto& description : descriptions) {
    for (const auto target : kTargets) {
      SCOPED_TRACE(testing::Message("Target: '")
                   << target << testing::Message("', Edit distance: ")
                   << size_t(description.max_distance()));
      AssertEditDistanceOracle(reader, description, target);
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, regexp_walk_matches_scan) {
  constexpr std::string_view kPatterns[]{
    "bur.*", ".*tion", "b.rden", "atl(as|antic)", "a.{4}s", "zzzz.*", ".*", "",
  };

  AddEuroparl();

  auto reader = open_reader();

  for (const auto pattern : kPatterns) {
    SCOPED_TRACE(testing::Message("Pattern: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    AssertWalk(reader, acceptor, false);
  }
}

TEST_P(AcceptorWalkIndexTestCase, wildcard_walk_matches_scan) {
  constexpr std::string_view kPatterns[]{
    "bur%", "%tion", "b_rden", "%den%", "a____s", "zzzz%", "%", "",
  };

  AddEuroparl();

  auto reader = open_reader();

  for (const auto pattern : kPatterns) {
    SCOPED_TRACE(testing::Message("Pattern: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::RegexpAcceptor::WildcardTag{},
                                       irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    AssertWalk(reader, acceptor, false);
  }
}

TEST_P(AcceptorWalkIndexTestCase, regexp_walk_past_the_row_budget) {
  constexpr std::string_view kPatterns[]{
    "[ab]*a[ab]{15}",      ".*a.{12}",
    "(.*e){3}.*",          "bur.*|.*tion|a.{4}s",
    ".*\\bur.*|.*on\\b.*", "(?i).*\\Bst\\B.*",
  };
  constexpr size_t kBudgets[]{1, 4096};

  AddEuroparl();

  auto reader = open_reader();

  for (const auto pattern : kPatterns) {
    const irs::RegexpAcceptor unbounded{irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(unbounded.ok());
    for (const auto budget : kBudgets) {
      SCOPED_TRACE(testing::Message("Pattern: '")
                   << pattern << "', budget: " << budget);
      const irs::RegexpAcceptor bounded{
        irs::ViewCast<irs::byte_type>(pattern), irs::RegexpSyntax::Perl,
        irs::RegexpAcceptor::kDefaultMaxMem, budget};
      ASSERT_TRUE(bounded.ok());
      AssertWalk(reader, bounded, false);
      for (auto& segment : reader) {
        for (auto field_id : segment.FieldIds()) {
          const auto* field = StringsOf(segment, field_id);
          if (!field) {
            continue;
          }
          auto bounded_walk = field->iterator(bounded);
          auto unbounded_walk = field->iterator(unbounded);
          ASSERT_NE(nullptr, bounded_walk);
          ASSERT_NE(nullptr, unbounded_walk);
          while (unbounded_walk->next()) {
            ASSERT_TRUE(bounded_walk->next());
            ASSERT_EQ(unbounded_walk->value(), bounded_walk->value());
          }
          ASSERT_FALSE(bounded_walk->next());
        }
      }
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, fuzzy_conjunction_past_a_pattern_row_budget) {
  AddEuroparl();

  auto reader = open_reader();

  const auto pattern = [](std::string_view text, size_t budget) {
    auto acceptor = std::make_shared<const irs::RegexpAcceptor>(
      irs::ViewCast<irs::byte_type>(text), irs::RegexpSyntax::Perl,
      irs::RegexpAcceptor::kDefaultMaxMem, budget);
    EXPECT_TRUE(acceptor->ok());
    return acceptor;
  };
  const std::shared_ptr<const irs::RegexpAcceptor> patterns[]{
    pattern(".*r.*", 1),
    pattern("b.*", irs::RegexpAcceptor::kDefaultMaxDfaMem),
  };
  const auto description = irs::MakeParametricDescription(2, true);
  const auto fuzzy = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    description, irs::kEmptyStringView<irs::byte_type>,
    irs::ViewCast<irs::byte_type>("burden"sv));
  const WholeConjunction conjunction{patterns, fuzzy};
  ASSERT_TRUE(irs::FuzzyConjunction::Unknown(conjunction.Start()));
  AssertWalk(reader, conjunction, true);
  AssertOracle(
    reader, conjunction, [](irs::bytes_view) { return true; },
    [&](std::string_view term) {
      const auto bytes = irs::ViewCast<irs::byte_type>(term);
      return patterns[0]->Matches(bytes) && patterns[1]->Matches(bytes) &&
             fuzzy->Matches(bytes);
    });
}

TEST_P(AcceptorWalkIndexTestCase, walk_selects_multibyte_terms) {
  constexpr std::string_view kTerms[]{
    "burden",  "b\xC3\xBCrden",     "bxrden", "b\xC5\xB1rden",
    "b",       "b\xE4\xB8\xADrden", "burde",  "b\xF0\x9F\x98\x80rden",
    "burdens", "b\xC3\xBCrde",      "urden",  "b\xC3\xBCrdens",
  };
  constexpr std::string_view kWildcards[]{"b_rden", "b%rden", "%rden",
                                          "_rden",  "b_rde%", "%"};
  constexpr std::string_view kRegexps[]{"b.rden", "b.*rden", ".*rden",
                                        "b.rde.*"};

  AddTerms(kTerms);

  auto reader = open_reader();

  for (const auto pattern : kWildcards) {
    SCOPED_TRACE(testing::Message("Wildcard: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::RegexpAcceptor::WildcardTag{},
                                       irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    AssertWalk(reader, acceptor, false);
  }
  for (const auto pattern : kRegexps) {
    SCOPED_TRACE(testing::Message("Regexp: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    AssertWalk(reader, acceptor, false);
  }

  const irs::RegexpAcceptor single{
    irs::RegexpAcceptor::WildcardTag{},
    irs::ViewCast<irs::byte_type>(std::string_view{"b_rden"})};
  ASSERT_TRUE(single.ok());
  for (const auto term : kTerms) {
    SCOPED_TRACE(testing::Message("Term: '") << term << "'");
    const bool one_char_between =
      term.starts_with("b") && term.ends_with("rden") &&
      duckdb::Utf8CharacterCount(term.data(), term.size()) == 6;
    EXPECT_EQ(one_char_between,
              single.Matches(irs::ViewCast<irs::byte_type>(term)));
  }
}

TEST_P(AcceptorWalkIndexTestCase, walk_crosses_block_boundaries) {
  constexpr size_t kCount = 5000;
  std::vector<std::string> storage;
  storage.reserve(kCount);
  for (size_t i = 0; i != kCount; ++i) {
    std::string term = "blk00000";
    for (size_t n = i, pos = term.size(); n != 0; n /= 10) {
      term[--pos] = static_cast<char>('0' + (n % 10));
    }
    storage.emplace_back(std::move(term));
  }
  std::vector<std::string_view> terms{storage.begin(), storage.end()};

  constexpr std::string_view kWildcards[]{"blk00___", "blk0__00", "%99",
                                          "blk00000", "blk04999", "blk%9"};
  constexpr std::string_view kRegexps[]{"blk00[0-4].*", "blk.*99",
                                        "blk0.0.0.*"};

  AddTerms(terms);

  auto reader = open_reader();

  for (const auto pattern : kWildcards) {
    SCOPED_TRACE(testing::Message("Wildcard: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::RegexpAcceptor::WildcardTag{},
                                       irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    AssertWalk(reader, acceptor, false);
  }
  for (const auto pattern : kRegexps) {
    SCOPED_TRACE(testing::Message("Regexp: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    AssertWalk(reader, acceptor, false);
  }
}

TEST_P(AcceptorWalkIndexTestCase, union_walk_over_sequential_terms) {
  constexpr size_t kCount = 20000;
  std::vector<std::string> storage;
  storage.reserve(kCount);
  for (size_t i = 0; i != kCount; ++i) {
    storage.emplace_back(absl::StrCat("blk", i));
  }
  std::vector<std::string_view> terms{storage.begin(), storage.end()};

  AddTerms(terms);

  auto reader = open_reader();

  using Kind = irs::RegexpAcceptor::PartKind;
  using Part = irs::RegexpAcceptor::Part;
  const auto part = [](Kind kind, std::string_view pattern) {
    return Part{kind, irs::ViewCast<irs::byte_type>(pattern)};
  };
  const std::vector<std::vector<Part>> unions{
    {part(Kind::Perl, "blk12.*"), part(Kind::Perl, ".*99")},
    {part(Kind::Prefix, "blk12"), part(Kind::Wildcard, "%99")},
    {part(Kind::Prefix, "blk1"), part(Kind::Wildcard, "%999")},
    {part(Kind::Prefix, "blk199"), part(Kind::Wildcard, "%99")},
    {part(Kind::Perl, "blk199.*"), part(Kind::Perl, ".*99")},
    {part(Kind::Term, "blk1234"), part(Kind::Term, "blk1"),
     part(Kind::Prefix, "blk12"), part(Kind::Wildcard, "%77")},
    {part(Kind::Term, "blk1"), part(Kind::Wildcard, "%4")},
    {part(Kind::Prefix, "blk3"), part(Kind::Prefix, "blk19"),
     part(Kind::Term, "blk15555"), part(Kind::Perl, ".*(00|11)")},
    {part(Kind::Perl, "blk1(?s).*"), part(Kind::PosixEre, ".*5")},
    {part(Kind::Prefix, "blk"), part(Kind::Wildcard, "%0")},
    {part(Kind::Prefix, "a"), part(Kind::Prefix, "zzz"),
     part(Kind::Wildcard, "%3")},
    {part(Kind::Perl, "blk12[0-9]+"), part(Kind::Perl, ".*99")},
    {part(Kind::Wildcard, "blk1_9%"), part(Kind::Wildcard, "%5")},
    {part(Kind::Perl, "blk1234|blk3.*"), part(Kind::Wildcard, "%77")},
  };
  for (const auto& parts : unions) {
    const auto key = irs::UnionKey(parts);
    SCOPED_TRACE(testing::Message("Union: '")
                 << irs::DescribeUnion(key) << "'");
    const irs::RegexpAcceptor acceptor{std::span{parts}};
    ASSERT_TRUE(acceptor.ok());
    ASSERT_FALSE(acceptor.RequiredSuffixes().empty());
    ASSERT_FALSE(acceptor.ExemptKeys().empty());
    AssertWalk(reader, acceptor, false);
  }
  constexpr std::string_view kAlternations[]{
    "blk12.*|.*99",
    "blk1234|.*99",
    "blk1[0-9]+|.*77",
    "blk3.*|.*(00|11)|blk19.*",
  };
  for (const auto pattern : kAlternations) {
    SCOPED_TRACE(testing::Message("Regexp: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    ASSERT_FALSE(acceptor.RequiredSuffixes().empty());
    ASSERT_FALSE(acceptor.ExemptKeys().empty());
    AssertWalk(reader, acceptor, false);
  }
}

TEST_P(AcceptorWalkIndexTestCase, conjunction_source_is_the_intersection) {
  AddEuroparl();

  auto reader = open_reader();

  constexpr std::string_view kDriver = "bur%";
  constexpr std::string_view kResidual = "%n";

  for (auto& segment : reader) {
    for (auto field_id : segment.FieldIds()) {
      const auto* field = StringsOf(segment, field_id);
      if (!field) {
        continue;
      }
      SCOPED_TRACE(testing::Message("Field: ") << field_id);

      const irs::RegexpAcceptor driver_acceptor{
        irs::RegexpAcceptor::WildcardTag{},
        irs::ViewCast<irs::byte_type>(kDriver)};
      const irs::RegexpAcceptor residual_acceptor{
        irs::RegexpAcceptor::WildcardTag{},
        irs::ViewCast<irs::byte_type>(kResidual)};
      ASSERT_TRUE(driver_acceptor.ok());
      ASSERT_TRUE(residual_acceptor.ok());

      std::vector<std::pair<irs::bstring, irs::byte_type>> expected;
      for (const auto& [term, payload] : BruteForce(driver_acceptor, *field)) {
        if (residual_acceptor.Matches(term)) {
          expected.emplace_back(term, payload);
        }
      }

      auto source = irs::MakeConjunctionSource(
        irs::MakePatternSource(irs::ViewCast<irs::byte_type>(kDriver),
                               irs::PatternKind::Wildcard),
        irs::TermBounds{},
        irs::CreateByWildcard(field_id, irs::StringLayout::kStrings,
                              irs::ViewCast<irs::byte_type>(kResidual)));
      ASSERT_TRUE(source->ok());

      auto walk = source->Iterator(*field);
      ASSERT_NE(nullptr, walk);
      AssertSameWalk(expected, *walk, false);
      AssertSameParts([&](const irs::TermWalk& part) {
        return source->Iterator(*field, part);
      });

      auto predicate = source->Predicate();
      ASSERT_NE(nullptr, predicate);
      for (const auto& [term, _] : expected) {
        EXPECT_TRUE(predicate->Accepts(term));
      }
      EXPECT_FALSE(
        predicate->Accepts(irs::ViewCast<irs::byte_type>("nonesuch"sv)));
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, conjunction_source_honours_its_bounds) {
  AddEuroparl();

  auto reader = open_reader();

  constexpr std::string_view kPrefix = "bur";
  constexpr std::string_view kDriver = "bur%";
  constexpr std::string_view kResidual = "%n";

  const auto prefix = irs::ViewCast<irs::byte_type>(kPrefix);
  const irs::TermBounds bounds{.lower = irs::bstring{prefix},
                               .upper = irs::UpperBoundOf(prefix)};
  ASSERT_EQ(irs::ViewCast<irs::byte_type>("bus"sv),
            irs::bytes_view{bounds.upper});

  for (auto& segment : reader) {
    for (auto field_id : segment.FieldIds()) {
      const auto* field = StringsOf(segment, field_id);
      if (!field) {
        continue;
      }
      SCOPED_TRACE(testing::Message("Field: ") << field_id);

      const irs::RegexpAcceptor driver_acceptor{
        irs::RegexpAcceptor::WildcardTag{},
        irs::ViewCast<irs::byte_type>(kDriver)};
      const irs::RegexpAcceptor residual_acceptor{
        irs::RegexpAcceptor::WildcardTag{},
        irs::ViewCast<irs::byte_type>(kResidual)};
      ASSERT_TRUE(driver_acceptor.ok());
      ASSERT_TRUE(residual_acceptor.ok());

      std::vector<std::pair<irs::bstring, irs::byte_type>> expected;
      for (const auto& [term, payload] : BruteForce(driver_acceptor, *field)) {
        if (residual_acceptor.Matches(term)) {
          expected.emplace_back(term, payload);
        }
      }

      {
        auto source = irs::MakeConjunctionSource(
          nullptr, bounds,
          irs::CreateByWildcard(field_id, irs::StringLayout::kStrings,
                                irs::ViewCast<irs::byte_type>(kResidual)));
        ASSERT_TRUE(source->ok());
        auto walk = source->Iterator(*field);
        ASSERT_NE(nullptr, walk);
        AssertSameWalk(expected, *walk, false);
        AssertSameParts([&](const irs::TermWalk& part) {
          return source->Iterator(*field, part);
        });
      }

      {
        auto source = irs::MakeConjunctionSource(
          irs::MakePatternSource(irs::ViewCast<irs::byte_type>(kDriver),
                                 irs::PatternKind::Wildcard),
          bounds,
          irs::CreateByWildcard(field_id, irs::StringLayout::kStrings,
                                irs::ViewCast<irs::byte_type>(kResidual)));
        ASSERT_TRUE(source->ok());
        auto walk = source->Iterator(*field);
        ASSERT_NE(nullptr, walk);
        AssertSameWalk(expected, *walk, false);
        AssertSameParts([&](const irs::TermWalk& part) {
          return source->Iterator(*field, part);
        });
      }
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, levenshtein_transpositions_and_prefix) {
  struct Case {
    std::string_view prefix;
    std::string_view target;
  };
  constexpr Case kCases[]{
    {"", "atlas"},  {"", "atlsa"},     {"", "bloom"}, {"b", "urden"},
    {"b", "rudne"}, {"bu", "rden"},    {"", "del"},   {"", "bruden"},
    {"a", ""},      {"sur", "venius"},
  };

  AddEuroparl();

  auto reader = open_reader();

  for (const auto distance : {uint8_t{1}, uint8_t{2}}) {
    for (const bool transpositions : {false, true}) {
      const auto description =
        irs::MakeParametricDescription(distance, transpositions);
      for (const auto& [prefix, target] : kCases) {
        SCOPED_TRACE(testing::Message("Prefix: '")
                     << prefix << "', target: '" << target
                     << "', distance: " << size_t{distance}
                     << ", transpositions: " << transpositions);
        const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character> acceptor{
          description, irs::ViewCast<irs::byte_type>(prefix),
          irs::ViewCast<irs::byte_type>(target)};
        AssertWalk(reader, acceptor, true);
        AssertEditDistanceOracle(reader, description, transpositions, prefix,
                                 target);
      }
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, levenshtein_multibyte_targets) {
  constexpr std::string_view kChars[]{
    "a",
    "\xC3\xA9",
    "\xD0\xB2",
    "\xD0\xB1",
    "\xD1\x8B",
    "\xE4\xB8\xAD",
    "\xE4\xB8\xAB",
    "\xE4\xBA\xAC",
    "\xF0\x9F\x98\x80",
    "\xF0\x9F\x98\x81",
    "\xF0\x9F\x99\x82",
  };
  std::vector<std::string> terms;
  for (const auto a : kChars) {
    terms.emplace_back(a);
    for (const auto b : kChars) {
      terms.emplace_back(std::string{a}.append(b));
      for (const auto c : kChars) {
        terms.emplace_back(std::string{a}.append(b).append(c));
      }
    }
  }
  const std::vector<std::string_view> views{terms.begin(), terms.end()};
  AddTerms(views);

  auto reader = open_reader();

  struct Case {
    std::string_view prefix;
    std::string_view target;
  };
  constexpr Case kCases[]{
    {"", "\xD0\xB2"},
    {"",
     "\xD0\xB2\xD0\xB1"
     "a"},
    {"", "\xE4\xB8\xAD\xE4\xBA\xAC"},
    {"",
     "\xF0\x9F\x98\x80"
     "a\xC3\xA9"},
    {"", "a\xE4\xB8\xAB\xF0\x9F\x99\x82\xD1\x8B"},
    {"\xD0\xB2", "\xE4\xB8\xAD"},
    {"\xE4\xB8\xAD", "\xD0\xB1\xF0\x9F\x98\x81"},
  };
  for (const auto distance : {uint8_t{1}, uint8_t{2}}) {
    for (const bool transpositions : {false, true}) {
      const auto description =
        irs::MakeParametricDescription(distance, transpositions);
      for (const auto& [prefix, target] : kCases) {
        SCOPED_TRACE(testing::Message("Prefix: '")
                     << prefix << "', target: '" << target
                     << "', distance: " << size_t{distance}
                     << ", transpositions: " << transpositions);
        AssertEditDistanceOracle(reader, description, transpositions, prefix,
                                 target);
      }
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, fuzzy_source_walks_the_parametric_language) {
  AddEuroparl();

  auto reader = open_reader();

  const auto narrow = irs::MakeParametricDescription(1, false);
  const auto small = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    narrow, irs::kEmptyStringView<irs::byte_type>,
    irs::ViewCast<irs::byte_type>("burden"sv));
  EXPECT_NE(nullptr, WholeConjunction::Make(small));
  EXPECT_EQ(nullptr, WholeConjunction::Make(small, 4096));
  const auto prefixed = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    narrow, irs::ViewCast<irs::byte_type>("bu"sv),
    irs::ViewCast<irs::byte_type>("rden"sv));

  const auto wide = irs::MakeParametricDescription(4, false);
  const auto large = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    wide, irs::kEmptyStringView<irs::byte_type>,
    irs::ViewCast<irs::byte_type>("parliamentarians"sv));
  EXPECT_EQ(nullptr, WholeConjunction::Make(large));

  for (const auto& fuzzy : {small, prefixed, large}) {
    const auto source = irs::MakeFuzzySource(fuzzy, false);
    ASSERT_NE(nullptr, source);
    size_t total = 0;
    for (auto& segment : reader) {
      for (auto field_id : segment.FieldIds()) {
        const auto* field = StringsOf(segment, field_id);
        if (!field) {
          continue;
        }
        std::vector<std::pair<irs::bstring, irs::byte_type>> walked;
        auto walk = field->iterator(*fuzzy);
        const auto* walk_payload = irs::get<irs::PayAttr>(*walk);
        ASSERT_NE(nullptr, walk_payload);
        while (walk->next()) {
          walked.emplace_back(walk->value(), walk_payload->value[0]);
        }
        std::vector<std::pair<irs::bstring, irs::byte_type>> sourced;
        auto it = source->Iterator(*field);
        const auto* payload = irs::get<irs::PayAttr>(*it);
        ASSERT_NE(nullptr, payload);
        while (it->next()) {
          sourced.emplace_back(it->value(), payload->value[0]);
        }
        EXPECT_EQ(walked, sourced);
        total += walked.size();
      }
    }
    EXPECT_NE(0, total);
  }
}

TEST_P(AcceptorWalkIndexTestCase,
       fuzzy_prefix_source_walks_the_prefix_language) {
  AddEuroparl();

  auto reader = open_reader();

  const auto prefix_of =
    [](std::shared_ptr<
       const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>
         fuzzy) {
      return std::make_shared<
        const irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character>>(
        std::move(fuzzy));
    };
  const auto narrow = irs::MakeParametricDescription(1, false);
  const auto small = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    narrow, irs::kEmptyStringView<irs::byte_type>,
    irs::ViewCast<irs::byte_type>("burden"sv));
  EXPECT_NE(nullptr, PrefixConjunction::Make(prefix_of(small)));
  EXPECT_EQ(nullptr, PrefixConjunction::Make(prefix_of(small), 4096));
  const auto prefixed = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    narrow, irs::ViewCast<irs::byte_type>("bu"sv),
    irs::ViewCast<irs::byte_type>("rden"sv));

  const auto wide = irs::MakeParametricDescription(4, false);
  const auto large = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    wide, irs::kEmptyStringView<irs::byte_type>,
    irs::ViewCast<irs::byte_type>("parliamentarians"sv));
  EXPECT_EQ(nullptr, PrefixConjunction::Make(prefix_of(large)));

  for (const auto& fuzzy : {small, prefixed, large}) {
    const irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character>
      acceptor{fuzzy};
    const auto source = irs::MakeFuzzySource(fuzzy, true);
    ASSERT_NE(nullptr, source);
    size_t total = 0;
    for (auto& segment : reader) {
      for (auto field_id : segment.FieldIds()) {
        const auto* field = StringsOf(segment, field_id);
        if (!field) {
          continue;
        }
        std::vector<std::pair<irs::bstring, irs::byte_type>> walked;
        auto walk = field->iterator(acceptor);
        const auto* walk_payload = irs::get<irs::PayAttr>(*walk);
        ASSERT_NE(nullptr, walk_payload);
        while (walk->next()) {
          walked.emplace_back(walk->value(), walk_payload->value[0]);
        }
        std::vector<std::pair<irs::bstring, irs::byte_type>> sourced;
        auto it = source->Iterator(*field);
        const auto* payload = irs::get<irs::PayAttr>(*it);
        ASSERT_NE(nullptr, payload);
        while (it->next()) {
          sourced.emplace_back(it->value(), payload->value[0]);
        }
        EXPECT_EQ(walked, sourced);
        total += walked.size();
      }
    }
    EXPECT_NE(0, total);
  }
}

TEST_P(AcceptorWalkIndexTestCase, levenshtein_prefix_walk_is_the_prefix_set) {
  struct Case {
    std::string_view prefix;
    std::string_view target;
  };
  constexpr Case kCases[]{
    {"", "atlsa"},     {"", "burden"}, {"", "del"},    {"", "parlm"},
    {"", "survenius"}, {"", ""},       {"bu", "rdne"}, {"a", ""},
  };

  AddEuroparl();

  auto reader = open_reader();

  for (const auto distance : {uint8_t{1}, uint8_t{2}}) {
    for (const bool transpositions : {false, true}) {
      const auto description =
        irs::MakeParametricDescription(distance, transpositions);
      for (const auto& [prefix, target] : kCases) {
        SCOPED_TRACE(testing::Message("Prefix: '")
                     << prefix << "', target: '" << target
                     << "', distance: " << size_t{distance}
                     << ", transpositions: " << transpositions);
        AssertPrefixDistanceOracle(reader, description, transpositions, prefix,
                                   target, false);
      }
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, levenshtein_prefix_multibyte_terms) {
  constexpr std::string_view kChars[]{
    "a",
    "\xC3\xA9",
    "\xD0\xB2",
    "\xD0\xB1",
    "\xE4\xB8\xAD",
    "\xE4\xBA\xAC",
    "\xF0\x9F\x98\x80",
    "\xF0\x9F\x99\x82",
  };
  std::vector<std::string> terms;
  for (const auto a : kChars) {
    terms.emplace_back(a);
    for (const auto b : kChars) {
      terms.emplace_back(std::string{a}.append(b));
      terms.emplace_back(std::string{a}.append(b).append("\xC3"));
      for (const auto c : kChars) {
        terms.emplace_back(std::string{a}.append(b).append(c));
        terms.emplace_back(std::string{a}.append(b).append(c).append("\xFF"));
      }
    }
  }
  const std::vector<std::string_view> views{terms.begin(), terms.end()};
  AddTerms(views);

  auto reader = open_reader();

  struct Case {
    std::string_view prefix;
    std::string_view target;
  };
  constexpr Case kCases[]{
    {"", "\xD0\xB2"},
    {"", "\xD0\xB2\xD0\xB1"},
    {"", "\xE4\xB8\xAD\xE4\xBA\xAC"},
    {"",
     "\xF0\x9F\x98\x80"
     "a"},
    {"", "a\xC3\xA9\xF0\x9F\x99\x82"},
    {"\xD0\xB2", "\xE4\xB8\xAD"},
    {"a", "\xD0\xB1\xF0\x9F\x98\x80"},
  };
  for (const auto distance : {uint8_t{1}, uint8_t{2}}) {
    for (const bool transpositions : {false, true}) {
      const auto description =
        irs::MakeParametricDescription(distance, transpositions);
      for (const auto& [prefix, target] : kCases) {
        SCOPED_TRACE(testing::Message("Prefix: '")
                     << prefix << "', target: '" << target
                     << "', distance: " << size_t{distance}
                     << ", transpositions: " << transpositions);
        AssertPrefixDistanceOracle(reader, description, transpositions, prefix,
                                   target, true);
      }
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, levenshtein_bytes) {
  constexpr std::string_view kBytes{"a\xC3\xA9\xE4\xFF"};
  std::vector<std::string> terms;
  for (const auto a : kBytes) {
    terms.emplace_back(1, a);
    for (const auto b : kBytes) {
      terms.emplace_back(std::string{a}.append(1, b));
      for (const auto c : kBytes) {
        terms.emplace_back(std::string{a}.append(1, b).append(1, c));
      }
    }
  }
  const std::vector<std::string_view> views{terms.begin(), terms.end()};
  AddTerms(views);

  auto reader = open_reader();

  constexpr std::string_view kTargets[]{
    "\xFF"
    "a",
    "\xC3\xA9",
    "a\xE4\xC3",
    "\xA9",
    "aaa",
  };
  for (const auto distance : {uint8_t{1}, uint8_t{2}}) {
    for (const bool transpositions : {false, true}) {
      const auto description =
        irs::MakeParametricDescription(distance, transpositions);
      for (const bool starts_with : {false, true}) {
        for (const auto target : kTargets) {
          SCOPED_TRACE(testing::Message("Target: '")
                       << target << "', distance: " << size_t{distance}
                       << ", transpositions: " << transpositions
                       << ", starts with: " << starts_with);
          const auto target_view = irs::ViewCast<irs::byte_type>(target);
          const std::u32string target_bytes{target_view.begin(),
                                            target_view.end()};
          AssertFuzzyOracle<irs::TextUnit::Byte>(
            reader, description, target, starts_with,
            [&](irs::bytes_view term) {
              const std::u32string term_bytes{term.begin(), term.end()};
              return tests::ReferenceFuzzyDistance(term_bytes, target_bytes,
                                                   transpositions, starts_with);
            });
        }
      }
    }
  }
}

TEST_P(AcceptorWalkIndexTestCase, levenshtein_invalid_utf8_targets) {
  constexpr std::string_view kChars[]{
    "a", "\xC3\xA9", "\xD0\xB2", "\xE4\xB8\xAD", "\xF0\x9F\x98\x80",
  };
  std::vector<std::string> terms;
  for (const auto a : kChars) {
    terms.emplace_back(a);
    for (const auto b : kChars) {
      terms.emplace_back(std::string{a}.append(b));
      for (const auto c : kChars) {
        terms.emplace_back(std::string{a}.append(b).append(c));
      }
    }
  }
  const std::vector<std::string_view> views{terms.begin(), terms.end()};
  AddTerms(views);

  auto reader = open_reader();

  constexpr char32_t kNone = std::numeric_limits<uint32_t>::max();
  struct Case {
    std::string_view target;
    std::u32string symbols;
  };
  const Case cases[]{
    {"\xFF"
     "a",
     {kNone, 'a'}},
    {"\xC3"
     "a",
     {kNone, 'a'}},
    {"a\xE4\xB8", {'a', kNone, kNone}},
    {"\xE4\xB8\xAD\xA9", {0x4E2D, kNone}},
    {"\xE0\x80\x80"
     "a",
     {kNone, kNone, kNone, 'a'}},
    {"\xC0\xA9\xC3\xA9", {kNone, kNone, 0xE9}},
    {"\xC3", {kNone}},
  };
  for (const auto distance : {uint8_t{1}, uint8_t{2}}) {
    for (const bool transpositions : {false, true}) {
      const auto description =
        irs::MakeParametricDescription(distance, transpositions);
      for (const bool starts_with : {false, true}) {
        for (const auto& [target, symbols] : cases) {
          SCOPED_TRACE(testing::Message("Target: '")
                       << target << "', distance: " << size_t{distance}
                       << ", transpositions: " << transpositions
                       << ", starts with: " << starts_with);
          AssertFuzzyOracle<irs::TextUnit::Character>(
            reader, description, target, starts_with,
            [&](irs::bytes_view term) {
              std::u32string chars;
              EXPECT_TRUE(irs::utf8_utils::ToUTF32<true>(
                term, std::back_inserter(chars)));
              return tests::ReferenceFuzzyDistance(chars, symbols,
                                                   transpositions, starts_with);
            });
        }
      }
    }
  }
}

TEST(empty_term_reader_test, prefix_walk_is_empty) {
  const irs::EmptyTermReader reader{0};
  const auto description = irs::MakeParametricDescription(1, false);
  const irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character> acceptor{
    std::make_shared<
      const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
      description, irs::kEmptyStringView<irs::byte_type>,
      irs::ViewCast<irs::byte_type>("abc"sv))};
  const auto walk = reader.iterator(acceptor);
  ASSERT_NE(nullptr, walk);
  ASSERT_FALSE(walk->next());
}

TEST(empty_term_reader_test, holds_its_docs_but_no_terms) {
  const irs::EmptyTermReader reader{5};
  EXPECT_EQ(uint64_t{5}, reader.docs_count());
  EXPECT_EQ(size_t{0}, reader.size());
  EXPECT_EQ(uint64_t{0}, reader.total_term_freq());
  EXPECT_TRUE(reader.min().empty());
  EXPECT_TRUE(reader.max().empty());
  EXPECT_FALSE(reader.HasScoreBounds());
  EXPECT_EQ(&irs::FieldMeta::kEmpty, &reader.meta());
  const auto handles = reader.Handles();
  EXPECT_EQ(nullptr, handles.doc);
  EXPECT_EQ(nullptr, handles.pos);
  EXPECT_EQ(nullptr, handles.pay);

  const auto expect_empty = [](irs::SeekTermIterator::ptr walk) {
    ASSERT_NE(nullptr, walk);
    EXPECT_FALSE(walk->next());
  };
  expect_empty(reader.iterator());
  const auto pattern = std::make_shared<const irs::RegexpAcceptor>(
    irs::ViewCast<irs::byte_type>("ab.*"sv));
  ASSERT_TRUE(pattern->ok());
  expect_empty(reader.iterator(*pattern));
  const auto description = irs::MakeParametricDescription(1, false);
  const auto fuzzy = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    description, irs::kEmptyStringView<irs::byte_type>,
    irs::ViewCast<irs::byte_type>("abc"sv));
  expect_empty(reader.iterator(*fuzzy));
  const std::vector<std::shared_ptr<const irs::RegexpAcceptor>> patterns{
    pattern};
  const irs::RegexpConjunction regexps{patterns};
  expect_empty(reader.iterator(regexps));
  const WholeConjunction fuzzy_regexps{patterns, fuzzy};
  expect_empty(reader.iterator(fuzzy_regexps));

  const auto term = irs::ViewCast<irs::byte_type>("abc"sv);
  EXPECT_EQ(irs::PostingMeta{}, reader.Lookup(term));
  size_t found = 0;
  reader.LookupBatch(
    1, [&](size_t) { return term; },
    [&](size_t, const irs::PostingMeta&, irs::TermReader::PositionsOf) {
      ++found;
    });
  EXPECT_EQ(size_t{0}, found);
  size_t docs = 0;
  const auto count = [&](irs::doc_id_t) {
    ++docs;
    return true;
  };
  reader.ReadDocs(term, count);
  reader.ReadDocs(irs::PostingMeta{.docs_count = 1, .freq = 1}, count);
  EXPECT_EQ(size_t{0}, docs);
}

constexpr std::string_view kRe2Terms[]{
  "burden",
  "b\xC3\xBCrden",
  "bxrden",
  "b\xE4\xB8\xADrden",
  "b\xF0\x9F\x98\x80rden",
  "b\xE0\x80\x80rden",
  "b\xED\xA0\x80rden",
  "b\xF4\x90\x80\x80rden",
  "b\xFFrden",
  "b\x80rden",
  "b\xC3rden",
  "BURDEN",
  "Burden",
  "atlas",
  "atlantic",
  "Atlas",
  "gray",
  "grey",
  "gr\xC3\xA9y",
  "a\nb",
  "axb",
  "x",
  "zz",
  "abab",
  "tion",
  "Tion",
  "nation",
  "a1b2",
  "\xC3\xA9t\xC3\xA9",
  "den%x",
  "%x",
  "the siemens financial services",
  "siemens",
  "siemensland",
  "the siemens ag",
  "The Siemens AG",
  "access point",
  "accessories inc",
  "the access group",
  "senior data engineer",
  "bigdata engineer",
  "data engineering",
  "Data Engineer, GCP",
  "foobar",
  "foo bar",
  "a\nb",
  "ab",
  "abb",
  "ac",
  "abac",
  "ABab",
  "access",
  "accessory",
  "f0e1d2c3b4a5968778695a4b3c2d1e0f-abcd-0001",
  "f0e1d2c3b4a5968778695a4b3c2d1e0f-abce-0002",
  "abcd000000000000000000000000000000000000",
  "0000000000000000000000000000000000000abcd",
  "0000000000000000000000000000000000000abc",
};

constexpr std::string_view kRe2Perl[]{
  "bur.*",
  ".*tion",
  "b.rden",
  "atl(as|antic)",
  "a.{4}s",
  "(?i)bur.*",
  "(?i:t)ion",
  "b[^a-z]rden",
  "\\pL+",
  "x|y|zz",
  "(ab)*",
  "",
  "b\\w+n",
  "gr[ae]y",
  "gr.y",
  "a.b",
  "(?s)a.b",
  "(?i)^(the\\s+)?siemens\\b.*",
  "^(the\\s+)?access\\b.*|^(the\\s+)?siemens financial services\\b.*",
  ".*\\bdata engineer\\b.*",
  "(?i).*\\bdata engineer\\b.*|.*\\bgcp\\b.*",
  "foo\\Bbar",
  "foo\\B.*",
  "a$b",
  "(?m)a$\\n^b",
  "\\bbur\\w*",
  "(?:ab){2}|ac",
  "(?i:ab)ab|abac",
  "(?:a|x)b|(?:a|x)x",
  "(?i)^(the\\s+)?siemens\\b.*|^(the\\s+)?access.?\\b.*|^(the\\s+)?"
  "accessories\\b.*|^(the\\s+)?siemens financial services\\b.*",
  ".*\\bdata\\b.*|.*\\bgcp\\b.*|.*\\bgroup",
  ".*abcd.*",
  ".*5a4b3c.*",
  ".*ent.*",
  ".*the.*",
  ".*tion.*",
};

void AcceptorWalkIndexTestCase::AssertRe2Perl(size_t part, size_t parts) {
  AddTerms(kRe2Terms);
  AddEuroparl();

  auto reader = open_reader();

  RE2::Options perl;
  perl.set_log_errors(false);
  for (size_t i = part; i < std::size(kRe2Perl); i += parts) {
    const auto pattern = kRe2Perl[i];
    SCOPED_TRACE(testing::Message("Regexp: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    const RE2 re{pattern, perl};
    ASSERT_TRUE(re.ok());
    AssertWalk(reader, acceptor, false);
    AssertOracle(reader, acceptor, IsUtf8, [&](std::string_view term) {
      return RE2::FullMatch(term, re);
    });
    const auto source = irs::MakePatternSource(
      irs::ViewCast<irs::byte_type>(pattern), irs::PatternKind::RegexpPerl);
    ASSERT_NE(nullptr, source);
    AssertSourceMatchesWalk(reader, acceptor, *source);
  }
}

TEST_P(AcceptorWalkIndexTestCase, walks_match_re2_perl0) {
  AssertRe2Perl(0, 4);
}

TEST_P(AcceptorWalkIndexTestCase, walks_match_re2_perl1) {
  AssertRe2Perl(1, 4);
}

TEST_P(AcceptorWalkIndexTestCase, walks_match_re2_perl2) {
  AssertRe2Perl(2, 4);
}

TEST_P(AcceptorWalkIndexTestCase, walks_match_re2_perl3) {
  AssertRe2Perl(3, 4);
}

TEST_P(AcceptorWalkIndexTestCase, walks_match_re2) {
  AddTerms(kRe2Terms);
  AddEuroparl();

  auto reader = open_reader();

  RE2::Options posix;
  posix.set_log_errors(false);
  posix.set_posix_syntax(true);
  posix.set_one_line(true);
  constexpr std::string_view kPosix[]{
    "[[:alpha:]]+", "gr(a|e)y", "b.rden", "a[a-z]*e", "bur.*", "(ab)*",
  };
  for (const auto pattern : kPosix) {
    SCOPED_TRACE(testing::Message("POSIX: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::ViewCast<irs::byte_type>(pattern),
                                       irs::RegexpSyntax::PosixEre};
    ASSERT_TRUE(acceptor.ok());
    const RE2 re{pattern, posix};
    ASSERT_TRUE(re.ok());
    AssertWalk(reader, acceptor, false);
    AssertOracle(reader, acceptor, IsUtf8, [&](std::string_view term) {
      return RE2::FullMatch(term, re);
    });
  }

  RE2::Options like;
  like.set_log_errors(false);
  like.set_dot_nl(true);
  constexpr std::string_view kWildcards[]{
    "bur%", "%tion",  "b_rden", "%den%", "a____s", "%",    "",       "b%r%n",
    "\\%x", "b_rde%", "gr_y",   "_t_",   "%\\%x",  "b_%n", "%abcd%",
  };
  for (const auto pattern : kWildcards) {
    SCOPED_TRACE(testing::Message("Wildcard: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{irs::RegexpAcceptor::WildcardTag{},
                                       irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    const RE2 re{LikeRegex(pattern), like};
    ASSERT_TRUE(re.ok());
    AssertWalk(reader, acceptor, false);
    AssertOracle(
      reader, acceptor, [](irs::bytes_view) { return true; },
      [&](std::string_view term) { return RE2::PartialMatch(term, re); });
  }
}

TEST_P(AcceptorWalkIndexTestCase, union_walk_is_the_union_of_its_parts) {
  constexpr std::string_view kTerms[]{
    "burden",
    "b\xC3\xBCrden",
    "bxrden",
    "b\xE4\xB8\xADrden",
    "b\xE0\x80\x80rden",
    "b\xED\xA0\x80rden",
    "b\xF4\x90\x80\x80rden",
    "b\xFFrden",
    "b\x80rden",
    "b\xC3rden",
    "BURDEN",
    "atlas",
    "atlantic",
    "atl\xFF",
    "gray",
    "grey",
    "nation",
    "Nation",
    "x",
    "zz",
    "ab",
    "a\nb",
    "access point",
    "the siemens ag",
    "siemensland",
    "den\xFF",
  };

  AddTerms(kTerms);
  AddEuroparl();

  auto reader = open_reader();

  using Kind = irs::RegexpAcceptor::PartKind;
  using Part = irs::RegexpAcceptor::Part;
  const auto part = [](Kind kind, std::string_view pattern) {
    return Part{kind, irs::ViewCast<irs::byte_type>(pattern)};
  };

  const std::vector<std::vector<Part>> unions{
    {part(Kind::Prefix, "b"), part(Kind::Wildcard, "%tion")},
    {part(Kind::Term, "zz"), part(Kind::Perl, "b.rden"),
     part(Kind::Prefix, "atl")},
    {part(Kind::Wildcard, "b_rden"), part(Kind::Perl, "(?i)bur.*")},
    {part(Kind::Prefix, "b"), part(Kind::Perl, "x|y|zz")},
    {part(Kind::Term, "x"), part(Kind::Term, "zz"), part(Kind::Term, "grey")},
    {part(Kind::PosixEre, "gr(a|e)y"), part(Kind::Wildcard, "%den%")},
    {part(Kind::Perl, "(?i)^(the\\s+)?siemens\\b.*"),
     part(Kind::Prefix, "access")},
    {part(Kind::Wildcard, "%"), part(Kind::Perl, "x")},
    {part(Kind::Term, ""), part(Kind::Perl, "ab"), part(Kind::Perl, "a.b")},
    {part(Kind::Perl, "atl(as|antic)"), part(Kind::Perl, "(?i)nation")},
    {part(Kind::Prefix, "atl"), part(Kind::Wildcard, "%den"),
     part(Kind::Term, "zz"), part(Kind::Perl, ".*(ion|ing)")},
    {part(Kind::Term, "x"), part(Kind::Wildcard, "%rden"),
     part(Kind::Wildcard, "%\xC3\xBCrden")},
    {part(Kind::Prefix, "ab"), part(Kind::Term, "abc"), part(Kind::Prefix, "a"),
     part(Kind::Wildcard, "%tion")},
    {part(Kind::Term, "then"), part(Kind::Term, "the"),
     part(Kind::Term, "there"), part(Kind::Term, "th"),
     part(Kind::Perl, ".*ing")},
    {part(Kind::Prefix, "pre"), part(Kind::Term, "president"),
     part(Kind::Prefix, "pro"), part(Kind::Term, "pr"),
     part(Kind::Wildcard, "%ment")},
    {part(Kind::Term, "parliamentary"), part(Kind::Prefix, "international"),
     part(Kind::Term, "parliament"), part(Kind::Wildcard, "%ness")},
    {part(Kind::Perl, "a.*"), part(Kind::Wildcard, "%den")},
    {part(Kind::PosixEre, "atl.*"), part(Kind::Perl, ".*(ion|ing)")},
    {part(Kind::Perl, "a(?s).*"), part(Kind::Term, "zz"),
     part(Kind::Wildcard, "%ment")},
    {part(Kind::PerlBytes, "atl.*"), part(Kind::WildcardBytes, "%den")},
  };
  for (const auto& parts : unions) {
    std::vector<std::pair<Part, std::shared_ptr<const irs::RegexpAcceptor>>>
      singles;
    singles.reserve(parts.size());
    for (const auto& p : parts) {
      auto pattern = CompilePattern(p);
      ASSERT_TRUE(!pattern || pattern->ok());
      singles.emplace_back(p, std::move(pattern));
    }
    const auto key = irs::UnionKey(parts);
    SCOPED_TRACE(testing::Message("Union: '")
                 << irs::DescribeUnion(key) << "'");
    const irs::RegexpAcceptor acceptor{std::span{parts}};
    ASSERT_TRUE(acceptor.ok());
    AssertWalk(reader, acceptor, false);
    AssertOracle(
      reader, acceptor, [](irs::bytes_view) { return true; },
      [&](std::string_view term) {
        const auto bytes = irs::ViewCast<irs::byte_type>(term);
        return std::ranges::any_of(singles, [&](const auto& single) {
          const auto& [p, pattern] = single;
          if (p.kind == Kind::Term) {
            return bytes == p.pattern;
          }
          if (p.kind == Kind::Prefix) {
            return bytes.starts_with(p.pattern);
          }
          return pattern->Matches(bytes);
        });
      });
    const auto source = irs::MakePatternSource(key, irs::PatternKind::Union);
    ASSERT_NE(nullptr, source);
    AssertSourceMatchesWalk(reader, acceptor, *source);
  }
}

TEST_P(AcceptorWalkIndexTestCase, conjunction_walk_is_the_intersection) {
  constexpr std::string_view kTerms[]{
    "burden",
    "b\xC3\xBCrden",
    "bxrden",
    "b\xE0\x80\x80rden",
    "b\xFFrden",
    "atlas",
    "atlantic",
    "atl\xFF",
    "gray",
    "grey",
    "nation",
    "Nation",
    "station",
    "x",
    "zz",
    "the siemens ag",
    "siemens ag",
    "siemensland ag",
    "siemens",
    "siemen",
    "simens",
    "sieemens",
    "siemenz",
    "siem\xC3\xA9ns",
    "siem\xC3\xA9n",
    "si\xE0\x81\xA5mens",
    "siem\xF0\x80\x81\xA5ns",
    "sie\xC0\xADmens",
    "s\xFFiemens",
    "siemen\x80s",
    "siemen\xC3",
    "\xD0\xBC\xD0\xBE\xD1\x81\xD0\xBA\xD0\xB2\xD0\xB0",
    "\xD0\xBC\xD0\xBE\xD1\x81\xD0\xBA\xD0\xB0",
    "\xD0\xBC\xD0\xB0\xD1\x81\xD0\xBA\xD0\xB2\xD0\xB0",
    "\xD0\xBC\xD0\xBE\xD1\x81\xD0\xBA\xD0\xB2\xD0\xB0\xD0\xB5",
    "\xD0\xBC\xD0\xBE\xD1\x81\xE0\xB4\xBA\xD0\xB2\xD0\xB0",
    "sameness",
    "sanction",
    "abcd",
    "ab",
    "a\nb",
  };

  AddTerms(kTerms);
  AddEuroparl();

  auto reader = open_reader();

  using Kind = irs::RegexpAcceptor::PartKind;

  struct Case {
    std::vector<std::pair<Kind, std::string_view>> patterns;
    std::string_view fuzzy;
    std::string_view prefix;
  };
  const Case cases[]{
    {{{Kind::Perl, ".*den"}, {Kind::Perl, "b.*"}}, {}},
    {{{Kind::Wildcard, "%tion"}, {Kind::Perl, "(?i)n.*"}}, {}},
    {{{Kind::Perl, "atl.*"}, {Kind::Wildcard, "%s"}}, {}},
    {{{Kind::Perl, "(?i)^(the\\s+)?siemens\\b.*"}, {Kind::Wildcard, "%ag"}},
     {}},
    {{{Kind::Perl, ".*a.*"}, {Kind::Perl, ".{2,4}"}}, {}},
    {{{Kind::Wildcard, "b_rden"}, {Kind::Perl, "b.rden"}}, {}},
    {{{Kind::Perl, "x|zz"}, {Kind::Perl, "zz|y"}}, {}},
    {{{Kind::Perl, "b.*"}, {Kind::Perl, "a.*"}}, {}},
    {{{Kind::Wildcard, "%a%"},
      {Kind::Wildcard, "%e%"},
      {Kind::Wildcard, "s%n_"}},
     {}},
    {{{Kind::Wildcard, "%e%"},
      {Kind::Wildcard, "%n%"},
      {Kind::Perl, "[a-z ]+"},
      {Kind::Wildcard, "%s"}},
     {}},
    {{{Kind::Wildcard, "%e%"}}, "siemens"},
    {{{Kind::Wildcard, "s%"}, {Kind::Perl, ".*m.*"}}, "siemens"},
    {{{Kind::Wildcard, "%a%"}, {Kind::Wildcard, "%e%"}, {Kind::Wildcard, "s%"}},
     "sanctions"},
    {{{Kind::Perl, "b.*"}}, "burden"},
    {{{Kind::Perl, "(?s).*"}}, "b\xC3\xBCrden"},
    {{{Kind::Wildcard, "%n%"}}, "emens", "si"},
    {{{Kind::Perl, "(?s).*"}}, "siemens"},
    {{{Kind::Perl, "(?s).*"}}, "siem\xC3\xA9ns"},
    {{{Kind::Wildcard, "%\xD0\xB0"}},
     "\xD0\xBC\xD0\xBE\xD1\x81\xD0\xBA\xD0\xB2\xD0\xB0"},
    {{{Kind::Perl, "(?s).*"}},
     "\xD1\x81\xD0\xBA\xD0\xB2\xD0\xB0",
     "\xD0\xBC\xD0\xBE"},
  };
  const auto description = irs::MakeParametricDescription(1, false);
  for (const auto& [parts, target, prefix] : cases) {
    std::vector<std::shared_ptr<const irs::RegexpAcceptor>> patterns;
    patterns.reserve(parts.size());
    testing::Message trace;
    for (const auto& [kind, text] : parts) {
      trace << "'" << text << "' & ";
      patterns.emplace_back(
        CompilePattern({kind, irs::ViewCast<irs::byte_type>(text)}));
      ASSERT_TRUE(patterns.back() && patterns.back()->ok());
    }
    trace << "'" << prefix << "|" << target << "~'";
    SCOPED_TRACE(trace);
    const auto matches = [&](irs::bytes_view term) {
      return std::all_of(
        patterns.begin(), patterns.end(),
        [&](const auto& pattern) { return pattern->Matches(term); });
    };
    const auto covers = [](irs::bytes_view) { return true; };
    if (target.empty()) {
      for (const size_t max_mem :
           {irs::RegexpAcceptor::kDefaultMaxDfaMem, size_t{4096}, size_t{0}}) {
        SCOPED_TRACE(testing::Message("Budget: ") << max_mem);
        const irs::RegexpConjunction conjunction{patterns, max_mem};
        AssertWalk(reader, conjunction, false);
        AssertOracle(reader, conjunction, covers, [&](std::string_view term) {
          return matches(irs::ViewCast<irs::byte_type>(term));
        });
      }
      const irs::RegexpConjunction conjunction{patterns};
      const auto source = irs::MakeConjunctionSource(
        irs::MakeJointSource(patterns, nullptr), {}, nullptr);
      ASSERT_NE(nullptr, source);
      AssertSourceMatchesWalk(reader, conjunction, *source);
      continue;
    }
    auto fuzzy = std::make_shared<
      const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
      description, irs::ViewCast<irs::byte_type>(prefix),
      irs::ViewCast<irs::byte_type>(target));
    for (const size_t max_mem :
         {irs::RegexpAcceptor::kDefaultMaxDfaMem, size_t{16384}, size_t{0}}) {
      SCOPED_TRACE(testing::Message("Budget: ") << max_mem);
      const WholeConjunction conjunction{patterns, fuzzy, max_mem};
      AssertWalk(reader, conjunction, false);
      AssertOracle(reader, conjunction, covers, [&](std::string_view term) {
        const auto bytes = irs::ViewCast<irs::byte_type>(term);
        return matches(bytes) && fuzzy->Matches(bytes);
      });
    }
    const WholeConjunction conjunction{patterns, fuzzy};
    const auto source = irs::MakeJointSource(patterns, fuzzy);
    ASSERT_NE(nullptr, source);
    AssertSourceMatchesWalk(reader, conjunction, *source);
  }
}

TEST_P(AcceptorWalkIndexTestCase, a_long_walk_is_split) {
  std::minstd_rand random;
  std::vector<std::string> storage(30000);
  for (auto& term : storage) {
    term.resize(256);
    for (auto& c : term) {
      c = static_cast<char>('a' + random() % 26);
    }
  }
  AddTerms(std::vector<std::string_view>{storage.begin(), storage.end()});
  auto reader = open_reader();
  const auto* field = StringsOf(reader[0], kTermFieldId);
  ASSERT_NE(nullptr, field);
  std::erase_if(storage, [](const auto& term) { return !term.contains("ab"); });
  std::ranges::sort(storage);

  class Collector final : public irs::PrepareCollector {
   public:
    explicit Collector(bool counts)
      : PrepareCollector{&irs::DefaultConstScore(), counts} {}
    void Finish(irs::StatsArena&) final {}
  };
  struct Words {
    void Append(std::span<Words> parts) {
      irs::containers::AppendParts(terms, parts, &Words::terms);
    }
    std::vector<std::string> terms;
  };
  const auto walks = [&](const irs::PrepareContext& ctx,
                         size_t pattern_bytes = 4) {
    const irs::AutomatonOptions options{
      irs::bstring(pattern_bytes, 'x'),
      irs::MakePatternSource(irs::ViewCast<irs::byte_type>("%ab%"sv),
                             irs::PatternKind::Wildcard)};
    std::atomic_size_t count = 0;
    Words words;
    irs::SplitWalk(
      ctx, options, *field, words,
      [&](irs::SeekTermIterator& matches, Words& found) {
        ++count;
        while (matches.next()) {
          found.terms.emplace_back(irs::ViewCast<char>(matches.value()));
        }
      });
    EXPECT_TRUE(storage == words.terms);
    return count.load();
  };

  const tests::WorkerThreads threads{4};
  duckdb::ClientContext client;
  std::atomic_uint32_t unprepared = 3;
  Collector plain{false};
  Collector counting{true};
  EXPECT_LT(2, walks({.unprepared = &unprepared, .client = &client}));
  EXPECT_LT(
    2,
    walks({.collector = &plain, .unprepared = &unprepared, .client = &client}));
  EXPECT_EQ(1, walks({.collector = &counting,
                      .unprepared = &unprepared,
                      .client = &client}));
  EXPECT_LT(2, walks({.unprepared = &unprepared, .client = &client}, 2048));
  EXPECT_EQ(1, walks({.unprepared = &unprepared, .client = &client}, 2049));
  EXPECT_EQ(1, walks({}));
  unprepared = 4;
  EXPECT_EQ(1, walks({.unprepared = &unprepared, .client = &client}));
}

INSTANTIATE_TEST_SUITE_P(
  acceptor_walk_index_test, AcceptorWalkIndexTestCase,
  ::testing::Combine(::testing::Values(tests::kMemoryDirParam)),
  AcceptorWalkIndexTestCase::to_string);
