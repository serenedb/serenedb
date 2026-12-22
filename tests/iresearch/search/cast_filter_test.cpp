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
#include <absl/strings/str_join.h>

#include <iresearch/index/field_meta.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/granular_range_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/queries/docs_mask_query.hpp>
#include <iresearch/search/scorers/constant_score.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/numeric_utils.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "filter_test_case_base.hpp"
#include "index_dir.hpp"
#include "tests_shared.hpp"

namespace {

using irs::DictLayout;
using irs::DictMember;
using irs::Occur;

constexpr irs::field_id kField = 7;

irs::bstring Number(double value) {
  irs::bstring term;
  irs::SetGranularNumericTerm(term, value);
  return term;
}

irs::TermClause Clause(DictMember member, irs::bstring term = {},
                       DictLayout layout = DictLayout::Json) {
  return {.field = {.id = kField},
          .dict = {.layout = layout, .member = member},
          .term = std::move(term)};
}

irs::TermClause Equal(double value, DictLayout layout = DictLayout::Json) {
  return Clause(DictMember::CastNumbers, Number(value), layout);
}

irs::TermClause Text(std::string_view text,
                     DictLayout layout = DictLayout::Json) {
  return Clause(DictMember::Strings,
                irs::bstring{irs::ViewCast<irs::byte_type>(text)}, layout);
}

irs::Filter::ptr Range(irs::SearchRange<irs::bstring> bounds,
                       DictLayout layout = DictLayout::Json) {
  auto range = std::make_unique<irs::ByGranularRange>();
  *range->mutable_field_id() = kField;
  *range->mutable_dict() = irs::NumbersOf(layout);
  range->mutable_options()->range = std::move(bounds);
  return range;
}

irs::Filter::ptr AtLeast(double value, DictLayout layout = DictLayout::Json) {
  return Range({.min = Number(value), .min_type = irs::BoundType::Inclusive},
               layout);
}

irs::Filter::ptr Below(double value, DictLayout layout = DictLayout::Json) {
  return Range({.max = Number(value), .max_type = irs::BoundType::Exclusive},
               layout);
}

template<typename... Conditions>
irs::Filter::ptr Every(Conditions&&... conditions) {
  auto node = std::make_unique<irs::BooleanFilter>();
  (node->Add(std::forward<Conditions>(conditions), Occur::Must), ...);
  return node;
}

template<typename... Conditions>
irs::Filter::ptr Some(uint32_t enough, Conditions&&... conditions) {
  auto node = std::make_unique<irs::BooleanFilter>();
  (node->Add(std::forward<Conditions>(conditions), Occur::Should), ...);
  node->SetMinShouldMatch(enough);
  return node;
}

std::string ListName(irs::DictRef dict) {
  switch (dict.member) {
    using enum DictMember;
    case Strings:
      return "strings";
    case Numbers:
      return "numbers";
    case TextNumbers:
      return "text numbers";
    case False:
      return "false";
    case True:
      return "true";
    case TextFalse:
      return "text false";
    case TextTrue:
      return "text true";
    default:
      return absl::StrCat("list ", static_cast<int>(dict.member));
  }
}

std::string Value(irs::DictRef dict, irs::bytes_view term) {
  if (irs::IsNumberMember(dict.member)) {
    return absl::StrCat(" ",
                        irs::numeric_utils::DecodeNumericTerm<double>(term));
  }
  return term.empty() ? "" : absl::StrCat(" ", irs::ViewCast<char>(term));
}

std::string Describe(const irs::Filter& filter);

std::string Describe(const irs::BooleanFilter& node, Occur occur,
                     std::string_view separator) {
  std::vector<std::string> parts;
  for (const auto& term : node.Terms(occur)) {
    parts.push_back(
      absl::StrCat(ListName(term.dict), Value(term.dict, term.term),
                   term.boost == irs::kNoBoost
                     ? ""
                     : absl::StrCat(" x", static_cast<int>(term.boost))));
  }
  for (const auto& child : node.Filters(occur)) {
    parts.push_back(Describe(*child));
  }
  return absl::StrJoin(parts, separator);
}

std::string Describe(const irs::Filter& filter) {
  const auto boost =
    filter.GetBoost() == irs::kNoBoost
      ? ""
      : absl::StrCat(" x", static_cast<int>(filter.GetBoost()));
  if (filter.type() == irs::Type<irs::All>::id()) {
    return "all";
  }
  if (filter.type() == irs::Type<irs::ByTerm>::id()) {
    const auto& term = irs::utils::downCast<irs::ByTerm>(filter);
    return absl::StrCat(ListName(term.dict()),
                        Value(term.dict(), term.options().term), boost);
  }
  if (filter.type() == irs::Type<irs::ByGranularRange>::id()) {
    const auto& node = irs::utils::downCast<irs::ByGranularRange>(filter);
    const auto& range = node.options().range;
    auto text = ListName(node.dict());
    if (range.min_type != irs::BoundType::Unbounded) {
      absl::StrAppend(
        &text, range.min_type == irs::BoundType::Inclusive ? " >=" : " >",
        Value(node.dict(), range.min));
    }
    if (range.max_type != irs::BoundType::Unbounded) {
      absl::StrAppend(
        &text, range.max_type == irs::BoundType::Inclusive ? " <=" : " <",
        Value(node.dict(), range.max));
    }
    return text + boost;
  }
  const auto& node = irs::utils::downCast<irs::BooleanFilter>(filter);
  std::string text;
  if (node.Size(Occur::Must) != 0) {
    absl::StrAppend(&text, "every(", Describe(node, Occur::Must, " & "), ")");
  }
  if (node.Size(Occur::Should) != 0) {
    absl::StrAppend(
      &text, node.MergeType() == irs::ScoreMergeType::Max ? "best(" : "any(",
      node.MinShouldMatch() == 1 ? ""
                                 : absl::StrCat(node.MinShouldMatch(), " of "),
      Describe(node, Occur::Should, " | "), ")");
  }
  if (node.Size(Occur::MustNot) != 0) {
    absl::StrAppend(&text, " but not(", Describe(node, Occur::MustNot, " | "),
                    ")");
  }
  return text + boost;
}

std::string Lowered(irs::Filter::ptr filter, bool scored = false) {
  irs::Optimize(filter, {.scored = scored});
  return Describe(*filter);
}

std::string Lowered(irs::TermClause clause) {
  return Lowered(Every(std::move(clause)));
}

TEST(CastFilterRulesTest, ANumberIsLookedUpInEveryListThatCastsToIt) {
  EXPECT_EQ("any(numbers 5 | text numbers 5)", Lowered(Equal(5)));
  EXPECT_EQ("any(numbers 0 | false | text numbers 0)", Lowered(Equal(0)));
  EXPECT_EQ("any(numbers 0 | false | text numbers 0)", Lowered(Equal(-0.)));
  EXPECT_EQ("any(numbers 1 | true | text numbers 1)", Lowered(Equal(1)));
}

TEST(CastFilterRulesTest, ABooleanIsLookedUpInEveryListThatCastsToIt) {
  EXPECT_EQ("any(numbers 0 | false | text false)",
            Lowered(Clause(DictMember::CastFalse)));
  EXPECT_EQ("any(true | text true | numbers < 0 | numbers > 0)",
            Lowered(Clause(DictMember::CastTrue)));
  EXPECT_EQ(
    "any(numbers 0 | false | true | text false | text true | numbers < 0 | "
    "numbers > 0)",
    Lowered(
      Some(1, Clause(DictMember::CastFalse), Clause(DictMember::CastTrue))));
}

TEST(CastFilterRulesTest, ARangeTakesTheBooleansInsideIt) {
  const auto between = [](double min, irs::BoundType min_type, double max,
                          irs::BoundType max_type) {
    return Lowered(Range({.min = Number(min),
                          .max = Number(max),
                          .min_type = min_type,
                          .max_type = max_type}));
  };
  constexpr auto kIn = irs::BoundType::Inclusive;
  constexpr auto kOut = irs::BoundType::Exclusive;
  EXPECT_EQ("any(false | true | numbers >= 0 <= 1 | text numbers >= 0 <= 1)",
            between(0, kIn, 1, kIn));
  EXPECT_EQ("any(true | numbers > 0 <= 1 | text numbers > 0 <= 1)",
            between(0, kOut, 1, kIn));
  EXPECT_EQ("any(false | numbers >= 0 < 1 | text numbers >= 0 < 1)",
            between(0, kIn, 1, kOut));
  EXPECT_EQ("any(numbers > 0 < 1 | text numbers > 0 < 1)",
            between(0, kOut, 1, kOut));
  EXPECT_EQ("any(numbers >= 2 <= 9 | text numbers >= 2 <= 9)",
            between(2, kIn, 9, kIn));
  EXPECT_EQ("any(false | true | numbers | text numbers)", Lowered(Range({})));
}

TEST(CastFilterRulesTest, TwoBoundsBecomeOneRangeBeforeTheListsAreNamed) {
  EXPECT_EQ("any(numbers >= 10 < 20 | text numbers >= 10 < 20)",
            Lowered(Every(AtLeast(10), Below(20))));
  EXPECT_EQ(
    "any(numbers 5 | text numbers 5 | numbers >= 10 < 20 | "
    "text numbers >= 10 < 20)",
    Lowered(Some(1, Every(AtLeast(10), Below(20)), Equal(5))));
  EXPECT_EQ(
    "any(numbers 5 | text numbers 5)",
    Lowered(Every(AtLeast(5), Range({.max = Number(5),
                                     .max_type = irs::BoundType::Inclusive}))));
  constexpr auto kList = DictLayout::JsonList;
  EXPECT_EQ(
    "every(best(numbers >= 10 | text numbers >= 10) & "
    "best(false | true | numbers < 20 | text numbers < 20))",
    Lowered(Every(AtLeast(10, kList), Below(20, kList))));
}

TEST(CastFilterRulesTest, AnExclusionNamesTheListsDirectly) {
  const auto without = [](auto&& condition) {
    auto node = std::make_unique<irs::BooleanFilter>();
    node->Add(std::make_unique<irs::All>(), Occur::Must);
    node->Add(std::forward<decltype(condition)>(condition), Occur::MustNot);
    return Lowered(std::move(node));
  };
  EXPECT_EQ("every(all) but not(numbers 1 | true | text numbers 1)",
            without(Equal(1)));
  EXPECT_EQ("every(all) but not(numbers >= 5 | text numbers >= 5)",
            without(AtLeast(5)));
}

TEST(CastFilterRulesTest, ASetOfValuesStaysOneFlatNode) {
  EXPECT_EQ(
    "any(numbers 0 | numbers 5 | numbers 7 | false | text numbers 0 | "
    "text numbers 5 | text numbers 7)",
    Lowered(Some(1, Equal(5), Equal(0), Equal(7))));
}

TEST(CastFilterRulesTest, AValueCountsOnceTowardsAThreshold) {
  EXPECT_EQ(
    "any(2 of any(numbers 5 | text numbers 5) | "
    "any(numbers 6 | text numbers 6) | any(numbers 7 | text numbers 7))",
    Lowered(Some(2, Equal(5), Equal(6), Equal(7))));
  EXPECT_EQ(
    "every(any(numbers 5 | text numbers 5) & any(numbers 6 | text numbers 6))",
    Lowered(Every(Equal(5), Equal(6))));
}

TEST(CastFilterRulesTest, AnArrayScoresAValueOnce) {
  constexpr auto kList = DictLayout::JsonList;
  const auto either = [](bool scored) {
    return Lowered(Some(1, Text("a", kList), Equal(5, kList)), scored);
  };
  EXPECT_EQ("any(strings a | numbers 5 | text numbers 5)", either(false));
  EXPECT_EQ("any(strings a | best(numbers 5 | text numbers 5))", either(true));
  EXPECT_EQ("any(strings a | numbers 5 | text numbers 5)",
            Lowered(Some(1, Text("a"), Equal(5)), true));

  auto best = std::make_unique<irs::BooleanFilter>();
  best->Add(Text("a", kList), Occur::Should);
  best->Add(Equal(5, kList), Occur::Should);
  best->SetMinShouldMatch(1);
  best->SetMergeType(irs::ScoreMergeType::Max);
  EXPECT_EQ("best(strings a | numbers 5 | text numbers 5)",
            Lowered(std::move(best), true));
}

TEST(CastFilterRulesTest, ABoostStaysOnEveryList) {
  auto boosted = Equal(5);
  boosted.boost = 3;
  boosted.scorer = &irs::ForceConstScore();
  EXPECT_EQ("any(strings a | numbers 5 x3 | text numbers 5 x3)",
            Lowered(Some(1, Text("a"), boosted), true));
  auto range = AtLeast(5);
  range->SetBoost(3);
  EXPECT_EQ("any(numbers >= 5 | text numbers >= 5) x3",
            Lowered(std::move(range), true));

  auto alone = std::make_unique<irs::ByTerm>();
  *alone->mutable_field_id() = kField;
  *alone->mutable_dict() = irs::NumbersOf(DictLayout::Json);
  alone->mutable_options()->term = Number(5);
  alone->SetBoost(3);
  EXPECT_EQ("any(numbers 5 | text numbers 5) x3",
            Lowered(std::move(alone), true));
}

TEST(CastFilterRulesTest, AStoredListIsLeftAlone) {
  EXPECT_EQ("numbers 5", Lowered(Clause(DictMember::Numbers, Number(5))));
  EXPECT_EQ("true", Lowered(Clause(DictMember::True)));
}

class CastFilterTest : public ::testing::Test {
 protected:
  static constexpr irs::doc_id_t kRows = 3000;
  static constexpr uint32_t kKinds = 7;

  static double ValueOf(irs::doc_id_t row) {
    return static_cast<double>(row / kKinds % 5);
  }

  static bool CastsTo(irs::doc_id_t row, double value) {
    switch (row % kKinds) {
      case 0:
      case 1:
        return ValueOf(row) == value;
      case 2:
        return value == 1;
      case 3:
        return value == 0;
      default:
        return false;
    }
  }

  static bool CastsToTrue(irs::doc_id_t row) {
    const auto kind = row % kKinds;
    return (kind == 0 && ValueOf(row) != 0) || kind == 2 || kind == 4;
  }

  static bool CastsToFalse(irs::doc_id_t row) {
    const auto kind = row % kKinds;
    return (kind == 0 && ValueOf(row) == 0) || kind == 3 || kind == 6;
  }

  static std::string TextOf(irs::doc_id_t row) {
    switch (row % kKinds) {
      case 1:
        return absl::StrCat(ValueOf(row));
      case 4:
        return "yes";
      case 5:
        return "abc";
      case 6:
        return "no";
      default:
        return {};
    }
  }

  void SetUp() final {
    auto session = _dir.Session();
    {
      auto rows = session.Insert(kRows);
      const auto first = rows.DocId();
      const auto each = [&](uint32_t kind, auto&& take) {
        for (irs::doc_id_t row = kind; row < kRows; row += kKinds) {
          take(row, first + row);
        }
      };
      ASSERT_TRUE(rows.WithMemberDocs(
        kField, DictLayout::Json, [&](irs::MemberDocs& docs) {
          each(2, [&](auto, auto doc) { docs.Push(DictMember::True, doc); });
          each(3, [&](auto, auto doc) { docs.Push(DictMember::False, doc); });
          each(4,
               [&](auto, auto doc) { docs.Push(DictMember::TextTrue, doc); });
          each(6,
               [&](auto, auto doc) { docs.Push(DictMember::TextFalse, doc); });
        }));
      for (const auto& [kind, member] :
           {std::pair{0U, DictMember::Numbers},
            std::pair{1U, DictMember::TextNumbers}}) {
        ASSERT_TRUE(rows.WithField(
          kField, irs::JsonLayout::Of(member), irs::IndexFeatures::Ranges,
          [&](irs::FieldInverter& inverter) {
            return inverter.InvertNumerics<double>([&](auto&& emit) {
              each(kind, [&](auto row, auto doc) { emit(ValueOf(row), doc); });
            });
          }));
      }
      std::vector<std::string> texts;
      texts.reserve(kRows);
      for (irs::doc_id_t row = 0; row != kRows; ++row) {
        texts.emplace_back(TextOf(row));
      }
      ASSERT_TRUE(rows.WithField(
        kField, irs::JsonLayout::kStrings, irs::IndexFeatures::None,
        [&](irs::FieldInverter& inverter) {
          return inverter.InvertKeywords([&](auto&& emit) {
            for (irs::doc_id_t row = 0; row != kRows; ++row) {
              if (!texts[row].empty()) {
                emit(duckdb::string_t{texts[row]}, first + row);
              }
            }
          });
        }));
    }
    _dir.Commit(session);
    _reader = _dir.Read();
    ASSERT_EQ(1, _reader.size());
  }

  template<typename Expected>
  void Check(irs::Filter::ptr filter, Expected&& expected) {
    irs::Optimize(filter);
    std::vector<irs::doc_id_t> rows;
    for (irs::doc_id_t row = 0; row != kRows; ++row) {
      if (expected(row)) {
        rows.push_back(row);
      }
    }
    const tests::PreparedFilter prepared{*filter, _reader.Segments()};
    std::vector<irs::doc_id_t> found;
    const auto docs = prepared.Execute(0);
    while (!irs::doc_limits::eof(docs->Next())) {
      found.push_back(docs->Value());
    }
    EXPECT_EQ(rows, found);

    const auto query = irs::PrepareMasked(*filter, _reader[0], {});
    ASSERT_NE(nullptr, query);
    const auto count = query->PlanCount({});
    ASSERT_NE(nullptr, count);
    EXPECT_EQ(rows.size(),
              count->Run(irs::doc_limits::kMin, irs::doc_limits::kEOF) +
                count->Finish());
  }

  tests::IndexDir _dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
  tests::Reader _reader;
};

TEST_F(CastFilterTest, ACastFindsTheRowsOfEveryKind) {
  for (const double value : {0., 1., 3., 9.}) {
    SCOPED_TRACE(value);
    Check(Every(Equal(value)),
          [&](irs::doc_id_t row) { return CastsTo(row, value); });
  }
  Check(Every(Clause(DictMember::CastTrue)), CastsToTrue);
  Check(Every(Clause(DictMember::CastFalse)), CastsToFalse);
  Check(Every(AtLeast(1), Below(3)),
        [](irs::doc_id_t row) { return CastsTo(row, 1) || CastsTo(row, 2); });
}

TEST_F(CastFilterTest, AStringThatIsAlsoANumberCountsOnce) {
  Check(Some(1, Text("3"), Equal(3)),
        [](irs::doc_id_t row) { return CastsTo(row, 3); });
  Check(Some(1, Text("yes"), Clause(DictMember::CastTrue)), CastsToTrue);
  Check(Some(1, Text("no"), Clause(DictMember::CastFalse)), CastsToFalse);
  Check(Some(1, Text("abc"), Equal(3)),
        [](irs::doc_id_t row) { return CastsTo(row, 3) || row % kKinds == 5; });
  Check(Some(1, Text("3"), AtLeast(2)), [](irs::doc_id_t row) {
    return CastsTo(row, 2) || CastsTo(row, 3) || CastsTo(row, 4);
  });
}

}  // namespace
