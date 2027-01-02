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
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <memory>
#include <numbers>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/doubtful.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/scorers/raw_boost.hpp"
#include "iresearch/search/scorers/unscored.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/search/filters/test_case_base.hpp"
#include "tests/iresearch/search/search_fields.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/geo/shapes.hpp"

namespace {

using irs::geo::Globe;
using irs::geo::StoredCells;

constexpr irs::field_id kName = 1;
constexpr irs::field_id kGeo = 2;

const Globe kGlobe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};

std::string BlobOf(std::string_view text) {
  duckdb::StringHeap heap;
  duckdb::ShapeError error;
  const auto parsed =
    duckdb::Geometry::FromText(duckdb::string_t::Unsafe(text), heap, error);
  EXPECT_TRUE(parsed) << error.message;
  return std::string{parsed->shape.AsView()};
}

struct GeoField {
  irs::field_id Id() const noexcept { return kGeo; }
  bool InsertBlockInto(const irs::SegmentWriter::Batch& batch,
                       irs::doc_id_t doc) {
    return batch.WithField(
      kGeo, irs::NumericListLayout::kNumbers, irs::IndexFeatures::Ranges,
      [&](irs::FieldInverter& field) {
        return field.InvertNumerics<uint64_t>([&](auto&& emit) {
          for (const auto number :
               cells.Read(irs::geo::GeometryRow{duckdb::string_t{value}})) {
            emit(number, doc);
          }
        });
      });
  }
  bool Write(duckdb::WriteStream& out) const {
    out.WriteData(reinterpret_cast<const irs::byte_type*>(value.data()),
                  value.size());
    return true;
  }

  StoredCells cells{{}, StoredCells::Space::Globe};
  std::string value;
};

class Near final : public irs::GeoCheck {
 public:
  Near(std::string_view text, double distance)
    : _shape{BlobOf(text)}, _distance{distance} {}

  std::unique_ptr<Worker> Start(const Source& source) const final {
    return std::make_unique<NearWorker>(*this, source);
  }
  bool MatchesNull() const final { return matches_null; }
  bool Equals(const GeoCheck& other) const final {
    const auto& near = static_cast<const Near&>(other);
    return near._shape == _shape && near._distance == _distance;
  }

  bool matches_null = false;
  mutable size_t checked = 0;
  mutable size_t without_shape = 0;

 private:
  class NearWorker final : public Worker {
   public:
    NearWorker(const Near& near, const Source& source)
      : _near{near}, _shapes{source.segment.Base().Reader(), source.shapes} {
      _wanted.Read(irs::geo::GeometryRow{duckdb::string_t{near._shape}});
      if (source.doubtful.docs) {
        _doubtful.emplace(source.doubtful,
                          static_cast<irs::doc_id_t>(source.segment.Docs()),
                          source.folds);
      }
    }

    size_t Keep(std::span<irs::doc_id_t> docs) final {
      const auto* doubtful =
        _doubtful ? _doubtful->IfWorthListing(docs.front(), docs.back() + 1,
                                              [&] { return docs.size(); })
                  : nullptr;
      size_t kept = 0;
      for (const auto doc : docs) {
        docs[kept] = doc;
        kept += (doubtful && !irs::CheckBit(doubtful[doc / 64], doc % 64)) ||
                Matches(_shapes.FetchDoc(doc));
      }
      return kept;
    }

   private:
    bool Matches(irs::bytes_view shape) {
      ++_near.checked;
      if (shape.empty()) {
        _near.without_shape += shape.data() == nullptr;
        return false;
      }
      _found.Read(
        irs::geo::GeometryRow{duckdb::string_t{irs::ViewCast<char>(shape)}});
      return _distances.Within(
        kGlobe, _wanted, _found,
        {kGlobe, _near._distance, /*use_spheroid=*/true});
    }

    const Near& _near;
    irs::ColumnReader::BlobPointReader _shapes;
    std::optional<irs::detail::DoubtfulRows> _doubtful;
    irs::geo::GlobeShape _wanted;
    irs::geo::GlobeShape _found;
    irs::geo::GlobeDistance _distances;
  };

  std::string _shape;
  double _distance;
};

irs::GeoFilter Around(std::string_view text, double distance) {
  irs::GeoFilter filter;
  *filter.mutable_field_id() = kGeo;
  *filter.mutable_dict() = irs::NumericListLayout::kNumbers;
  auto& options = *filter.mutable_options();
  const tests::geo::Shapes shape{{std::string{text}}};
  options.cells =
    irs::geo::CellSearch::OnGlobe(shape.At(0), irs::geo::Extent::Shape,
                                  irs::geo::SearchReach{kGlobe, distance});
  options.marks.append_range(options.cells->Marks());
  options.store_field_id = kGeo;
  options.check = std::make_shared<Near>(text, distance);
  return filter;
}

struct Doc {
  std::string_view name;
  std::string_view shape;
  std::optional<std::string_view> stored = shape;
};

constexpr Doc kPlaces[] = {
  {"A", "POINT(37.615895 55.7039)"},   {"B", "POINT(37.615315 55.703915)"},
  {"C", "POINT(37.61509 55.703537)"},  {"D", "POINT(37.614183 55.703806)"},
  {"E", "POINT(37.613792 55.704405)"}, {"F", "POINT(37.614956 55.704695)"},
  {"G", "POINT(37.616297 55.704831)"}, {"H", "POINT(37.617053 55.70461)"},
  {"I", "POINT(37.61582 55.704459)"},  {"J", "POINT(37.614634 55.704338)"},
  {"K", "POINT(37.613121 55.704193)"}, {"L", "POINT(37.614135 55.703298)"},
  {"M", "POINT(37.613663 55.704002)"}, {"N", "POINT(37.616522 55.704235)"},
  {"O", "POINT(37.615508 55.704172)"}, {"P", "POINT(37.614629 55.704081)"},
  {"Q", "POINT(37.610235 55.709754)"}, {"R", "POINT(37.605 55.707917)"},
  {"S", "POINT(37.545776 55.722083)"}, {"T", "POINT(37.559509 55.715895)"},
  {"U", "POINT(37.701645 55.832144)"}, {"V", "POINT(37.73735 55.816715)"},
  {"W", "POINT(37.75589 55.798193)"},  {"X", "POINT(37.659073 55.843711)"},
  {"Y", "POINT(37.778549 55.823659)"}, {"Z", "POINT(37.729797 55.853733)"},
};

constexpr std::string_view kRectangle =
  "POLYGON((37.602682 55.706853,37.613025 55.706853,37.613025 55.711906,"
  "37.602682 55.711906,37.602682 55.706853))";

class GeoFilterTest : public ::testing::Test {
 protected:
  void Write(std::span<const Doc> docs, size_t segments = 1) {
    for (size_t segment = 0; segment != segments; ++segment) {
      auto writer = _dir.Session();
      GeoField geo;
      tests::KeywordField name;
      name.id = kName;
      for (size_t at = segment; at < docs.size(); at += segments) {
        name.value = docs[at].name;
        geo.value = BlobOf(docs[at].shape);
        auto doc = writer.Insert();
        ASSERT_TRUE(tests::InsertField(doc, name));
        ASSERT_TRUE(tests::InsertField(doc, geo));
        tests::StoreFieldAt(*doc.Columns(), kName, doc.DocId(), name);
        if (docs[at].stored) {
          geo.value =
            docs[at].stored->empty() ? std::string{} : BlobOf(*docs[at].stored);
          tests::StoreFieldAt(*doc.Columns(), kGeo, doc.DocId(), geo);
        }
      }
      _dir.Commit(writer);
    }
    _reader = _dir.Read();
    ASSERT_EQ(segments, _reader.size());
  }

  std::set<std::string> Find(const irs::Filter& filter) {
    std::set<std::string> names;
    tests::PreparedFilter prepared{filter, _reader};
    for (size_t at = 0; const auto& segment : _reader) {
      tests::BlobPointReader values{segment, *segment.Column(kName)};
      const auto found = prepared.Execute(at);
      const auto sought = prepared.Execute(at);
      ++at;
      if (!found) {
        continue;
      }
      size_t count = 0;
      while (!irs::doc_limits::eof(found->Next())) {
        const auto doc = found->Value();
        EXPECT_EQ(doc, sought->Seek(doc));
        EXPECT_EQ(doc, sought->Seek(doc));
        names.insert(tests::ReadStoredStr<std::string>(values, doc));
        ++count;
      }
      EXPECT_TRUE(irs::doc_limits::eof(sought->Seek(found->Value())));
      EXPECT_LE(count, prepared.Estimate(at - 1));
    }
    return names;
  }

  std::map<std::string, irs::score_t> Score(const irs::Filter& filter,
                                            const irs::Scorer& scorer) {
    std::map<std::string, irs::score_t> scores;
    tests::PreparedFilter prepared{filter, _reader, &scorer};
    for (size_t at = 0; const auto& segment : _reader) {
      tests::BlobPointReader values{segment, *segment.Column(kName)};
      irs::ColumnArgsFetcher fetcher;
      const auto found = prepared.ExecuteScored(at++, fetcher);
      const auto score = found->PrepareScore();
      while (!irs::doc_limits::eof(found->Next())) {
        found->FetchScoreArgs(0);
        fetcher.Fetch(found->Value());
        irs::score_t value{};
        score.Score(&value, 1);
        scores.emplace(
          tests::ReadStoredStr<std::string>(values, found->Value()), value);
      }
    }
    return scores;
  }

  tests::IndexDir _dir{TestEnv::MemoryRoot()};
  tests::Reader _reader;
};

std::vector<std::string> GridOfPoints() {
  constexpr int kSide = 120;
  constexpr double kStep = 0.0002;
  std::vector<std::string> texts;
  for (int at = 0; at != kSide * kSide; ++at) {
    texts.push_back(absl::StrCat(
      "POINT(",
      tests::geo::Coordinates(
        {{13.4 + (at % kSide) * kStep, 52.5 + (at / kSide) * kStep}}),
      ")"));
  }
  return texts;
}

const Near& CheckOf(const irs::GeoFilter& filter) {
  return static_cast<const Near&>(*filter.options().check);
}

}  // namespace

TEST_F(GeoFilterTest, Compares) {
  const auto filter = Around("POINT(1 2)", 5);
  EXPECT_EQ(irs::Type<irs::GeoFilter>::id(), filter.type());
  EXPECT_EQ(irs::kNoBoost, filter.GetBoost());
  EXPECT_EQ(filter, Around("POINT(1 2)", 5));
  EXPECT_NE(filter, Around("POINT(1 2)", 6));
  EXPECT_NE(filter, Around("POINT(1 3)", 5));

  auto other = Around("POINT(1 2)", 5);
  other.SetBoost(1.5);
  EXPECT_NE(filter, other);
  EXPECT_TRUE(filter.SameClause(other));
  *other.mutable_field_id() = kName;
  EXPECT_NE(filter, other);

  auto unchecked = Around("POINT(1 2)", 5);
  unchecked.mutable_options()->check = nullptr;
  EXPECT_NE(filter, unchecked);
  EXPECT_NE(unchecked, filter);

  auto everywhere = Around("POINT(1 2)", 5);
  everywhere.mutable_options()->cells = nullptr;
  EXPECT_NE(filter, everywhere);

  auto marked = Around("POINT(1 2)", 5);
  marked.mutable_options()->marks.push_back(StoredCells::Mark::Empty);
  EXPECT_NE(filter, marked);
}

TEST_F(GeoFilterTest, FindsWhatItsCheckAccepts) {
  Write(kPlaces, 2);
  EXPECT_EQ((std::set<std::string>{"Q", "R"}), Find(Around(kRectangle, 0)));
  EXPECT_EQ((std::set<std::string>{"A", "I", "N", "O"}),
            Find(Around("POINT(37.61588 55.70417)", 45)));
  EXPECT_EQ(std::set<std::string>{}, Find(Around("POINT(0 0)", 1000)));

  for (const double distance : {10.0, 300.0, 5000.0, 2e4, 1e7}) {
    const auto filter = Around("POINT(37.607768 55.70892)", distance);
    auto everywhere = filter;
    everywhere.mutable_options()->cells = nullptr;
    const auto found = Find(filter);
    const auto checked = CheckOf(filter).checked;
    EXPECT_EQ(found, Find(everywhere)) << distance;
    EXPECT_LE(2 * checked, CheckOf(filter).checked);
  }
}

TEST_F(GeoFilterTest, ChecksOnlyWhatIsNear) {
  Write(kPlaces);
  const auto filter = Around("POINT(37.545776 55.722083)", 10);
  EXPECT_EQ(std::set<std::string>{"S"}, Find(filter));
  EXPECT_LE(CheckOf(filter).checked, 8);
}

TEST_F(GeoFilterTest, LooksPastACrowd) {
  constexpr size_t kCrowd = 5000;
  constexpr int kSide = 120;
  constexpr double kStep = 0.0002;
  constexpr double kDistance = 400;
  constexpr double kMetresPerDegree = 111320;
  constexpr irs::geo::Point kMiddle{13.41203, 52.51203};
  const auto text_of = [](double x, double y) {
    return absl::StrCat("POINT(", tests::geo::Coordinates({{x, y}}), ")");
  };
  std::vector<std::string> texts;
  for (int at = 0; at != kSide * kSide; ++at) {
    texts.push_back(
      text_of(13.4 + (at % kSide) * kStep, 52.5 + (at / kSide) * kStep));
  }
  const auto crowded = text_of(kMiddle.x, kMiddle.y);
  std::vector<Doc> docs;
  for (const auto& text : texts) {
    docs.push_back({text, text});
  }
  docs.resize(docs.size() + kCrowd, Doc{crowded, crowded});
  Write(docs);
  constexpr int kDirections = 12;
  for (int at = 0; at != kDirections; ++at) {
    const auto angle = 2 * std::numbers::pi * at / kDirections;
    const auto beside = [&](double distance) {
      const auto north = distance / kMetresPerDegree;
      return text_of(kMiddle.x + north * std::cos(angle) /
                                   std::cos(kMiddle.y * std::numbers::pi / 180),
                     kMiddle.y + north * std::sin(angle));
    };
    const auto filter = Around(beside(kDistance + 10), kDistance);
    auto everywhere = filter;
    everywhere.mutable_options()->cells = nullptr;
    const auto found = Find(filter);
    EXPECT_LT(CheckOf(filter).checked, kCrowd) << at;
    EXPECT_FALSE(found.empty());
    EXPECT_FALSE(found.contains(crowded));
    EXPECT_EQ(found, Find(everywhere));
    EXPECT_TRUE(
      Find(Around(beside(kDistance - 10), kDistance)).contains(crowded));
  }
}

TEST_F(GeoFilterTest, ChecksOnlyTheEdgeOfAWideArea) {
  const auto texts = GridOfPoints();
  std::vector<Doc> docs;
  for (const auto& text : texts) {
    docs.push_back({text, text});
  }
  Write(docs);
  for (const double distance : {700.0, 1100.0, 5000.0}) {
    SCOPED_TRACE(distance);
    const auto unknowing = Around("POINT(13.412 52.512)", distance);
    auto knowing = Around("POINT(13.412 52.512)", distance);
    knowing.mutable_options()->match_inside = true;
    const auto found = Find(unknowing);
    EXPECT_EQ(found, Find(knowing));
    EXPECT_LT(2 * CheckOf(knowing).checked, CheckOf(unknowing).checked);

    knowing.mutable_options()->is_checked_later = true;
    std::vector<irs::DoubtfulDocs> doubtful;
    irs::PrepareContext ctx;
    ctx.doubtful = &doubtful;
    const auto& segment = _reader[0];
    const auto query = knowing.PrepareSegment(segment, ctx);
    ASSERT_EQ(1, doubtful.size());
    EXPECT_EQ(&knowing, doubtful[0].filter);
    const auto docs_count = static_cast<irs::doc_id_t>(segment.Docs());
    auto candidates = irs::detail::MakeDocSet(query.get(), docs_count);
    auto unsure = irs::detail::MakeDocSet(doubtful[0].docs.get(), docs_count);
    tests::BlobPointReader names{segment, *segment.Column(kName)};
    size_t certain = 0;
    for (irs::doc_id_t doc = 0; doc != docs_count; ++doc) {
      if (candidates.Contains(doc) && !unsure.Contains(doc)) {
        ++certain;
        EXPECT_TRUE(
          found.contains(tests::ReadStoredStr<std::string>(names, doc)));
      }
    }
    EXPECT_LT(found.size() / 2, certain);
  }

  auto everywhere = Around("POINT(13.412 52.512)", 1e6);
  everywhere.mutable_options()->match_inside = true;
  EXPECT_EQ(docs.size(), Find(everywhere).size());
  EXPECT_LT(CheckOf(everywhere).checked, docs.size() / 50);
}

TEST_F(GeoFilterTest, ListsDoubtfulRowsInAnyOrder) {
  const auto texts = GridOfPoints();
  std::vector<Doc> docs;
  for (const auto& text : texts) {
    docs.push_back({text, text});
  }
  Write(docs);
  auto filter = Around("POINT(13.412 52.512)", 700);
  filter.mutable_options()->match_inside = true;
  filter.mutable_options()->is_checked_later = true;
  std::vector<irs::DoubtfulDocs> found;
  irs::PrepareContext ctx;
  ctx.doubtful = &found;
  const auto& segment = _reader[0];
  const auto query = filter.PrepareSegment(segment, ctx);
  ASSERT_EQ(1, found.size());
  auto& doubtful = found[0];
  const auto docs_count = static_cast<irs::doc_id_t>(segment.Docs());
  auto all = irs::detail::MakeDocSet(doubtful.docs.get(), docs_count);
  const auto check = [&](const uint64_t* words, irs::doc_id_t begin,
                         irs::doc_id_t end) {
    size_t wrong = 0;
    for (auto doc = begin; doc != end; ++doc) {
      wrong += irs::CheckBit(words[doc / 64], doc % 64) != all.Contains(doc);
    }
    EXPECT_EQ(0, wrong) << begin << " " << end;
  };

  tests::geo::Random random{47};
  std::uniform_int_distribution<irs::doc_id_t> anywhere{0, docs_count - 1};
  for (int round = 0; round != 20; ++round) {
    irs::detail::DoubtfulRows rows{doubtful, docs_count, /*folds=*/nullptr};
    for (int step = 0; step != 30; ++step) {
      const auto one = anywhere(random);
      const auto other = anywhere(random);
      const auto begin = std::min(one, other);
      const auto end = std::max(one, other) + 1;
      if (const auto* words =
            rows.IfWorthListing(begin, end, [&] { return end - begin; })) {
        check(words, begin, end);
      }
    }
  }
  {
    irs::detail::DoubtfulRows rows{doubtful, docs_count, /*folds=*/nullptr};
    size_t listed = 0;
    for (irs::doc_id_t begin = 0; begin < docs_count; begin += 3000) {
      const auto end = std::min(begin + 100, docs_count);
      if (const auto* words =
            rows.IfWorthListing(begin, end, [&] { return end - begin; })) {
        check(words, begin, end);
        ++listed;
      }
    }
    EXPECT_LT(0, listed);
  }

  doubtful.cost_to_open = 100 * doubtful.cost_of_check;
  irs::detail::DoubtfulRows rows{doubtful, docs_count, /*folds=*/nullptr};
  EXPECT_FALSE(rows.IfWorthListing(0, 50, [] { return 50; }));
  EXPECT_TRUE(
    rows.IfWorthListing(50, docs_count, [&] { return docs_count - 50; }));
}

TEST_F(GeoFilterTest, LooksRoughlyWhereFewRowsAreAsked) {
  const auto texts = GridOfPoints();
  std::vector<Doc> docs;
  for (const auto& text : texts) {
    docs.push_back({text, text});
  }
  Write(docs);
  const auto filter = Around("LINESTRING(13.4 52.5, 13.424 52.524)", 30);
  const auto candidates = [&](uint32_t most_docs) {
    auto later = filter;
    later.mutable_options()->is_checked_later = true;
    irs::PrepareContext ctx;
    ctx.most_docs = most_docs;
    return later.PrepareSegment(_reader[0], ctx)->EstimateMatches();
  };
  const auto usual = candidates(std::numeric_limits<uint32_t>::max());
  EXPECT_EQ(usual, candidates(static_cast<uint32_t>(docs.size())));
  EXPECT_LT(2 * usual, candidates(1));

  const auto found = Find(filter);
  ASSERT_FALSE(found.empty());
  for (const bool is_near : {true, false}) {
    const auto wanted = absl::c_find_if(texts, [&](const std::string& text) {
      return found.contains(text) == is_near;
    });
    irs::BooleanFilter both;
    both.Add(irs::TermClause{.field = kName,
                             .term = irs::bstring{irs::ViewCast<irs::byte_type>(
                               std::string_view{*wanted})}},
             irs::Occur::Must);
    both.Add(std::make_unique<irs::GeoFilter>(filter), irs::Occur::Must);
    const auto checked = CheckOf(filter).checked;
    EXPECT_EQ(
      is_near ? std::set<std::string>{*wanted} : std::set<std::string>{},
      Find(both));
    EXPECT_GE(checked + 8, CheckOf(filter).checked);
  }
}

TEST_F(GeoFilterTest, ChecksTheStoredShape) {
  constexpr Doc kDocs[] = {
    {"same", "POINT(37.610235 55.709754)"},
    {"elsewhere", "POINT(37.605 55.707917)", "POINT(0 0)"},
    {"nothing", "POINT(37.607 55.709)", ""},
    {"missing", "POINT(37.606 55.709)", std::nullopt},
    {"empty", "POINT EMPTY"},
  };
  Write(kDocs);
  auto filter = Around(kRectangle, 0);
  EXPECT_EQ(std::set<std::string>{"same"}, Find(filter));
  EXPECT_GT(CheckOf(filter).without_shape, 0);

  filter.mutable_options()->is_checked_later = true;
  EXPECT_EQ((std::set<std::string>{"same", "elsewhere", "nothing", "missing"}),
            Find(filter));

  filter = Around("POINT(0 0)", 1);
  filter.mutable_options()->is_checked_later = true;
  filter.mutable_options()->marks = {StoredCells::Mark::Empty};
  EXPECT_EQ(std::set<std::string>{"empty"}, Find(filter));

  constexpr irs::field_id kAbsent = 3;
  filter = Around(kRectangle, 0);
  filter.mutable_options()->store_field_id = kAbsent;
  EXPECT_EQ(std::set<std::string>{}, Find(filter));
  EXPECT_EQ(0, CheckOf(filter).checked);

  auto takes_null = std::make_shared<Near>(kRectangle, 0);
  takes_null->matches_null = true;
  filter.mutable_options()->check = takes_null;
  EXPECT_EQ((std::set<std::string>{"same", "elsewhere", "nothing", "missing"}),
            Find(filter));
  EXPECT_EQ(0, takes_null->checked);
}

TEST_F(GeoFilterTest, FindsNothingWithoutItsField) {
  auto filter = Around(kRectangle, 0);
  filter.SetBoost(1.5);
  const tests::PreparedFilter empty{filter, irs::SegmentView::Empty()};
  EXPECT_TRUE(irs::QueryBuilder::IsEmpty(*empty.Query(0)));
  EXPECT_EQ(irs::kNoBoost, empty.Query(0)->Boost());

  Write(kPlaces);
  *filter.mutable_field_id() = 7;
  const tests::PreparedFilter other{filter, _reader};
  EXPECT_TRUE(irs::QueryBuilder::IsEmpty(*other.Query(0)));
}

TEST_F(GeoFilterTest, EveryMatchScoresItsBoost) {
  Write(kPlaces, 2);
  const irs::RawBoost by_boost;
  const irs::Unscored unscored;
  using Scores = std::map<std::string, irs::score_t>;
  auto filter = Around(kRectangle, 0);
  EXPECT_EQ((Scores{{"Q", 1.f}, {"R", 1.f}}), Score(filter, by_boost));
  filter.SetBoost(1.5);
  EXPECT_EQ((Scores{{"Q", 1.5f}, {"R", 1.5f}}), Score(filter, by_boost));
  filter.SetScorer(&unscored);
  EXPECT_EQ((Scores{{"Q", 0.f}, {"R", 0.f}}), Score(filter, by_boost));
}
