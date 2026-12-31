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

#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/tokenizers/geo.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/scorers/raw_boost.hpp"
#include "iresearch/search/scorers/unscored.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/shape_text_reader.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/search/filters/test_case_base.hpp"
#include "tests/iresearch/search/search_fields.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::geo::Globe;
using irs::geo::StoredCells;

constexpr irs::field_id kName = 1;
constexpr irs::field_id kGeo = 2;

const Globe kGlobe{irs::geo::Spheroid{6378137, 1 / 298.257223563}};

struct GeoField {
  irs::field_id Id() const noexcept { return kGeo; }
  irs::IndexFeatures GetIndexFeatures() const noexcept {
    return irs::IndexFeatures::None;
  }
  irs::analysis::Tokenizer& GetTokens() const { return *tokenizer; }
  std::string_view Value() const noexcept { return value; }
  bool Write(duckdb::WriteStream& out) const {
    out.WriteData(reinterpret_cast<const irs::byte_type*>(value.data()),
                  value.size());
    return true;
  }

  irs::analysis::Tokenizer::ptr tokenizer{
    irs::analysis::GeoJsonTokenizer::Make({}, tests::MakeCtx())};
  std::string value;
};

class Near final : public irs::GeoCheck {
 public:
  Near(std::string text, double distance)
    : _text{std::move(text)}, _distance{distance} {}

  std::unique_ptr<Worker> Start() const final {
    return std::make_unique<NearWorker>(*this);
  }
  bool Equals(const GeoCheck& other) const final {
    const auto& near = static_cast<const Near&>(other);
    return near._text == _text && near._distance == _distance;
  }

  mutable size_t checked = 0;
  mutable size_t without_shape = 0;

 private:
  class NearWorker final : public Worker {
   public:
    explicit NearWorker(const Near& near) : _near{near} {
      EXPECT_TRUE(Read(near._text, _wanted));
    }

    void Check(std::span<const irs::bytes_view> texts, bool* matches) final {
      for (size_t i = 0; i != texts.size(); ++i) {
        ++_near.checked;
        _near.without_shape += texts[i].data() == nullptr;
        matches[i] = Read(irs::ViewCast<char>(texts[i]), _found) &&
                     _distances.Within(kGlobe, _wanted, _found, _near._distance,
                                       /*use_spheroid=*/true);
      }
    }

   private:
    bool Read(std::string_view text, irs::geo::GlobeShape& shape) {
      const auto blob = _reader.Read(text, _heap);
      if (blob) {
        shape.Read(irs::geo::GeometryRow{*blob});
      }
      return blob.has_value();
    }

    const Near& _near;
    irs::geo::ShapeTextReader _reader{{}};
    duckdb::StringHeap _heap;
    irs::geo::GlobeShape _wanted;
    irs::geo::GlobeShape _found;
    irs::geo::GlobeDistance _distances;
  };

  std::string _text;
  double _distance;
};

irs::geo::CellSearch::ptr CellsNear(std::string_view text, double distance) {
  duckdb::StringHeap heap;
  const auto shape = irs::geo::ShapeTextReader{{}}.Read(text, heap);
  EXPECT_TRUE(shape);
  return irs::geo::CellSearch::OnGlobe(
    irs::geo::GeoOptions{}.Cells(/*points_only=*/false),
    irs::geo::GeometryRow{*shape}, irs::geo::Extent::Shape,
    kGlobe.ReachOf(distance, /*use_spheroid=*/true));
}

irs::GeoFilter Around(std::string_view text, double distance) {
  irs::GeoFilter filter;
  *filter.mutable_field_id() = kGeo;
  auto& options = *filter.mutable_options();
  options.cells = CellsNear(text, distance);
  const auto markers = options.cells->Markers();
  options.markers.assign(markers.begin(), markers.end());
  options.store_field_id = kGeo;
  options.check = std::make_shared<Near>(std::string{text}, distance);
  return filter;
}

struct Doc {
  std::string_view name;
  std::string_view shape;
  std::optional<std::string_view> stored = shape;
};

constexpr Doc kPlaces[] = {
  {"A", "[37.615895, 55.7039]"},   {"B", "[37.615315, 55.703915]"},
  {"C", "[37.61509, 55.703537]"},  {"D", "[37.614183, 55.703806]"},
  {"E", "[37.613792, 55.704405]"}, {"F", "[37.614956, 55.704695]"},
  {"G", "[37.616297, 55.704831]"}, {"H", "[37.617053, 55.70461]"},
  {"I", "[37.61582, 55.704459]"},  {"J", "[37.614634, 55.704338]"},
  {"K", "[37.613121, 55.704193]"}, {"L", "[37.614135, 55.703298]"},
  {"M", "[37.613663, 55.704002]"}, {"N", "[37.616522, 55.704235]"},
  {"O", "[37.615508, 55.704172]"}, {"P", "[37.614629, 55.704081]"},
  {"Q", "[37.610235, 55.709754]"}, {"R", "[37.605, 55.707917]"},
  {"S", "[37.545776, 55.722083]"}, {"T", "[37.559509, 55.715895]"},
  {"U", "[37.701645, 55.832144]"}, {"V", "[37.73735, 55.816715]"},
  {"W", "[37.75589, 55.798193]"},  {"X", "[37.659073, 55.843711]"},
  {"Y", "[37.778549, 55.823659]"}, {"Z", "[37.729797, 55.853733]"},
};

constexpr std::string_view kRectangle =
  R"({"type":"Polygon","coordinates":[[[37.602682,55.706853],
      [37.613025,55.706853],[37.613025,55.711906],[37.602682,55.711906],
      [37.602682,55.706853]]]})";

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
        geo.value = docs[at].shape;
        auto doc = writer.Insert();
        ASSERT_TRUE(tests::InsertField(doc, name));
        ASSERT_TRUE(tests::InsertField(doc, geo));
        tests::StoreFieldAt(*doc.Columns(), kName, doc.DocId(), name);
        if (docs[at].stored) {
          geo.value = *docs[at].stored;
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

const Near& CheckOf(const irs::GeoFilter& filter) {
  return static_cast<const Near&>(*filter.options().check);
}

}  // namespace

TEST_F(GeoFilterTest, Compares) {
  const auto filter = Around("[1,2]", 5);
  EXPECT_EQ(irs::Type<irs::GeoFilter>::id(), filter.type());
  EXPECT_EQ(irs::kNoBoost, filter.GetBoost());
  EXPECT_EQ(filter, Around("[1,2]", 5));
  EXPECT_NE(filter, Around("[1,2]", 6));
  EXPECT_NE(filter, Around("[1,3]", 5));

  auto other = Around("[1,2]", 5);
  other.SetBoost(1.5);
  EXPECT_NE(filter, other);
  EXPECT_TRUE(filter.SameClause(other));
  *other.mutable_field_id() = kName;
  EXPECT_NE(filter, other);

  auto unchecked = Around("[1,2]", 5);
  unchecked.mutable_options()->check = nullptr;
  EXPECT_NE(filter, unchecked);
  EXPECT_NE(unchecked, filter);

  auto everywhere = Around("[1,2]", 5);
  everywhere.mutable_options()->cells = nullptr;
  EXPECT_NE(filter, everywhere);

  auto marked = Around("[1,2]", 5);
  marked.mutable_options()->markers.push_back(
    irs::geo::StoredCells::kNothingTerm);
  EXPECT_NE(filter, marked);
}

TEST_F(GeoFilterTest, FindsWhatItsCheckAccepts) {
  Write(kPlaces, 2);
  EXPECT_EQ((std::set<std::string>{"Q", "R"}), Find(Around(kRectangle, 0)));
  EXPECT_EQ((std::set<std::string>{"A", "I", "N", "O"}),
            Find(Around("[37.61588, 55.70417]", 45)));
  EXPECT_EQ(std::set<std::string>{}, Find(Around("[0, 0]", 1000)));

  for (const double distance : {10.0, 300.0, 5000.0, 2e4, 1e7}) {
    const auto filter = Around("[37.607768, 55.70892]", distance);
    auto everywhere = filter;
    everywhere.mutable_options()->cells = nullptr;
    EXPECT_EQ(Find(filter), Find(everywhere)) << distance;
    EXPECT_LE(CheckOf(filter).checked, CheckOf(everywhere).checked);
  }
}

TEST_F(GeoFilterTest, ChecksOnlyWhatIsNear) {
  Write(kPlaces);
  const auto filter = Around("[37.545776, 55.722083]", 10);
  EXPECT_EQ(std::set<std::string>{"S"}, Find(filter));
  EXPECT_LE(CheckOf(filter).checked, 8);
}

TEST_F(GeoFilterTest, ChecksTheStoredShape) {
  constexpr Doc kDocs[] = {
    {"same", "[37.610235, 55.709754]"},
    {"elsewhere", "[37.605, 55.707917]", "[0, 0]"},
    {"nothing", "[37.607, 55.709]", ""},
    {"missing", "[37.606, 55.709]", std::nullopt},
    {"no shape", "{}", "{}"},
  };
  Write(kDocs);
  auto filter = Around(kRectangle, 0);
  EXPECT_EQ(std::set<std::string>{"same"}, Find(filter));
  EXPECT_GT(CheckOf(filter).without_shape, 0);

  filter.mutable_options()->is_checked_later = true;
  EXPECT_EQ((std::set<std::string>{"same", "elsewhere", "nothing", "missing"}),
            Find(filter));

  filter = Around("[0, 0]", 1);
  filter.mutable_options()->is_checked_later = true;
  filter.mutable_options()->markers = {StoredCells::kNoShapeTerm};
  EXPECT_EQ(std::set<std::string>{"no shape"}, Find(filter));

  constexpr irs::field_id kAbsent = 3;
  filter = Around(kRectangle, 0);
  filter.mutable_options()->store_field_id = kAbsent;
  EXPECT_EQ(std::set<std::string>{}, Find(filter));
  EXPECT_EQ(CheckOf(filter).without_shape, CheckOf(filter).checked);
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
