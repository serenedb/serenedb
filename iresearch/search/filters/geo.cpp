////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/search/filters/geo.hpp"

#include <absl/base/internal/endian.h>
#include <absl/hash/hash.h>
#include <s2/s2cell_id.h>

#include <algorithm>
#include <array>
#include <optional>
#include <utility>

#include "iresearch/analysis/numeric_term_encoding.hpp"
#include "iresearch/formats/column/geometry_reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/all.hpp"
#include "iresearch/search/queries/approx.hpp"
#include "iresearch/search/queries/geo.hpp"
#include "iresearch/search/queries/multiterm.hpp"
#include "iresearch/search/scorers/collectors.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

bool HoldsOnlyPoints(const SegmentView& segment, field_id shapes) {
  const auto* column = segment.Column(shapes);
  return column && duckdb::GeoType::IsGeo(column->Type()) &&
         duckdb::GeometryStats::GetTypes(column->MergedStatistics())
           .HasOnly(duckdb::GeometryType::POINT);
}

bool HoldsOnlyLonLat(const SegmentView& segment, field_id shapes) {
  const auto* column = segment.Column(shapes);
  if (!column || !duckdb::GeoType::IsGeo(column->Type())) {
    return false;
  }
  const auto& extent =
    duckdb::GeometryStats::GetExtent(column->MergedStatistics());
  return extent.x_min >= -180 && extent.x_max <= 180 && extent.y_min >= -90 &&
         extent.y_max <= 90;
}

namespace {

double CornersPerShape(const SegmentView& segment, field_id shapes) {
  const auto* column = segment.Column(shapes);
  const auto* geometry = column ? column->ShreddedGeometry() : nullptr;
  return geometry ? geometry->CornersPerRow() : 1;
}

using NumberTerm = std::array<byte_type, sizeof(uint64_t)>;

bytes_view TermOf(uint64_t number, NumberTerm& term) noexcept {
  return numeric_utils::EncodeNumericTerm(term.data(), number);
}

struct FoundRows {
  QueryBuilder::ptr all;
  QueryBuilder::ptr doubtful;
  double cost_to_open = 0;
  double cost_of_check = 0;
};

FoundRows FindRows(const SegmentView& segment, const PrepareContext& ctx,
                   const GeoFilterOptions& options, const TermReader* reader) {
  if (!reader) {
    return {.all = QueryBuilder::Empty()};
  }
  const auto begin = [&] {
    auto query =
      std::make_unique<MultiTermQuery>(segment, kNoBoost, ScoreMergeType::Noop);
    query->State().Prepare(reader);
    return query;
  };
  constexpr uint64_t kWorthKnowing = 1024;
  constexpr uint32_t kTinyList = 2;
  constexpr double kCostOfList = 32;
  constexpr double kCostOfCorner = 16;
  constexpr double kCostOfScattered = 16;
  const bool points_only = HoldsOnlyPoints(segment, options.store_field_id);
  const geo::SearchedRows rows{
    .points_only = points_only,
    .roughly = ctx.roughly,
    .match_inside =
      (!options.is_checked_later || ctx.doubtful) &&
      (options.match_inside == MatchInside::Shapes ||
       (options.match_inside == MatchInside::Points && points_only)),
    .corners = CornersPerShape(segment, options.store_field_id),
    .threads = static_cast<double>(ctx.workers),
    .share_to_check = std::min(
      kCostOfScattered * ctx.most_docs / static_cast<double>(segment.Docs()),
      1.0),
    .least_inside =
      std::max<uint64_t>(segment.Docs(), reader->size()) / kWorthKnowing};
  const auto region = options.cells->Open(points_only);
  CellLists lists{*reader};
  const auto found = options.cells->Cover(
    *region, rows,
    [&](const geo::NumberRange& range) { return lists.EstimateRows(range); });
  auto all = begin();
  auto doubtful =
    absl::c_any_of(found, [](const auto& cells) { return cells.are_inside; })
      ? begin()
      : nullptr;
  size_t lists_to_open = 0;
  const auto take = [&](const PostingMeta& posting, bool are_inside) {
    all->State().Push(posting, kNoBoost);
    if (doubtful && !are_inside) {
      doubtful->State().Push(posting, kNoBoost);
      lists_to_open += posting.docs_count > kTinyList;
    }
  };
  for (const auto mark : options.marks) {
    lists.ReadMarked(mark, take);
  }
  const auto usual_end =
    region->EffortFor(rows).joins_ends ? RangeEnd::Joined : RangeEnd::Exact;
  bool are_joined = false;
  for (size_t at = 0; at != found.size(); ++at) {
    const auto& cells = found[at];
    const bool goes_on_before = at != 0 && found[at - 1].Touches(cells);
    const bool goes_on_after =
      at + 1 != found.size() && cells.Touches(found[at + 1]);
    are_joined |= lists.Read(
      cells,
      {.from = goes_on_before ? RangeEnd::Joined : usual_end,
       .to = goes_on_after ? RangeEnd::Joined : usual_end},
      [&](S2CellId cell) { return region->MayMeet(cell); }, take);
  }
  PrepareContext of_cells = ctx;
  of_cells.needs_terms = ctx.KeepsTerms();
  of_cells.collector = nullptr;
  const auto finish = [&](std::unique_ptr<MultiTermQuery> query) {
    if (are_joined) {
      query->State().MarkRangePostings();
    }
    return MultiTermQuery::Finish(std::move(query), of_cells);
  };
  return {.all = finish(std::move(all)),
          .doubtful = doubtful ? finish(std::move(doubtful)) : nullptr,
          .cost_to_open = kCostOfList * static_cast<double>(lists_to_open),
          .cost_of_check = kCostOfCorner * std::max(rows.corners, 1.0)};
}

}  // namespace

uint64_t CellLists::EstimateRows(const geo::NumberRange& range) {
  constexpr uint64_t kBetweenCells = 1;
  const auto start = range.first == _next + kBetweenCells ? _next : range.first;
  _next = range.last + 1;
  return _rows_per_term * _terms->TermsBetween(PlaceOf(start), PlaceOf(_next));
}

TermEstimator::Place CellLists::PlaceOf(uint64_t number) {
  SDB_ASSERT(number != 0);
  auto& known = _known[absl::HashOf(number) % _known.size()];
  if (known.number != number) {
    NumberTerm term;
    known = {.number = number, .place = _terms->Find(TermOf(number, term))};
  }
  return known.place;
}

void CellLists::ReadMarked(geo::StoredCells::Mark mark, Take take) const {
  NumberTerm term;
  if (const auto posting =
        _numbers.Lookup(TermOf(geo::StoredCells::NumberOf(mark), term));
      posting.docs_count != 0) {
    take(posting, /*are_inside=*/false);
  }
}

void CellLists::ReadOneByOne(bytes_view from, bytes_view to, TakeTerm take) {
  if (!_one_by_one) {
    _one_by_one = _numbers.iterator();
  }
  auto& terms = *_one_by_one;
  for (bool found = terms.seek_ge(from) != SeekResult::End;
       found && (to.empty() || terms.value() < to); found = terms.next()) {
    take(terms.value(), terms.cookie());
  }
}

bool CellLists::Read(const geo::FoundCells& cells, const RangeEnds& ends,
                     Wants wants, Take take) {
  const auto& range = cells.numbers;
  const auto take_wanted = [&](bytes_view number, const PostingMeta& posting) {
    if (wants(S2CellId{absl::big_endian::Load64(number.data())})) {
      take(posting, /*are_inside=*/false);
    }
    return true;
  };
  NumberTerm first;
  const auto from = TermOf(range.first, first);
  if (range.first == range.last) {
    if (const auto posting = _numbers.Lookup(from); posting.docs_count != 0) {
      take_wanted(from, posting);
    }
    return false;
  }
  std::optional<uint64_t> expected;
  const auto holds_crowd = [&](bytes_view start, bytes_view end,
                               uint64_t rows) {
    constexpr uint64_t kMany = 1024;
    constexpr uint64_t kPartOfRange = 4;
    constexpr uint64_t kTooManyPerTerm = 8;
    if (rows <= kMany) {
      return false;
    }
    if (!expected) {
      expected = EstimateRows(range);
    }
    return rows > *expected / kPartOfRange &&
           rows > kTooManyPerTerm * _rows_per_term *
                    _terms->TermsBetween(
                      _terms->Find(start),
                      end.empty() ? _terms->End() : _terms->Find(end));
  };
  NumberTerm after;
  const auto to = TermOf(range.last + 1, after);
  constexpr uint64_t kJoinedAtLeast = 64;
  if (!cells.are_inside && cells.rows < kJoinedAtLeast &&
      ends.from == RangeEnd::Exact && ends.to == RangeEnd::Exact) {
    ReadOneByOne(from, to, take_wanted);
    return false;
  }
  return _numbers.CoverRange(
    from, to, ends,
    [&](bytes_view number, const PostingMeta& posting) {
      if (!cells.are_inside) {
        return take_wanted(number, posting);
      }
      take(posting, /*are_inside=*/true);
      return true;
    },
    [&](bytes_view start, bytes_view end, const PostingMeta& posting) {
      const bool begins_before = start < from;
      const bool ends_after = end.empty() || to < end;
      if (begins_before && posting.doc_start == _beyond.doc_start &&
          posting.docs_count == _beyond.docs_count) {
        return true;
      }
      if (ends_after) {
        _beyond = posting;
      }
      const bool are_inside = cells.are_inside && !begins_before && !ends_after;
      if (are_inside || !holds_crowd(start, end, posting.docs_count)) {
        take(posting, are_inside);
        return true;
      }
      ReadOneByOne(start, end, take_wanted);
      return true;
    });
}

QueryBuilder::ptr GeoFilter::PrepareSegment(const SegmentView& segment,
                                            const PrepareContext& ctx) const {
  const auto& own = options();
  auto [all, doubtful, cost_to_open, cost_of_check] =
    own.ChecksEveryRow() || (own.cells->ReadsLonLat() &&
                             !HoldsOnlyLonLat(segment, own.store_field_id))
      ? FoundRows{.all = irs::All{}.PrepareSegment(segment, ctx)}
      : FindRows(segment, ctx, own, segment.Field(field_id(), dict()));
  if (!all || all->Kind() == QueryKind::Empty) {
    return QueryBuilder::Empty();
  }
  const auto boost = ctx.boost * GetBoost();
  if (own.is_checked_later) {
    if (doubtful && ctx.doubtful) {
      ctx.doubtful->emplace_back(this, std::move(doubtful), cost_to_open,
                                 cost_of_check);
    }
    auto query = std::make_unique<ApproxQuery>(segment, std::move(all), boost);
    query->SetStats(ctx.Record());
    return query;
  }
  SDB_ASSERT(own.check);
  auto query = std::make_unique<GeoQuery>(
    segment, std::move(all),
    DoubtfulDocs{this, std::move(doubtful), cost_to_open, cost_of_check},
    own.store_field_id, own.check, boost);
  query->SetStats(ctx.Record());
  return query;
}

}  // namespace irs
