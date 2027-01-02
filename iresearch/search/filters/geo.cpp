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

uint64_t NumberOf(bytes_view term) noexcept {
  SDB_ASSERT(term.size() == sizeof(uint64_t));
  return absl::big_endian::Load64(term.data());
}

struct FoundLists {
  struct List {
    PostingMeta posting;
    bool are_inside;
  };

  void Read(std::span<const geo::FoundCells> found,
            const geo::NumberRange& reach, CellLists& from,
            geo::CellRegion& region, RangeEnd usual_end, bool by_key,
            bool match_inside) {
    for (size_t at = 0; at != found.size(); ++at) {
      const auto& cells = found[at];
      const bool goes_on_before =
        !by_key && at != 0 && found[at - 1].Touches(cells);
      const bool goes_on_after =
        !by_key && at + 1 != found.size() && cells.Touches(found[at + 1]);
      are_joined |= from.Read(
        cells, reach,
        {.from = goes_on_before ? RangeEnd::Joined : usual_end,
         .to = goes_on_after ? RangeEnd::Joined : usual_end},
        by_key,
        [&](std::span<const S2CellId> keys, geo::CellPlace* places) {
          region.LocateKeys(keys, places);
        },
        [&](const PostingMeta& posting, bool are_inside) {
          are_inside &= match_inside;
          certain_rows += are_inside ? posting.docs_count : 0;
          lists.push_back({posting, are_inside});
        });
    }
  }

  std::vector<List> lists;
  uint64_t certain_rows = 0;
  bool are_joined = false;
};

struct FoundRows {
  QueryBuilder::ptr all;
  QueryBuilder::ptr doubtful;
  std::optional<uint64_t> certain;
  double cost_to_open = 0;
  bool are_marked = false;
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
  constexpr double kCostOfScattered = 16;
  constexpr double kCostOfFound = 1.0 / 16;
  const auto scattered = kCostOfScattered * ctx.passing_share;
  const bool points_only = HoldsOnlyPoints(segment, options.store_field_id);
  const geo::SearchedRows rows{
    .points_only = points_only,
    .roughly = ctx.roughly,
    .match_inside = options.match_inside && scattered >= kCostOfFound &&
                    (!options.is_checked_later || ctx.doubtful),
    .corners = CornersPerShape(segment, options.store_field_id),
    .share_to_check = std::min(
      {kCostOfScattered * ctx.most_docs / static_cast<double>(segment.Docs()),
       kCostOfFound + scattered, 1.0}),
    .least_inside =
      std::max<uint64_t>(segment.Docs(), reader->size()) / kWorthKnowing};
  struct Reader {
    std::unique_ptr<geo::CellRegion> region;
    CellLists lists;
  };
  const auto open = [&] {
    return std::make_unique<Reader>(options.cells->Open(points_only),
                                    CellLists{*reader});
  };
  auto first = open();
  const auto count_rows = [](Reader& own) {
    return [&lists = own.lists](const geo::NumberRange& range) {
      return lists.EstimateRows(range);
    };
  };
  auto cover = options.cells->Cover(*first->region, rows, count_rows(*first));
  const size_t threads = ctx.client ? ctx.workers : 1;
  constexpr size_t kLeastAlone = 8;
  constexpr size_t kPartsPerThread = 4;
  constexpr uint64_t kWorkPerThread = 64;
  cover.Refine(
    *first->region, count_rows(*first),
    threads > 1 ? std::max(kLeastAlone, threads) : geo::CellCover::kMostSplits);
  const auto searchers =
    threads > 1 ? std::min<size_t>(threads, cover.WorkLeft() / kWorkPerThread)
                : 1;
  std::vector<geo::CellCover> parts;
  if (searchers > 1) {
    parts = std::move(cover).Divide(kPartsPerThread * searchers);
  } else {
    parts.push_back(std::move(cover));
  }
  const auto effort = first->region->EffortFor(rows);
  const auto docs_per_part =
    static_cast<double>(segment.Docs()) / static_cast<double>(parts.size());
  std::vector<std::unique_ptr<Reader>> readers(parts.size());
  readers.front() = std::move(first);
  std::vector<FoundLists> found(parts.size());
  const auto read = [&](size_t part, size_t worker) {
    auto& own = readers[worker];
    if (!own) {
      own = open();
    }
    auto& cells = parts[part];
    cells.Refine(*own->region, count_rows(*own));
    constexpr double kDocsPerKey = 32;
    const bool by_key =
      effort.decides_keys && kDocsPerKey * cells.UnsureRows() <= docs_per_part;
    const auto reach = cells.Reach();
    found[part].Read(
      std::move(cells).Take(by_key), reach, own->lists, *own->region,
      effort.joins_ends && !by_key ? RangeEnd::Joined : RangeEnd::Exact, by_key,
      rows.match_inside);
  };
  if (parts.size() == 1) {
    read(0, 0);
  } else {
    auto workers = QueryWorkers(*ctx.client);
    workers.width = std::min(workers.width, searchers);
    ParallelFor(workers, parts.size(), read);
  }
  auto all = begin();
  size_t lists = 0;
  uint64_t certain_rows = 0;
  for (const auto& part : found) {
    lists += part.lists.size();
    certain_rows += part.certain_rows;
  }
  auto doubtful = certain_rows != 0 ? begin() : nullptr;
  all->State().Terms().reserve(lists);
  if (doubtful) {
    doubtful->State().Terms().reserve(lists);
  }
  size_t lists_to_open = 0;
  const auto take = [&](const PostingMeta& posting, bool are_inside) {
    if (!doubtful || are_inside) {
      all->State().Push(posting, kNoBoost);
      return;
    }
    all->State().PushMarked(posting, kNoBoost);
    doubtful->State().Push(posting, kNoBoost);
    lists_to_open += posting.docs_count > kTinyList;
  };
  for (const auto mark : options.marks) {
    readers.front()->lists.ReadMarked(mark, take);
  }
  bool some_apart = false;
  if (doubtful && !points_only) {
    readers.front()->lists.ReadMarked(
      geo::StoredCells::Mark::Apart, [&](const PostingMeta& posting, bool) {
        doubtful->State().Push(posting, kNoBoost);
        ++lists_to_open;
        some_apart = true;
      });
  }
  bool are_joined = false;
  for (const auto& part : found) {
    are_joined |= part.are_joined;
    for (const auto& [posting, are_inside] : part.lists) {
      take(posting, are_inside);
    }
  }
  PrepareContext of_cells = ctx;
  of_cells.needs_terms = ctx.KeepsTerms();
  of_cells.collector = nullptr;
  const auto finish = [&](std::unique_ptr<MultiTermQuery> query,
                          bool prefetches) {
    if (are_joined) {
      query->State().MarkRangePostings();
    }
    return MultiTermQuery::Finish(std::move(query), of_cells, prefetches);
  };
  const bool are_marked = doubtful && !some_apart;
  const bool are_counted =
    reader->single_valued && segment.LiveDocs() == segment.Docs();
  return {.all = finish(std::move(all), /*prefetches=*/true),
          .doubtful = doubtful
                        ? finish(std::move(doubtful), /*prefetches=*/false)
                        : nullptr,
          .certain = are_counted ? std::optional{certain_rows} : std::nullopt,
          .cost_to_open = kCostOfList * static_cast<double>(lists_to_open),
          .are_marked = are_marked};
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

void CellLists::ReadKeys(const geo::NumberRange& range, OnKeys on_keys) {
  NumberTerm first;
  NumberTerm after;
  ReadKeys(TermOf(range.first, first), TermOf(range.last + 1, after), on_keys);
}

void CellLists::ReadKeys(bytes_view from, bytes_view to, OnKeys on_keys) {
  if (!_one_by_one) {
    _one_by_one = _numbers.iterator();
  }
  auto& terms = *_one_by_one;
  size_t count = 0;
  for (bool found = terms.seek_ge(from) != SeekResult::End;
       found && (to.empty() || terms.value() < to); found = terms.next()) {
    const S2CellId key{NumberOf(terms.value())};
    if (!key.is_valid()) {
      break;
    }
    _keys[count] = key;
    _postings[count] = terms.cookie();
    if (++count == kKeysAtOnce) {
      on_keys(_keys, _postings);
      count = 0;
    }
  }
  if (count != 0) {
    on_keys(std::span{_keys}.first(count), std::span{_postings}.first(count));
  }
}

bool CellLists::Read(const geo::FoundCells& cells,
                     const geo::NumberRange& reach, const RangeEnds& ends,
                     bool by_key, Locate locate, Take take) {
  const geo::NumberRange range{std::max(cells.numbers.first, _joined_to),
                               cells.numbers.last};
  if (range.first > range.last) {
    return false;
  }
  const auto take_at = [&](geo::CellPlace place, S2CellId key,
                           const PostingMeta& posting) {
    if (place == geo::CellPlace::Outside) {
      return;
    }
    const bool is_inside = place == geo::CellPlace::Inside;
    if (is_inside) {
      _certain_to = key.id() + 1;
    }
    take(posting, is_inside);
  };
  const auto take_keys = [&](std::span<const S2CellId> keys,
                             std::span<const PostingMeta> postings) {
    std::array<geo::CellPlace, kKeysAtOnce> places;
    if (!cells.are_inside) {
      locate(keys, places.data());
    }
    for (size_t at = 0; at != keys.size(); ++at) {
      take_at(cells.are_inside ? geo::CellPlace::Inside : places[at], keys[at],
              postings[at]);
    }
  };
  const auto take_key = [&](bytes_view term, const PostingMeta& posting) {
    const S2CellId key{NumberOf(term)};
    if (!key.is_valid()) {
      return true;
    }
    auto place = geo::CellPlace::Inside;
    if (!cells.are_inside) {
      locate({&key, 1}, &place);
    }
    take_at(place, key, posting);
    return true;
  };
  NumberTerm first;
  const auto from = TermOf(range.first, first);
  if (range.first == range.last) {
    if (const auto posting = _numbers.Lookup(from); posting.docs_count != 0) {
      take_key(from, posting);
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
  if (!cells.are_inside && (by_key || cells.rows < kJoinedAtLeast) &&
      ends.from == RangeEnd::Exact && ends.to == RangeEnd::Exact) {
    ReadKeys(from, to, take_keys);
    return false;
  }
  return _numbers.CoverRange(
    from, to, ends, take_key,
    [&](bytes_view start, bytes_view end, const PostingMeta& posting) {
      const uint64_t begins = NumberOf(start);
      const uint64_t goes_to =
        end.empty() ? std::numeric_limits<uint64_t>::max() : NumberOf(end);
      if (cells.are_inside && range.first <= begins &&
          goes_to <= range.last + 1) {
        _certain_to = goes_to;
        take(posting, /*are_inside=*/true);
        return true;
      }
      const bool is_alone = std::max(_certain_to, reach.first) <= begins &&
                            goes_to - 1 <= reach.last;
      if (!is_alone || holds_crowd(start, end, posting.docs_count)) {
        ReadKeys(std::max(start, from), end.empty() ? to : std::min(end, to),
                 take_keys);
        return true;
      }
      _joined_to = goes_to;
      take(posting, /*are_inside=*/false);
      return true;
    });
}

QueryBuilder::ptr GeoFilter::PrepareSegment(const SegmentView& segment,
                                            const PrepareContext& ctx) const {
  const auto& own = options();
  auto [all, doubtful, certain, cost_to_open, are_marked] =
    own.ChecksEveryRow() || (own.cells->ReadsLonLat() &&
                             !HoldsOnlyLonLat(segment, own.store_field_id))
      ? FoundRows{.all = irs::All{}.PrepareSegment(segment, ctx)}
      : FindRows(segment, ctx, own, segment.Field(field_id(), dict()));
  if (!all || all->Kind() == QueryKind::Empty) {
    return QueryBuilder::Empty();
  }
  constexpr double kCostOfCorner = 16;
  constexpr double kCostOfPoint = 64;
  constexpr double kCostOfShape = 1024;
  constexpr double kLargerInDoubt = 3;
  const auto corners = CornersPerShape(segment, own.store_field_id);
  DoubtfulDocs unsure{
    .filter = this,
    .found = nullptr,
    .docs = std::move(doubtful),
    .certain = certain,
    .marked_in = are_marked ? all.get() : nullptr,
    .cost_to_open = cost_to_open,
    .cost_of_fetch = corners > 1 ? kCostOfShape : kCostOfPoint,
    .cost_of_check =
      kCostOfCorner * (corners > 1 ? kLargerInDoubt * corners : 1),
  };
  const auto boost = ctx.boost * GetBoost();
  if (own.is_checked_later) {
    auto query = std::make_unique<ApproxQuery>(segment, std::move(all), boost);
    query->SetStats(ctx.Record());
    if (ctx.doubtful) {
      unsure.found = query.get();
      ctx.doubtful->push_back(std::move(unsure));
    }
    return query;
  }
  SDB_ASSERT(own.check);
  auto query =
    std::make_unique<GeoQuery>(segment, std::move(all), std::move(unsure),
                               own.store_field_id, own.check, boost);
  query->SetStats(ctx.Record());
  return query;
}

}  // namespace irs
