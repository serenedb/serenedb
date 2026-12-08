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

#include "iresearch/search/filters/geo_filter.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <s2/s2cap.h>
#include <s2/s2earth.h>
#include <s2/s2point_region.h>

#include <array>
#include <duckdb/common/types/string_type.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/detail/geo_parsers.hpp"
#include "iresearch/search/detail/geo_terms.hpp"
#include "iresearch/search/detail/make.hpp"
#include "iresearch/search/detail/make_query.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/queries/approx_query.hpp"
#include "iresearch/search/queries/geo_query.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/search/queries/query_builder_impl.tpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/geo/geo_params.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/memory.hpp"

namespace irs {
namespace {

using namespace irs::geo;

constexpr auto kSingletonCapEps = 2 * std::numeric_limits<double>::epsilon();

QueryBuilder::ptr MatchAll(const SegmentView& segment,
                           const PrepareContext& ctx) {
  return irs::All{ctx.memory.Account()}.PrepareSegment(segment, ctx);
}

inline S2Cap FromPoint(const S2Point& origin) noexcept {
  return S2Cap{origin, S1Angle::Radians(kSingletonCapEps)};
}

inline S2Cap FromPoint(S2Point origin, double distance) noexcept {
  return {origin, S1Angle::Radians(MetersToRadians(distance))};
}

struct GeoPlanBox {
  explicit GeoPlanBox(LocalBudget&& owner) noexcept
    : budget{std::move(owner)} {}

  LocalBudget budget;
  ArenaAllocator arena{budget};
  GeoPlan plan;
};

using GeoTerms = std::span<const duckdb::string_t>;

template<typename Cells>
GeoTerms PlanTerms(ArenaAllocator& arena,
                   const S2RegionTermIndexer::Options& options,
                   const Cells& cells, std::string_view prefix) {
  size_t count = 0;
  geo_terms::VisitCells(options, cells, [&](S2CellId, bool) { ++count; });
  std::span<duckdb::string_t> terms{arena.Allocate<duckdb::string_t>(count),
                                    count};
  auto* term = terms.data();
  const char marker = options.marker_character();
  std::array<char, duckdb::string_t::INLINE_LENGTH> inlined;
  geo_terms::VisitCells(options, cells, [&](S2CellId id, bool covering) {
    const auto size = geo_terms::TermSize(prefix, covering);
    auto* bytes =
      size <= inlined.size() ? inlined.data() : arena.Allocate<char>(size);
    geo_terms::WriteTerm(bytes, prefix, id, covering, marker);
    *term++ = duckdb::string_t{bytes, static_cast<uint32_t>(size)};
  });
  SDB_ASSERT(term == terms.data() + terms.size());
  return terms;
}

std::span<const duckdb::string_t> PathOf(
  ArenaAllocator& arena, const containers::TrackedStrings& path) {
  std::span<duckdb::string_t> out{arena.Allocate<duckdb::string_t>(path.size()),
                                  path.size()};
  absl::c_transform(path, out.begin(), [&](const duckdb::string_t& part) {
    return ArenaString(arena, part.AsView());
  });
  return out;
}

void Cells(GeoPlan& plan, GeoTerms terms, GeoAcceptor acceptor) {
  if (terms.empty()) {
    return;
  }
  plan.kind = GeoPlan::Kind::Cells;
  plan.terms = terms;
  plan.acceptor = acceptor;
}

QueryBuilder::ptr PrepareCells(const SegmentView& segment,
                               const PrepareContext& ctx, GeoTerms geo_terms,
                               const TermReader* reader) {
  SDB_ASSERT(!geo_terms.empty());

  auto local = ArenaAllocator{ctx.memory.Account()};
  std::span<std::string_view> sorted_terms{
    local.Allocate<std::string_view>(geo_terms.size()), geo_terms.size()};
  absl::c_transform(geo_terms, sorted_terms.begin(),
                    [](const duckdb::string_t& term) { return term.AsView(); });
  absl::c_sort(sorted_terms);
  SDB_ASSERT(absl::c_adjacent_find(sorted_terms) == sorted_terms.end());

  if (!reader) {
    return QueryBuilder::Empty(ctx.memory);
  }
  auto terms = reader->iterator(local);

  auto query = MakeArenaUnique<MultiTermQuery>(ctx.memory, ctx.memory, segment,
                                               kNoBoost, ScoreMergeType::Noop);
  auto& state = query->State();
  state.Prepare(reader);
  for (const auto term : sorted_terms) {
    if (!terms->seek(ViewCast<byte_type>(term))) {
      continue;
    }
    state.Push(terms->cookie(), kNoBoost);
  }

  PrepareContext cells = ctx;
  cells.needs_terms = ctx.KeepsTerms();
  cells.collector = nullptr;
  return MultiTermQuery::Finish(std::move(query), cells);
}

QueryBuilder::ptr MakeQuery(const SegmentView& segment,
                            const PrepareContext& ctx, const TermReader* reader,
                            score_t boost, const GeoFilterOptionsBase& options,
                            const GeoPlan& plan) {
  if (plan.kind != GeoPlan::Kind::Cells) {
    return QueryBuilder::Empty(ctx.memory);
  }
  auto cells = PrepareCells(segment, ctx, plan.terms, reader);
  if (!cells || cells->Kind() == QueryKind::Empty) {
    return QueryBuilder::Empty(ctx.memory);
  }
  const auto store_field_id = options.store_field_id;
  if (!field_limits::valid(store_field_id)) {
    auto query = MakeArenaUnique<ApproxQuery>(ctx.memory, segment,
                                              std::move(cells), boost);
    query->SetStats(ctx.Record());
    return query;
  }
  if (!segment.Column(store_field_id)) {
    return QueryBuilder::Empty(ctx.memory);
  }
  return std::visit(
    [&]<typename Parser, typename Acceptor>(
      Parser&& parser, const Acceptor& acceptor) -> QueryBuilder::ptr {
      auto query = MakeArenaUnique<GeoQuery<Parser, Acceptor>>(
        ctx.memory, segment, std::move(cells), store_field_id,
        std::move(parser), Acceptor{acceptor}, boost);
      query->SetStats(ctx.Record());
      return query;
    },
    ParserOf(options, ctx.memory, ctx.memory.Account()), plan.acceptor);
}

std::pair<S2Cap, bool> GetBound(BoundType type, S2Point origin,
                                double distance) {
  if (BoundType::Unbounded == type) {
    return {S2Cap::Full(), true};
  }

  return {(0. == distance ? FromPoint(origin) : FromPoint(origin, distance)),
          BoundType::Inclusive == type};
}

BooleanFilter ExcludeCentre(const GeoDistanceFilter& filter) {
  const auto alloc = filter.get_allocator();
  BooleanFilter root{alloc};
  auto excl = MakeTrackedObject<GeoDistanceFilter>(alloc);
  *excl->mutable_field_id() = filter.field_id();
  *excl->mutable_dict() = filter.dict();
  auto& opts = *excl->mutable_options();
  opts = filter.options();
  opts.plan.reset();
  opts.range.min = 0;
  opts.range.min_type = BoundType::Inclusive;
  opts.range.max = 0;
  opts.range.max_type = BoundType::Inclusive;
  root.Add(std::move(excl), Occur::MustNot);
  root.Add(MakeTrackedObject<All>(alloc), Occur::Must);
  return root;
}

void PlanOpenInterval(const GeoDistanceFilterOptions& options, bool greater,
                      ArenaAllocator& arena, GeoPlan& plan) {
  const auto& range = options.range;
  const auto& origin = options.origin;

  const auto [dist, type] =
    greater ? std::forward_as_tuple(range.min, range.min_type)
            : std::forward_as_tuple(range.max, range.max_type);

  S2Cap bound;

  bool incl = false;

  if (dist < 0.) {
    bound = greater ? S2Cap::Full() : S2Cap::Empty();
  } else if (0. == dist) {
    switch (type) {
      case BoundType::Unbounded:
        SDB_ASSERT(false);
        break;
      case BoundType::Inclusive:
        bound = greater ? S2Cap::Full() : FromPoint(origin);

        if (!bound.is_valid()) {
          return;
        }

        incl = true;
        break;
      case BoundType::Exclusive:
        if (greater) {
          plan.kind = GeoPlan::Kind::AllButCentre;
          return;
        }
        bound = S2Cap::Empty();
        break;
    }
  } else {
    std::tie(bound, incl) = GetBound(type, origin, dist);

    if (!bound.is_valid()) {
      return;
    }

    if (greater) {
      bound = bound.Complement();
    }
  }

  SDB_ASSERT(bound.is_valid());

  if (bound.is_full()) {
    plan.kind = GeoPlan::Kind::All;
    return;
  }

  if (bound.is_empty()) {
    return;
  }

  const auto terms =
    PlanTerms(arena, options.options,
              geo_terms::QueryCovering(options.options, bound), options.prefix);
  if (incl) {
    Cells(plan, terms, GeoDistanceAcceptor<true>{bound});
    return;
  }
  Cells(plan, terms, GeoDistanceAcceptor<false>{bound});
}

void PlanInterval(const GeoDistanceFilterOptions& options,
                  ArenaAllocator& arena, GeoPlan& plan) {
  const auto& range = options.range;
  SDB_ASSERT(BoundType::Unbounded != range.min_type);
  SDB_ASSERT(BoundType::Unbounded != range.max_type);

  if (range.max < 0.) {
    return;
  } else if (range.min < 0.) {
    PlanOpenInterval(options, false, arena, plan);
    return;
  }

  const bool min_incl = range.min_type == BoundType::Inclusive;
  const bool max_incl = range.max_type == BoundType::Inclusive;

  if (math::ApproxEquals(range.min, range.max)) {
    if (!min_incl || !max_incl) {
      return;
    }
  } else if (range.min > range.max) {
    return;
  }

  const auto& origin = options.origin;

  if (0. == range.max && 0. == range.min) {
    SDB_ASSERT(min_incl);
    SDB_ASSERT(max_incl);

    Cells(plan, PlanTerms(arena, options.options, origin, options.prefix),
          GeoDistanceAcceptor<false>{FromPoint(origin)});
    return;
  }

  auto min_bound = FromPoint(origin, range.min);
  auto max_bound = FromPoint(origin, range.max);

  if (!min_bound.is_valid() || !max_bound.is_valid()) {
    return;
  }

  S2RegionCoverer coverer(options.options);

  SDB_ASSERT(!min_bound.is_empty());
  SDB_ASSERT(!max_bound.is_empty());

  const auto ring = coverer.GetCovering(max_bound).Difference(
    coverer.GetInteriorCovering(min_bound));
  const auto terms =
    PlanTerms(arena, options.options,
              geo_terms::QueryCovering(options.options, ring), options.prefix);

  Resolve(min_incl, [&]<bool MinIncl>() {
    Resolve(max_incl, [&]<bool MaxIncl>() {
      Cells(plan, terms,
            GeoDistanceRangeAcceptor<MinIncl, MaxIncl>{min_bound, max_bound});
    });
  });
}

void PlanShape(const GeoFilterOptions& options, ArenaAllocator& arena,
               GeoPlan& plan) {
  const auto& shape = options.shape;
  if (shape.empty()) {
    return;
  }
  const auto terms =
    shape.type() == ShapeContainer::Type::S2Point
      ? PlanTerms(arena, options.options,
                  irs::utils::downCast<S2PointRegion>(*shape.region()).point(),
                  options.prefix)
      : PlanTerms(arena, options.options,
                  geo_terms::QueryCovering(options.options, *shape.region()),
                  {});
  switch (options.type) {
    case GeoFilterType::Intersects:
      Cells(plan, terms, GeoIntersectsAcceptor{&shape});
      return;
    case GeoFilterType::Contains:
      Cells(plan, terms, GeoContainsAcceptor{&shape});
      return;
    case GeoFilterType::IsContained:
      Cells(plan, terms, GeoIsContainedAcceptor{&shape});
      return;
  }
  SDB_ASSERT(false);
}

void PlanDistance(const GeoDistanceFilterOptions& options,
                  ArenaAllocator& arena, GeoPlan& plan) {
  const auto& range = options.range;
  const auto lower_bound = BoundType::Unbounded != range.min_type;
  const auto upper_bound = BoundType::Unbounded != range.max_type;
  if (!lower_bound && !upper_bound) {
    plan.kind = GeoPlan::Kind::All;
    return;
  }
  if (lower_bound && upper_bound) {
    PlanInterval(options, arena, plan);
    return;
  }
  PlanOpenInterval(options, lower_bound, arena, plan);
}

std::shared_ptr<const GeoPlan> PlanOnce(const auto& options, auto make,
                                        LocalBudget&& budget) {
  if (options.plan) {
    return options.plan;
  }
  const TrackedAllocator<> alloc{budget.Parent()};
  auto box = MakeTrackedShared<GeoPlanBox>(alloc, std::move(budget));
  make(options, box->arena, box->plan);
  auto* plan = &box->plan;
  return std::shared_ptr<const GeoPlan>{std::move(box), plan};
}

}  // namespace

GeoParser ParserOf(const GeoFilterOptionsBase& options, ArenaAllocator& arena,
                   TrackedAllocator<> alloc) {
  switch (options.stored) {
    case StoredType::Source:
      if (options.source_is_wkb) {
        return GeoParser{std::in_place_type<SourceWkbParser>};
      }
      if (options.source_is_point) {
        return GeoParser{std::in_place_type<SourcePointParser>,
                         PathOf(arena, options.point_latitude),
                         PathOf(arena, options.point_longitude), alloc};
      }
      return GeoParser{std::in_place_type<SourceJsonParser>, alloc};
    case StoredType::S2Region:
      return GeoParser{std::in_place_type<S2ShapeParser>, alloc};
    case StoredType::S2Point:
    case StoredType::S2Centroid:
      return GeoParser{std::in_place_type<S2PointParser>};
  }
  SDB_ASSERT(false);
  return GeoParser{std::in_place_type<SourceJsonParser>, alloc};
}

std::shared_ptr<const GeoPlan> PlanGeo(const GeoFilterOptions& options,
                                       LocalBudget budget) {
  return PlanOnce(options, PlanShape, std::move(budget));
}

std::shared_ptr<const GeoPlan> PlanGeo(const GeoDistanceFilterOptions& options,
                                       LocalBudget budget) {
  return PlanOnce(options, PlanDistance, std::move(budget));
}

QueryBuilder::ptr GeoFilter::PrepareSegment(const SegmentView& segment,
                                            const PrepareContext& ctx) const {
  return MakeQuery(segment, ctx, segment.Field(field_id(), dict()),
                   ctx.boost * GetBoost(), options(),
                   *PlanGeo(options(), LocalBudget{ctx.memory.Account()}));
}

PrepareCollector::ptr GeoFilter::MakeCollectorImpl(const Scorer* scorer,
                                                   StatsArena& stats,
                                                   uint32_t) const {
  return MakeArenaUnique<AllCollector>(stats.Arena(), scorer, stats);
}

QueryBuilder::ptr GeoDistanceFilter::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  auto sub_ctx = ctx;
  sub_ctx.Boost(GetBoost());
  const auto plan = PlanGeo(options(), LocalBudget{ctx.memory.Account()});
  switch (plan->kind) {
    case GeoPlan::Kind::All:
      return MatchAll(segment, sub_ctx);
    case GeoPlan::Kind::AllButCentre:
      return ExcludeCentre(*this).PrepareSegment(segment, sub_ctx);
    case GeoPlan::Kind::Empty:
    case GeoPlan::Kind::Cells:
      return MakeQuery(segment, sub_ctx, segment.Field(field_id(), dict()),
                       sub_ctx.boost, options(), *plan);
  }
  SDB_ASSERT(false);
  return QueryBuilder::Empty(ctx.memory);
}

PrepareCollector::ptr GeoDistanceFilter::MakeCollectorImpl(const Scorer* scorer,
                                                           StatsArena& stats,
                                                           uint32_t) const {
  return MakeArenaUnique<AllCollector>(stats.Arena(), scorer, stats);
}

namespace detail {

template<typename Family, typename Parser, typename Acceptor, typename Ctx>
typename Family::Result MakeQuery(const GeoQuery<Parser, Acceptor>& query,
                                  const Ctx& ctx) {
  return MakeKind<Family, GeoKind>(query, ctx);
}

}  // namespace detail
}  // namespace irs
