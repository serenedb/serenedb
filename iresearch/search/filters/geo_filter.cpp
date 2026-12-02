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

#include <absl/base/internal/endian.h>
#include <s2/s2cap.h>
#include <s2/s2earth.h>
#include <s2/s2point_region.h>

#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>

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
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/geo/geo_params.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/query_memory.hpp"

namespace irs {
namespace {

using namespace irs::geo;

constexpr auto kSingletonCapEps = 2 * std::numeric_limits<double>::epsilon();

QueryBuilder::ptr MatchAll(const SegmentView& segment,
                           const PrepareContext& ctx) {
  return irs::All{}.PrepareSegment(segment, ctx);
}

inline S2Cap FromPoint(const S2Point& origin) noexcept {
  return S2Cap{origin, S1Angle::Radians(kSingletonCapEps)};
}

inline S2Cap FromPoint(S2Point origin, double distance) noexcept {
  return {origin, S1Angle::Radians(MetersToRadians(distance))};
}

struct GeoPlanBox {
  LocalBudget budget;
  GeoPlan plan{
    .terms = TrackedVector<TrackedString>{TrackedAllocator<>{budget}},
  };
};

TrackedAllocator<char> TermsAllocator(const GeoPlan& plan) {
  return plan.terms.get_allocator();
}

void Cells(GeoPlan& plan, TrackedVector<TrackedString> terms,
           GeoAcceptor acceptor) {
  if (terms.empty()) {
    return;
  }
  plan.kind = GeoPlan::Kind::Cells;
  plan.terms = std::move(terms);
  plan.acceptor = acceptor;
}

QueryBuilder::ptr PrepareCells(const SegmentView& segment,
                               const PrepareContext& ctx,
                               std::span<const TrackedString> geo_terms,
                               const TermReader* reader) {
  SDB_ASSERT(!geo_terms.empty());

  memory::ArenaVector<std::string_view> sorted_terms{
    geo_terms.begin(), geo_terms.end(), ctx.memory.Scratch()};
  absl::c_sort(sorted_terms);
  SDB_ASSERT(std::unique(sorted_terms.begin(), sorted_terms.end()) ==
             sorted_terms.end());

  if (!reader) {
    return QueryBuilder::Empty();
  }
  auto terms = reader->iterator();
  if (!terms) [[unlikely]] {
    return QueryBuilder::Empty();
  }

  auto query = ctx.memory.Make<MultiTermQuery>(ctx.memory, segment, kNoBoost,
                                               ScoreMergeType::Noop);
  auto& state = query->State();
  state.Prepare(reader);
  state.Walked().reserve(sorted_terms.size());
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
    return QueryBuilder::Empty();
  }
  auto cells = PrepareCells(segment, ctx, plan.terms, reader);
  if (!cells || cells->Kind() == QueryKind::Empty) {
    return QueryBuilder::Empty();
  }
  const auto store_field_id = options.store_field_id;
  if (!field_limits::valid(store_field_id)) {
    auto query = ctx.memory.Make<ApproxQuery>(segment, std::move(cells), boost);
    query->SetStats(ctx.Record());
    return query;
  }
  if (!segment.Column(store_field_id)) {
    return QueryBuilder::Empty();
  }
  return std::visit(
    [&]<typename Parser, typename Acceptor>(
      Parser&& parser, const Acceptor& acceptor) -> QueryBuilder::ptr {
      auto query = ctx.memory.Make<GeoQuery<Parser, Acceptor>>(
        segment, std::move(cells), store_field_id, std::move(parser),
        Acceptor{acceptor}, boost);
      query->SetStats(ctx.Record());
      return query;
    },
    ParserOf(options, ctx.memory.Allocator()), plan.acceptor);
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
  BooleanFilter root;
  auto excl = std::make_unique<GeoDistanceFilter>();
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
  root.Add(std::make_unique<All>(), Occur::Must);
  return root;
}

void PlanOpenInterval(const GeoDistanceFilterOptions& options, bool greater,
                      GeoPlan& plan) {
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

  auto terms = irs::geo_terms::QueryTerms(options.options, bound,
                                          options.prefix, TermsAllocator(plan));
  if (incl) {
    Cells(plan, std::move(terms), GeoDistanceAcceptor<true>{bound});
    return;
  }
  Cells(plan, std::move(terms), GeoDistanceAcceptor<false>{bound});
}

void PlanInterval(const GeoDistanceFilterOptions& options, GeoPlan& plan) {
  const auto& range = options.range;
  SDB_ASSERT(BoundType::Unbounded != range.min_type);
  SDB_ASSERT(BoundType::Unbounded != range.max_type);

  if (range.max < 0.) {
    return;
  } else if (range.min < 0.) {
    PlanOpenInterval(options, false, plan);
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

    Cells(plan,
          irs::geo_terms::QueryTerms(options.options, origin, options.prefix,
                                     TermsAllocator(plan)),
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
  auto terms = irs::geo_terms::QueryTerms(options.options, ring, options.prefix,
                                          TermsAllocator(plan));

  Resolve(min_incl, [&]<bool MinIncl>() {
    Resolve(max_incl, [&]<bool MaxIncl>() {
      Cells(plan, std::move(terms),
            GeoDistanceRangeAcceptor<MinIncl, MaxIncl>{min_bound, max_bound});
    });
  });
}

void PlanShape(const GeoFilterOptions& options, GeoPlan& plan) {
  const auto& shape = options.shape;
  if (shape.empty()) {
    return;
  }
  auto terms =
    shape.type() == ShapeContainer::Type::S2Point
      ? irs::geo_terms::QueryTerms(
          options.options,
          irs::utils::downCast<S2PointRegion>(*shape.region()).point(),
          options.prefix, TermsAllocator(plan))
      : irs::geo_terms::QueryTerms(options.options, *shape.region(), {},
                                   TermsAllocator(plan));
  switch (options.type) {
    case GeoFilterType::Intersects:
      Cells(plan, std::move(terms), GeoIntersectsAcceptor{&shape});
      return;
    case GeoFilterType::Contains:
      Cells(plan, std::move(terms), GeoContainsAcceptor{&shape});
      return;
    case GeoFilterType::IsContained:
      Cells(plan, std::move(terms), GeoIsContainedAcceptor{&shape});
      return;
  }
  SDB_ASSERT(false);
}

void PlanDistance(const GeoDistanceFilterOptions& options, GeoPlan& plan) {
  const auto& range = options.range;
  const auto lower_bound = BoundType::Unbounded != range.min_type;
  const auto upper_bound = BoundType::Unbounded != range.max_type;
  if (!lower_bound && !upper_bound) {
    plan.kind = GeoPlan::Kind::All;
    return;
  }
  if (lower_bound && upper_bound) {
    PlanInterval(options, plan);
    return;
  }
  PlanOpenInterval(options, lower_bound, plan);
}

std::shared_ptr<const GeoPlan> PlanOnce(const auto& options, auto make) {
  if (options.plan) {
    return options.plan;
  }
  auto box = std::make_shared<GeoPlanBox>();
  make(options, box->plan);
  auto* plan = &box->plan;
  return std::shared_ptr<const GeoPlan>{std::move(box), plan};
}

}  // namespace

GeoParser ParserOf(const GeoFilterOptionsBase& options,
                   TrackedAllocator<> alloc) {
  switch (options.stored) {
    case StoredType::Source:
      if (options.source_is_wkb) {
        return GeoParser{std::in_place_type<SourceWkbParser>};
      }
      if (options.source_is_point) {
        return GeoParser{std::in_place_type<SourcePointParser>,
                         options.point_latitude, options.point_longitude,
                         alloc};
      }
      return GeoParser{std::in_place_type<SourceJsonParser>, alloc};
    case StoredType::S2Region:
      return GeoParser{std::in_place_type<S2ShapeParser>};
    case StoredType::S2Point:
    case StoredType::S2Centroid:
      return GeoParser{std::in_place_type<S2PointParser>};
  }
  SDB_ASSERT(false);
  return GeoParser{std::in_place_type<SourceJsonParser>, alloc};
}

std::shared_ptr<const GeoPlan> PlanGeo(const GeoFilterOptions& options) {
  return PlanOnce(options, PlanShape);
}

std::shared_ptr<const GeoPlan> PlanGeo(
  const GeoDistanceFilterOptions& options) {
  return PlanOnce(options, PlanDistance);
}

QueryBuilder::ptr GeoFilter::PrepareSegment(const SegmentView& segment,
                                            const PrepareContext& ctx) const {
  return MakeQuery(segment, ctx, segment.Field(field_id(), dict()),
                   ctx.boost * GetBoost(), options(), *PlanGeo(options()));
}

PrepareCollector::ptr GeoFilter::MakeCollectorImpl(const Scorer* scorer,
                                                   StatsArena& stats,
                                                   uint32_t) const {
  return MakeTrackedUnique<AllCollector>(stats.Allocator(), scorer, stats);
}

QueryBuilder::ptr GeoDistanceFilter::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  auto sub_ctx = ctx;
  sub_ctx.Boost(GetBoost());
  const auto plan = PlanGeo(options());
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
  return QueryBuilder::Empty();
}

PrepareCollector::ptr GeoDistanceFilter::MakeCollectorImpl(const Scorer* scorer,
                                                           StatsArena& stats,
                                                           uint32_t) const {
  return MakeTrackedUnique<AllCollector>(stats.Allocator(), scorer, stats);
}

namespace detail {

template<typename Family, typename Parser, typename Acceptor, typename Ctx>
typename Family::Result MakeQuery(const GeoQuery<Parser, Acceptor>& query,
                                  const Ctx& ctx) {
  return MakeKind<Family, GeoKind>(query, ctx);
}

}  // namespace detail
}  // namespace irs
