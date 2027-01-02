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

#pragma once

#include <cmath>
#include <limits>
#include <memory>
#include <vector>

#include "iresearch/index/column_info.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "server/planner/expression/expression.hpp"

namespace sdb::connector {

// Maps the per-doc score to the user-facing value. The score is already
// "larger = nearer" for every metric (ResolveScoringDistance negates the
// distance kernels), so the emit is applied directly -- no negation here.
enum class ScoreEmit : uint8_t {
  Identity,  // score        (cosine_similarity, inner_product)
  SqrtNeg,   // sqrt(0 - score) (l2_distance / `<->` / l2_norm)
  OneMinus,  // 1 - score    (cosine_distance)
  Negate,    // -score       (negative_ip)
  ZeroMinus,
};

// Maps one raw "larger = nearer" score to its user-facing value. Single source
// of truth: applied to the output scores at the emit boundary, and baked into
// the pushed score-column filter so the predicate is evaluated in the same
// (user-facing) space it was written in.
inline float ApplyScoreEmit(ScoreEmit emit, float score) {
  switch (emit) {
    case ScoreEmit::Identity:
      return score;
    case ScoreEmit::SqrtNeg:
      return std::sqrt(0.0F - score);
    case ScoreEmit::OneMinus:
      return 1.0F - score;
    case ScoreEmit::Negate:
      return -score;
    case ScoreEmit::ZeroMinus:
      return 0.0F - score;
  }
  SDB_UNREACHABLE();
}

inline float KernelRadius(ScoreEmit emit, float radius, bool inclusive) {
  constexpr auto kInfinity = std::numeric_limits<float>::infinity();
  const bool is_squared = emit == ScoreEmit::SqrtNeg;
  if (const auto square = radius * radius;
      is_squared && (!(radius > 0.0F) || square == kInfinity)) {
    return std::copysign(square, radius);
  }
  const auto outwards = is_squared ? kInfinity : -kInfinity;
  const auto inside = [&](float kernel) {
    const auto distance = ApplyScoreEmit(emit, is_squared ? -kernel : kernel);
    return inclusive ? distance <= radius : distance < radius;
  };
  const auto next = std::nextafter(radius, inclusive ? kInfinity : -kInfinity);
  const auto halfway = (double{radius} + next) / 2;
  auto kernel =
    static_cast<float>(is_squared ? halfway * halfway : 1.0 - halfway);
  if (!inside(kernel)) {
    kernel = std::nextafter(kernel, -outwards);
  } else if (const auto farther = std::nextafter(kernel, outwards);
             inside(farther)) {
    kernel = farther;
  }
  return inclusive ? kernel : std::nextafter(kernel, outwards);
}

struct VectorScorerOptions {
  irs::field_id field_id;
  std::vector<float> query_vector;
  std::shared_ptr<const duckdb::Expression> query_expr;
  uint32_t dims = 0;
  irs::VectorMetric metric;
  ScoreEmit score_emit;
  duckdb::OrderType natural_order;
  irs::VectorQuantization quant = irs::VectorQuantization::None;
  irs::field_id ann_id = irs::field_limits::invalid();
  uint32_t nb_bits = 0;
  irs::AnnKind kind = irs::AnnKind::Ivf;
  uint32_t nprobe = 1;
  uint32_t min_search_fanout = 0;
  uint32_t max_search_fanout = 0;
  uint32_t ef_search = 0;
  uint32_t ef_construction = 0;
  uint32_t posting_size = 0;
  uint32_t min_ef = 0;
  uint32_t top_k = 0;
  float rescore_width = 0.f;
  bool rescore_all = false;
  irs::HnswFilterMode hnsw_filter_mode = irs::HnswFilterMode::Auto;
  irs::HnswColumnFilter hnsw_column_filter = irs::HnswColumnFilter::Auto;
  bool exact = false;
  float radius = std::numeric_limits<float>::max();
  bool radius_inclusive = false;
  bool maxsim = false;
  uint32_t maxsim_overfetch = 0;

  bool PerRow() const noexcept {
    return exact && top_k == 0 && radius == std::numeric_limits<float>::max();
  }

  bool ChecksColumns() const noexcept {
    return exact || kind != irs::AnnKind::Hnsw ||
           radius == std::numeric_limits<float>::max();
  }

  float EffectiveRadius() const {
    if (radius == std::numeric_limits<float>::max()) {
      return radius;
    }
    // The radius filter runs on the natural (positive) distance kernel, so map
    // the user radius into that space -- the collector-side score negation does
    // not apply here.
    switch (score_emit) {
      case ScoreEmit::Identity:
        return radius;
      case ScoreEmit::SqrtNeg:
      case ScoreEmit::OneMinus:
        return KernelRadius(score_emit, radius, radius_inclusive);
      case ScoreEmit::Negate:
        return -radius;
      case ScoreEmit::ZeroMinus:
        return radius;
    }
    SDB_UNREACHABLE();
  }
};

irs::Filter::ptr MakeVectorFilter(
  const VectorScorerOptions& vs, std::shared_ptr<const irs::Filter> inner,
  float radius, std::shared_ptr<const irs::Filter> index_part = nullptr,
  bool has_column_part = false);

}  // namespace sdb::connector
