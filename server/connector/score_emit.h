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
#include <iresearch/common/enums/order_type.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/search/filters/filter.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <limits>
#include <memory>
#include <vector>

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

struct VectorScorerOptions {
  irs::field_id field_id;
  std::vector<float> query_vector;
  std::shared_ptr<const duckdb::Expression> query_expr;
  uint32_t dims = 0;
  irs::VectorMetric metric;
  ScoreEmit score_emit;
  duckdb::OrderType natural_order;
  irs::field_id ann_id = irs::field_limits::invalid();
  irs::VectorQuantization quant = irs::VectorQuantization::None;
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
  float floor = std::numeric_limits<float>::lowest();
  bool floor_inclusive = false;

  bool Floored() const noexcept {
    return floor != std::numeric_limits<float>::lowest();
  }

  bool PerRow() const noexcept {
    return exact && top_k == 0 && radius == std::numeric_limits<float>::max() &&
           !Floored();
  }

  bool ChecksColumns() const noexcept {
    return exact || kind != irs::AnnKind::Hnsw ||
           radius == std::numeric_limits<float>::max();
  }

  float EffectiveRadius() const {
    if (radius == std::numeric_limits<float>::max()) {
      return radius;
    }
    return Kernel(radius);
  }

  float EffectiveFloor() const {
    if (!Floored()) {
      return floor;
    }
    return Kernel(floor);
  }

  irs::VectorFloor FloorMode() const noexcept {
    if (!Floored()) {
      return irs::VectorFloor::None;
    }
    return floor_inclusive ? irs::VectorFloor::AtOrBeyond
                           : irs::VectorFloor::Beyond;
  }

 private:
  // The distance bounds run on the natural (positive) distance kernel, so map
  // the user bound into that space -- the collector-side score negation does
  // not apply here.
  float Kernel(float bound) const {
    switch (score_emit) {
      case ScoreEmit::Identity:
        return bound;
      case ScoreEmit::SqrtNeg:
        return std::copysign(bound * bound, bound);
      case ScoreEmit::OneMinus:
        return 1.0f - bound;
      case ScoreEmit::Negate:
        return -bound;
      case ScoreEmit::ZeroMinus:
        return bound;
    }
    SDB_UNREACHABLE();
  }
};

irs::Filter::ptr MakeVectorFilter(
  const VectorScorerOptions& vs, std::shared_ptr<const irs::Filter> inner,
  float radius, float floor,
  std::shared_ptr<const irs::Filter> index_part = nullptr,
  bool has_column_part = false);

}  // namespace sdb::connector
