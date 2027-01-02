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

#include "iresearch/utils/geo/median.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::geo {

void Median::Read(const GeometryRow& row) {
  _places.clear();
  _has_z = duckdb::HasZ(row.Shape().vertex);
  row.Read(*this);
}

void Median::Begin(duckdb::GeometryShape shape, uint32_t) {
  if (shape.type != duckdb::GeometryType::POINT &&
      shape.type != duckdb::GeometryType::MULTIPOINT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_GeometricMedian takes only points"));
  }
}

void Median::Part(const Vertices& vertices) {
  for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
    if (vertices.IsEmpty(at)) {
      continue;
    }
    const auto weight = vertices.Has(3) ? vertices.At(3, at) : 1;
    if (!(weight >= 0)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_GeometricMedian takes weights from 0 on, not ", weight));
    }
    if (weight > 0) {
      _places.push_back({{vertices.X(at), vertices.Y(at),
                          vertices.Has(2) ? vertices.At(2, at) : 0},
                         weight});
    }
  }
}

Median::Pull Median::PullAt(const SpacePoint& at) const noexcept {
  Pull pull{};
  for (const auto& [place, weight] : _places) {
    const auto way = place - at;
    const auto distance = way.Length();
    if (distance == 0) {
      pull.own_weight += weight;
      continue;
    }
    const auto share = weight / distance;
    const auto bend = share / (distance * distance);
    pull.sum = pull.sum + share * place;
    pull.force = pull.force + share * way;
    pull.squares.x += bend * way.x * way.x;
    pull.squares.y += bend * way.y * way.y;
    pull.squares.z += bend * way.z * way.z;
    pull.products.x += bend * way.y * way.z;
    pull.products.y += bend * way.x * way.z;
    pull.products.z += bend * way.x * way.y;
    pull.shares += share;
    pull.total += weight * distance;
  }
  return pull;
}

SpacePoint Median::Pull::Weighted(const SpacePoint& at) const noexcept {
  if (shares == 0) {
    return at;
  }
  const auto stay = own_weight / force.Length();
  return (1 - stay) * ((1 / shares) * sum) + stay * at;
}

SpacePoint Median::Pull::Newton(const SpacePoint& at,
                                bool has_z) const noexcept {
  const auto xx = shares - squares.x;
  const auto yy = shares - squares.y;
  const auto zz = has_z ? shares - squares.z : 1;
  const auto xy = -products.z;
  const auto xz = -products.y;
  const auto yz = -products.x;
  const SpacePoint first{yy * zz - yz * yz, xz * yz - xy * zz,
                         xy * yz - xz * yy};
  const SpacePoint second{first.y, xx * zz - xz * xz, xy * xz - xx * yz};
  const SpacePoint third{first.z, second.z, xx * yy - xy * xy};
  const auto size = xx * first.x + xy * first.y + xz * first.z;
  constexpr double kFlattest = 1e-12;
  if (!(size > kFlattest * (xx * yy * zz))) {
    return Weighted(at);
  }
  return at + (1 / size) * SpacePoint{first.Dot(force), second.Dot(force),
                                      third.Dot(force)};
}

std::optional<SpacePoint> Median::PlaceThatHolds(const SpacePoint& near) const {
  const Place* nearest = nullptr;
  auto least = std::numeric_limits<double>::infinity();
  for (const auto& place : _places) {
    if (const auto distance = (place.at - near).Length(); distance < least) {
      least = distance;
      nearest = &place;
    }
  }
  if (!nearest) {
    return std::nullopt;
  }
  return PullAt(nearest->at).Holds() ? std::optional{nearest->at}
                                     : std::nullopt;
}

duckdb::string_t Median::Compute(std::optional<double> tolerance,
                                 int32_t iterations, bool strict,
                                 ShapeWriter& writer) const {
  const auto axes = _has_z ? duckdb::VertexType::XYZ : duckdb::VertexType::XY;
  if (_places.empty()) {
    writer.Empty({duckdb::GeometryType::POINT, axes});
    return writer.Finish();
  }
  SpacePoint at{};
  double total = 0;
  for (const auto& [place, weight] : _places) {
    at = at + weight * place;
    total += weight;
  }
  at = (1 / total) * at;
  auto before = at;
  double reach = 0;
  for (const auto& [place, weight] : _places) {
    reach = std::max(reach, (place - at).Length());
  }
  constexpr double kUsualPart = 1e-12;
  const auto enough = tolerance.value_or(kUsualPart * reach);
  bool is_done = false;
  std::optional<Pull> last;
  for (int32_t step = 0; !is_done && step < iterations; ++step) {
    const auto pull = PullAt(at);
    if (pull.Holds()) {
      is_done = true;
      break;
    }
    constexpr double kNoise = 1 + 1e-12;
    const bool is_worse = last && pull.total > last->total * kNoise;
    const auto next =
      is_worse ? last->Weighted(before) : pull.Newton(at, _has_z);
    if (!is_worse) {
      last = pull;
      before = at;
    }
    is_done = (next - before).Length() <= enough;
    at = next;
    if (is_done || std::has_single_bit(static_cast<uint32_t>(step))) {
      if (const auto held = PlaceThatHolds(at)) {
        at = *held;
        is_done = true;
      }
    }
  }
  if (strict && !is_done) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("ST_GeometricMedian did not converge within ",
                            enough, " after ", iterations, " iterations"));
  }
  const auto* first = duckdb::const_data_ptr_cast(&at);
  writer.Begin({duckdb::GeometryType::POINT, axes}, 1);
  writer.Part(
    {{first, first + sizeof(double), first + 2 * sizeof(double), nullptr},
     sizeof(SpacePoint),
     1});
  writer.End();
  return writer.Finish();
}

}  // namespace irs::geo
