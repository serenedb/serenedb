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

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Vertices;

struct Place {
  double x;
  double y;
  double z;
  double time;
};

struct Meeting {
  double time;
  double distance;
};

class Trajectory {
 public:
  void Read(const GeometryRow& row) {
    _places.clear();
    _first = std::numeric_limits<double>::infinity();
    _last = -_first;
    row.Read(*this);
  }

  void Begin(GeometryShape, uint32_t) noexcept {}
  void End() noexcept {}
  void Part(const Vertices& vertices) {
    for (idx_t at = 0; at != vertices.size(); ++at) {
      const auto time = vertices.At(3, at);
      _places.push_back({vertices.X(at), vertices.Y(at),
                         vertices.Has(2) ? vertices.At(2, at) : 0, time});
      _first = std::min(_first, time);
      _last = std::max(_last, time);
    }
  }

  const std::vector<Place>& Places() const noexcept { return _places; }

  double FirstTime() const noexcept { return _first; }
  double LastTime() const noexcept { return _last; }

  Place At(double time, size_t& from) const noexcept {
    for (size_t step = 1; step < _places.size(); ++step) {
      const auto& start = _places[from];
      const auto& end = _places[from + 1];
      const auto [first, last] = std::minmax(start.time, end.time);
      if (time < first || time > last) {
        from = from + 2 == _places.size() ? 0 : from + 1;
        continue;
      }
      const auto length = end.time - start.time;
      const auto part = length != 0 ? (time - start.time) / length : 0;
      return {start.x + part * (end.x - start.x),
              start.y + part * (end.y - start.y),
              start.z + part * (end.z - start.z), time};
    }
    return _places.back();
  }

 private:
  std::vector<Place> _places;
  double _first = 0;
  double _last = 0;
};

class Approach {
 public:
  explicit Approach(std::string_view function) noexcept : _function{function} {}

  std::optional<Meeting> Find(const GeometryRow& left_row,
                              const GeometryRow& right_row) {
    const auto& left = TrackOf(_lefts, left_row);
    const auto& right = TrackOf(_rights, right_row);
    const auto start = std::max(left.FirstTime(), right.FirstTime());
    const auto end = std::min(left.LastTime(), right.LastTime());
    if (!(start <= end)) {
      return std::nullopt;
    }
    _times.clear();
    for (const auto* track : {&left, &right}) {
      for (const auto& place : track->Places()) {
        if (place.time >= start && place.time <= end) {
          _times.push_back(place.time);
        }
      }
    }
    irs::ordering::UnstableSort(std::span{_times});
    return Closest(left, right);
  }

 private:
  struct Gap {
    double Squared() const noexcept { return x * x + y * y + z * z; }

    double x;
    double y;
    double z;
  };

  const Trajectory& TrackOf(ShapeArgument<Trajectory>& tracks,
                            const GeometryRow& row) const {
    RequireType(row, GeometryType::LINESTRING, _function);
    if (!HasM(row.Shape().vertex)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(_function, " needs M, the time at each vertex of a track"));
    }
    return tracks.Of(row);
  }

  Meeting Closest(const Trajectory& left, const Trajectory& right) const {
    size_t left_from = 0;
    size_t right_from = 0;
    const auto gap_at = [&](double time) -> Gap {
      const auto from = left.At(time, left_from);
      const auto to = right.At(time, right_from);
      return {to.x - from.x, to.y - from.y, to.z - from.z};
    };
    auto before = _times.front();
    auto from = gap_at(before);
    Meeting best{before, from.Squared()};
    const auto offer = [&](double time, const Gap& gap) {
      if (const auto squared = gap.Squared(); squared < best.distance) {
        best = {time, squared};
      }
    };
    for (const auto time : _times) {
      if (time == before) {
        continue;
      }
      const auto to = gap_at(time);
      const Gap change{to.x - from.x, to.y - from.y, to.z - from.z};
      const auto squared = change.Squared();
      const auto part =
        squared > 0
          ? -(from.x * change.x + from.y * change.y + from.z * change.z) /
              squared
          : 0;
      if (part > 0 && part < 1) {
        offer(before + part * (time - before),
              {from.x + part * change.x, from.y + part * change.y,
               from.z + part * change.z});
      }
      offer(time, to);
      before = time;
      from = to;
    }
    return {best.time, std::sqrt(best.distance)};
  }

  std::string_view _function;
  ShapeArgument<Trajectory> _lefts;
  ShapeArgument<Trajectory> _rights;
  std::vector<double> _times;
};

void ClosestTime(DataChunk& args, ExpressionState&, Vector& result) {
  Approach approach{"ST_ClosestPointOfApproach"};
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left,
        const GeometryRow& right) -> std::optional<double> {
      const auto meeting = approach.Find(left, right);
      return meeting ? std::optional{meeting->time} : std::nullopt;
    });
}

void ClosestDistance(DataChunk& args, ExpressionState&, Vector& result) {
  Approach approach{"ST_DistanceCPA"};
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left,
        const GeometryRow& right) -> std::optional<double> {
      const auto meeting = approach.Find(left, right);
      return meeting ? std::optional{meeting->distance} : std::nullopt;
    });
}

void ComeWithin(DataChunk& args, ExpressionState&, Vector& result) {
  Approach approach{"ST_CPAWithin"};
  Evaluate<bool, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double distance) {
      const auto meeting = approach.Find(left, right);
      return meeting && meeting->distance <= distance;
    });
}

struct TimesSink {
  void Begin(GeometryShape, uint32_t) noexcept {}
  void End() noexcept {}
  void Part(const Vertices& vertices) noexcept {
    for (idx_t at = 1; at < vertices.size(); ++at) {
      increase = increase && vertices.At(3, at) > vertices.At(3, at - 1);
    }
  }

  bool increase = true;
};

void AreTrajectories(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<bool, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [](const GeometryRow& row) {
      const auto [type, axes] = row.Shape();
      if (type != GeometryType::LINESTRING || !HasM(axes)) {
        return false;
      }
      TimesSink times;
      row.Read(times);
      return times.increase;
    });
}

}  // namespace

ScalarFunction StClosestpointofapproachFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom("track1"), Geom("track2")},
                         LogicalType::DOUBLE, ClosestTime);
}

ScalarFunction StDistancecpaFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom("track1"), Geom("track2")},
                         LogicalType::DOUBLE, ClosestDistance);
}

ScalarFunctionSet GeoTrackDistanceFun::GetFunctions() {
  return AsOperator(ScalarFunctionSet{StDistancecpaFun::GetFunction()});
}

ScalarFunction StCpawithinFun::GetFunction() {
  return MakeGeoFunction(kAllAxes,
                         {Geom("track1"), Geom("track2"), Number("maxdist")},
                         LogicalType::BOOLEAN, ComeWithin);
}

ScalarFunction StIsvalidtrajectoryFun::GetFunction() {
  constexpr size_t kMeasure = 3;
  return MakeGeoFunction(GeometryAxes::Of(kMeasure), {Geom("line")},
                         LogicalType::BOOLEAN, AreTrajectories,
                         {.never_fails = true});
}

}  // namespace duckdb
