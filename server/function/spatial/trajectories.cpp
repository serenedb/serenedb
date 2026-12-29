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

#include <algorithm>
#include <array>
#include <cmath>
#include <optional>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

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
    const auto [type, axes] = row.Shape();
    if (type != GeometryType::LINESTRING) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("A trajectory is a LINESTRING"));
    }
    if (!HasM(axes)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("A trajectory needs M, the time at each vertex"));
    }
    _places.clear();
    row.Read(*this);
  }

  void Begin(GeometryShape, uint32_t) noexcept {}
  void End() noexcept {}
  void Part(const Vertices& vertices) {
    for (idx_t at = 0; at != vertices.size(); ++at) {
      _places.push_back({vertices.X(at), vertices.Y(at),
                         vertices.Has(2) ? vertices.At(2, at) : 0,
                         vertices.At(3, at)});
    }
  }

  bool IsEmpty() const noexcept { return _places.empty(); }
  const std::vector<Place>& Places() const noexcept { return _places; }

  double FirstTime() const noexcept {
    return absl::c_min_element(_places, IsEarlier)->time;
  }
  double LastTime() const noexcept {
    return absl::c_max_element(_places, IsEarlier)->time;
  }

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
  static bool IsEarlier(const Place& left, const Place& right) noexcept {
    return left.time < right.time;
  }

  std::vector<Place> _places;
};

class Approach {
 public:
  std::optional<Meeting> Find(const GeometryRow& left_row,
                              const GeometryRow& right_row) {
    _left.Read(left_row);
    _right.Read(right_row);
    if (_left.IsEmpty() || _right.IsEmpty()) {
      return std::nullopt;
    }
    const auto start = std::max(_left.FirstTime(), _right.FirstTime());
    const auto end = std::min(_left.LastTime(), _right.LastTime());
    if (!(start <= end)) {
      return std::nullopt;
    }
    _times.clear();
    for (const auto* line : {&_left, &_right}) {
      for (const auto& place : line->Places()) {
        if (place.time >= start && place.time <= end) {
          _times.push_back(place.time);
        }
      }
    }
    absl::c_sort(_times);
    return Closest();
  }

 private:
  struct Gap {
    double Squared() const noexcept { return x * x + y * y + z * z; }

    double x;
    double y;
    double z;
  };

  Gap GapAt(double time) noexcept {
    const auto left = _left.At(time, _left_from);
    const auto right = _right.At(time, _right_from);
    return {right.x - left.x, right.y - left.y, right.z - left.z};
  }

  Meeting Closest() noexcept {
    _left_from = 0;
    _right_from = 0;
    auto before = _times.front();
    auto from = GapAt(before);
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
      const auto to = GapAt(time);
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

  Trajectory _left;
  Trajectory _right;
  std::vector<double> _times;
  size_t _left_from = 0;
  size_t _right_from = 0;
};

void ClosestTime(DataChunk& args, ExpressionState&, Vector& result) {
  Approach approach;
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left,
        const GeometryRow& right) -> std::optional<double> {
      const auto meeting = approach.Find(left, right);
      return meeting ? std::optional{meeting->time} : std::nullopt;
    });
}

void ClosestDistance(DataChunk& args, ExpressionState&, Vector& result) {
  Approach approach;
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left,
        const GeometryRow& right) -> std::optional<double> {
      const auto meeting = approach.Find(left, right);
      return meeting ? std::optional{meeting->distance} : std::nullopt;
    });
}

void ComeWithin(DataChunk& args, ExpressionState&, Vector& result) {
  Approach approach;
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

using TrackParameters = std::vector<GeoParameter>;

ScalarFunction OfTracks(const TrackParameters& others,
                        const LogicalType& result, scalar_function_t execute) {
  TrackParameters parameters{{"track1", LogicalType::GEOMETRY()},
                             {"track2", LogicalType::GEOMETRY()}};
  parameters.insert(parameters.end(), others.begin(), others.end());
  return MakeGeoFunction(parameters, result, execute, GeoTypes::PropagateCRS);
}

}  // namespace

ScalarFunction StClosestpointofapproachFun::GetFunction() {
  return OfTracks({}, LogicalType::DOUBLE, ClosestTime);
}

ScalarFunction StDistancecpaFun::GetFunction() {
  return OfTracks({}, LogicalType::DOUBLE, ClosestDistance);
}

ScalarFunctionSet GeoTrackDistanceFun::GetFunctions() {
  return AsOperator(ScalarFunctionSet{StDistancecpaFun::GetFunction()});
}

ScalarFunction StCpawithinFun::GetFunction() {
  return OfTracks({{"maxdist", LogicalType::DOUBLE}}, LogicalType::BOOLEAN,
                  ComeWithin);
}

ScalarFunction StIsvalidtrajectoryFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"line", LogicalType::GEOMETRY()}},
    LogicalType::BOOLEAN, AreTrajectories);
}

}  // namespace duckdb
