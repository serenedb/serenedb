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

#include "iresearch/utils/geo/box_order.hpp"

#include <absl/algorithm/container.h>
#include <s2/s2cell_id.h>
#include <s2/s2point.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <optional>
#include <vector>

#include "iresearch/utils/geo/box_tree.hpp"
#include "iresearch/utils/geo/hilbert.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/sort/parallel_radix_sort.hpp"

namespace irs::geo {
namespace {

constexpr size_t kPlacesPerTask = size_t{1} << 15;
constexpr auto kNowhere = std::numeric_limits<uint64_t>::max();

template<size_t Axes>
using Center = std::array<double, Axes>;

template<size_t Axes>
std::optional<Center<Axes>> CenterOf(const FloatBox<Axes>& box) noexcept {
  Center<Axes> center;
  bool finite = true;
  for (size_t axis = 0; axis != Axes; ++axis) {
    center[axis] = (double{box.low[axis]} + double{box.high[axis]}) / 2;
    finite &= std::isfinite(center[axis]);
  }
  return finite ? std::optional{center} : std::nullopt;
}

size_t TasksFor(size_t places) noexcept {
  return (places - 1) / kPlacesPerTask + 1;
}

template<size_t Axes>
const FloatBox<Axes>& BoxAt(BoxBlocks<Axes> boxes,
                            const BoxPlace& place) noexcept {
  return boxes[place.block][place.at];
}

template<typename T, typename OnPart>
void ForEachPart(std::span<T> places, Parallel parallel, OnPart&& on_part) {
  ForEachRange(
    parallel, places.size(), kPlacesPerTask, [&](size_t begin, size_t end) {
      on_part(begin / kPlacesPerTask, places.subspan(begin, end - begin));
    });
}

class PlaneCurve {
 public:
  static constexpr bool kFitsPlaces = true;

  PlaneCurve(std::span<const BoxPlace> places, BoxBlocks<2> boxes,
             Parallel parallel) {
    std::vector<Box> parts(TasksFor(places.size()), Box::Nothing());
    ForEachPart(places, parallel, [&](size_t task, auto part) {
      auto bounds = Box::Nothing();
      for (const auto& place : part) {
        if (const auto center = CenterOf(BoxAt(boxes, place))) {
          bounds.Add(Point{(*center)[0], (*center)[1]});
        }
      }
      parts[task] = bounds;
    });
    auto all = Box::Nothing();
    for (const auto& part : parts) {
      all.Add(part);
    }
    for (size_t axis = 0; axis != 2; ++axis) {
      const auto of_axis = Point::kAxes[axis];
      _low[axis] = all.low.*of_axis;
      _scale[axis] = HilbertScale<uint32_t>(_low[axis], all.high.*of_axis);
    }
  }

  uint64_t CodeOf(const FloatBox<2>& box) const noexcept {
    const auto center = CenterOf(box);
    if (!center) {
      return kNowhere;
    }
    const auto cell = [&](size_t axis) {
      return static_cast<uint32_t>(((*center)[axis] - _low[axis]) *
                                   _scale[axis]);
    };
    return HilbertCode(cell(0), cell(1));
  }

 private:
  Center<2> _low;
  Center<2> _scale;
};

class GlobeCurve {
 public:
  static constexpr bool kFitsPlaces = false;

  GlobeCurve(std::span<const BoxPlace>, BoxBlocks<3>, Parallel) {}

  static uint64_t CodeOf(const FloatBox<3>& box) noexcept {
    const auto center = CenterOf(box);
    if (!center) {
      return kNowhere;
    }
    constexpr double kInside = 1e-6;
    const S2Point point{(*center)[0], (*center)[1], (*center)[2]};
    return point.Norm2() < kInside ? kNowhere : S2CellId{point}.id();
  }
};

template<typename Curve, size_t Axes>
void Order(std::span<BoxPlace> places, BoxBlocks<Axes> boxes,
           duckdb::Allocator& allocator, Parallel parallel) {
  const Curve curve{places, boxes, parallel};
  ForEachPart(places, parallel, [&](size_t, auto part) {
    for (auto& place : part) {
      place.code = curve.CodeOf(BoxAt(boxes, place));
    }
  });
  ordering::ParallelRadixSort(
    places, ordering::OneWord{[](const BoxPlace& place) { return place.code; }},
    allocator, parallel);
  if constexpr (!Curve::kFitsPlaces) {
    return;
  }
  constexpr size_t kFew = BoxTree<Axes>::kFanout;
  auto rest = places;
  for (size_t at = 0; at + kFew < rest.size();) {
    const auto code = rest[at].code;
    if (code != rest[at + kFew].code) {
      at += kFew;
      continue;
    }
    const auto begin = absl::c_lower_bound(
      rest, code,
      [](const BoxPlace& place, uint64_t of) { return place.code < of; });
    const auto end = absl::c_upper_bound(
      rest, code,
      [](uint64_t of, const BoxPlace& place) { return of < place.code; });
    const std::span crowd{begin, end};
    if (crowd.size() == places.size()) {
      return;
    }
    rest = {end, rest.end()};
    at = 0;
    Order<Curve>(crowd, boxes, allocator, parallel);
  }
}

}  // namespace

void OrderByPlace(std::span<BoxPlace> places, BoxBlocks<2> boxes,
                  duckdb::Allocator& allocator, Parallel parallel) {
  Order<PlaneCurve>(places, boxes, allocator, parallel);
}

void OrderByPlace(std::span<BoxPlace> places, BoxBlocks<3> boxes,
                  duckdb::Allocator& allocator, Parallel parallel) {
  Order<GlobeCurve>(places, boxes, allocator, parallel);
}

}  // namespace irs::geo
