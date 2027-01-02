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

#include <array>
#include <cstdint>
#include <span>
#include <string_view>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/vertex.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

template<typename Corners>
  requires requires(const Corners& corners) { std::span{corners}; }
Vertices VerticesOf(const Corners& corners) noexcept {
  const std::span own{corners};
  constexpr auto kWidth = sizeof(double);
  constexpr auto kStride = sizeof(own[0]);
  static_assert(kStride == 2 * kWidth || kStride == 3 * kWidth);
  const auto* first = duckdb::const_data_ptr_cast(own.data());
  return {{first, first + kWidth,
           kStride == 3 * kWidth ? first + 2 * kWidth : nullptr, nullptr},
          kStride,
          own.size()};
}

class ShapeWriter {
 public:
  explicit ShapeWriter(duckdb::StringHeap& heap) noexcept : _heap{heap} {}

  void Expect(size_t bytes);

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices);
  void End() noexcept {}

  void Append(const duckdb::string_t& shape);
  void Empty(duckdb::GeometryShape shape);

  size_t BeginParts();
  void EndParts(size_t at, duckdb::GeometryShape shape, uint32_t count);

  void SetMissing(double z, double m) noexcept { _missing = {0, 0, z, m}; }

  std::string_view View() const noexcept {
    return {_bytes.data(), _bytes.size()};
  }
  void Clear() noexcept { _bytes.clear(); }

  duckdb::string_t Finish();

  duckdb::string_t Point(const geo::Point& point);
  duckdb::string_t Point(const Vertex& vertex);
  duckdb::string_t Line(std::span<const geo::Point> points);
  duckdb::string_t Rectangle(const Box& box);
  duckdb::string_t Collection(duckdb::GeometryShape shape,
                              std::span<const duckdb::string_t> parts);

 private:
  char* Reserve(size_t bytes);
  void Header(duckdb::GeometryShape shape);
  void Count(uint32_t count);
  void DropRing() noexcept;
  void Coordinates(const Vertices& vertices, bool has_headers);

  duckdb::StringHeap& _heap;
  ScratchVector<char> _bytes;
  std::array<double, kAxes> _missing{};
  size_t _parts_at = 0;
  duckdb::GeometryShape _shape{};
};

}  // namespace irs::geo
