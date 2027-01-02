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

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

inline constexpr size_t kMostLists = 3;
inline constexpr size_t kAxes = 4;

constexpr uint8_t ListsOf(duckdb::GeometryType type) noexcept {
  switch (type) {
    case duckdb::GeometryType::LINESTRING:
    case duckdb::GeometryType::MULTIPOINT:
      return 1;
    case duckdb::GeometryType::POLYGON:
    case duckdb::GeometryType::MULTILINESTRING:
      return 2;
    case duckdb::GeometryType::MULTIPOLYGON:
      return 3;
    default:
      return 0;
  }
}

constexpr duckdb::GeometryType PartOf(duckdb::GeometryType type) noexcept {
  switch (type) {
    case duckdb::GeometryType::MULTIPOINT:
      return duckdb::GeometryType::POINT;
    case duckdb::GeometryType::MULTILINESTRING:
      return duckdb::GeometryType::LINESTRING;
    default:
      return type == duckdb::GeometryType::MULTIPOLYGON
               ? duckdb::GeometryType::POLYGON
               : duckdb::GeometryType::INVALID;
  }
}

constexpr bool HasAxis(duckdb::VertexType vertex, size_t axis) noexcept {
  return axis < 2 || (axis == 2 ? duckdb::HasZ(vertex) : duckdb::HasM(vertex));
}

const duckdb::LogicalType& ShapeType(uint8_t lists, duckdb::GeometryAxes axes);

inline const duckdb::LogicalType& ShapeType(duckdb::GeometryLayout layout) {
  return ShapeType(layout.lists, duckdb::GeometryAxes::Of(layout.vertex));
}

duckdb::GeometryLayout LayoutOf(const duckdb::LogicalType& shape_type);

std::string NamesOf(duckdb::GeometryAxes axes);

bool IsLayoutOf(duckdb::GeometryLayout layout, uint8_t shape_code) noexcept;

const duckdb::LogicalType& ShreddedType(const duckdb::LogicalType& type,
                                        uint8_t lists,
                                        duckdb::GeometryAxes axes);

const duckdb::LogicalType& ShreddedType(const duckdb::LogicalType& type,
                                        const duckdb::LogicalType& shape_type);

bool IsShapeType(const duckdb::LogicalType& type);

bool IsShredded(const duckdb::LogicalType& type);

inline duckdb::GeometryLayout WidestLayout(
  duckdb::GeometryLayout left, duckdb::GeometryLayout right) noexcept {
  return {
    .lists = std::max(left.lists, right.lists),
    .vertex = duckdb::VertexType{static_cast<uint8_t>(
      std::to_underlying(left.vertex) | std::to_underlying(right.vertex))}};
}

struct ShreddedRows {
  ShreddedRows(duckdb::Vector shapes, duckdb::Vector kinds,
               duckdb::Vector others)
    : shapes{std::move(shapes)},
      kinds{std::move(kinds)},
      others{std::move(others)} {}

  explicit ShreddedRows(const duckdb::Vector& data);

  bool HasOthers() const;

  void Validity(duckdb::idx_t count, duckdb::UnifiedVectorFormat& format) const;

  duckdb::Vector Assemble(const duckdb::LogicalType& shredded_type,
                          duckdb::idx_t count) &&;

  duckdb::Vector shapes;
  duckdb::Vector kinds;
  duckdb::Vector others;
};

struct ShapeCensus {
  void Add(const duckdb::Vector& blobs, duckdb::idx_t count);
  void Add(const ShreddedRows& rows, duckdb::idx_t count);

  bool Uniform() const noexcept { return std::popcount(codes) == 1; }

  duckdb::GeometryLayout Layout() const noexcept;

  uint32_t codes = 0;
  bool others = false;
};

void HashShapes(const duckdb::Vector& shapes, duckdb::idx_t count,
                std::vector<uint64_t>& hashes);

class ShapeBatch {
 public:
  ShapeBatch(const duckdb::Vector& shapes, duckdb::idx_t count);

  duckdb::GeometryLayout Layout() const noexcept { return _census.Layout(); }
  uint64_t Vertices() const noexcept { return _vertices; }

  void AppendTo(duckdb::Vector& data, duckdb::idx_t at, duckdb::idx_t first,
                duckdb::idx_t count) const;

 private:
  const duckdb::Vector* _shapes;
  ShapeCensus _census;
  uint64_t _vertices = 0;
  std::array<uint8_t, STANDARD_VECTOR_SIZE> _codes;
};

uint64_t VerticesIn(const duckdb::string_t& wkb);
uint64_t CountVertices(const duckdb::Vector& blobs);
uint64_t CountVertices(const ShreddedRows& rows);

ShreddedRows Shred(const duckdb::Vector& blobs, duckdb::idx_t count,
                   duckdb::GeometryLayout layout);

ShreddedRows Shred(const ShreddedRows& rows, duckdb::idx_t count,
                   duckdb::GeometryLayout layout);

void ShredVector(duckdb::Vector& rows, duckdb::idx_t count);

void MakePoints(duckdb::VertexType vertex, std::span<const duckdb::Vector> axes,
                duckdb::idx_t count, duckdb::Vector& result);

duckdb::Vector StructOfAxes(duckdb::GeometryAxes axes,
                            std::vector<duckdb::Vector> values,
                            duckdb::ValidityMask valid, duckdb::idx_t count);

duckdb::Vector ListsOver(const duckdb::Vector& lists,
                         const duckdb::Vector& elements);

void MakeShapes(duckdb::GeometryType type, duckdb::Vector shapes,
                duckdb::idx_t count, duckdb::Vector& result);

void MakeShapes(duckdb::Vector kinds, duckdb::Vector shapes,
                duckdb::idx_t count, duckdb::Vector& result);

void ChooseShapes(std::span<const duckdb::Vector> choices,
                  const uint8_t* choice_of, const duckdb::ValidityMask& valid,
                  duckdb::idx_t count, duckdb::Vector& result);

void Unshred(const ShreddedRows& rows, duckdb::idx_t count,
             duckdb::Vector& blobs, duckdb::idx_t at);

void Check(const ShreddedRows& rows, duckdb::idx_t first, duckdb::idx_t end,
           duckdb::GeometryLayout layout);

struct ShapeArrays {
  explicit ShapeArrays(const duckdb::Vector& shapes);

  duckdb::idx_t Unwrap(duckdb::idx_t at, uint8_t own_lists) const noexcept {
    const auto wraps = static_cast<size_t>(layout.lists - own_lists);
    for (size_t level = 0; level != wraps; ++level) {
      at = lists[level][at].offset;
    }
    return at;
  }

  duckdb::UnifiedVectorFormat rows;
  std::array<const duckdb::list_entry_t*, kMostLists> lists{};
  std::array<const double*, kAxes> axes{};
  duckdb::idx_t vertices = 0;
  duckdb::GeometryLayout layout;
};

}  // namespace irs::geo
