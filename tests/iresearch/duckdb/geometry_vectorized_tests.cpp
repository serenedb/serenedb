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

#include <absl/strings/str_cat.h>

#include <array>
#include <cstring>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/geometry.hpp>
#include <iresearch/common/types/geometry_type.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::GeometryType;
using duckdb::VertexType;

constexpr std::array kShapes = {
  GeometryType::POINT,           GeometryType::LINESTRING,
  GeometryType::POLYGON,         GeometryType::MULTIPOINT,
  GeometryType::MULTILINESTRING, GeometryType::MULTIPOLYGON,
};

constexpr std::array kVertices = {
  VertexType::XY,
  VertexType::XYZ,
  VertexType::XYM,
  VertexType::XYZM,
};

using Rows = std::vector<std::optional<std::string>>;

std::string Vertex(VertexType vertex, int seed, int k) {
  const double x = seed * 10 + k + 0.5;
  auto out = absl::StrCat(x, " ", -x);
  if (vertex == VertexType::XYZ || vertex == VertexType::XYZM) {
    absl::StrAppend(&out, " ", k * 2 + 0.25);
  }
  if (vertex == VertexType::XYM || vertex == VertexType::XYZM) {
    absl::StrAppend(&out, " ", seed + k * 0.5);
  }
  return out;
}

std::string Wkt(GeometryType type, VertexType vertex, int seed) {
  const auto dims = [&] -> std::string_view {
    switch (vertex) {
      case VertexType::XY:
        return "";
      case VertexType::XYZ:
        return " Z";
      case VertexType::XYM:
        return " M";
      case VertexType::XYZM:
        return " ZM";
    }
    return "";
  }();
  const auto v = [&](int k) { return Vertex(vertex, seed, k); };
  const auto ring = [&](int k) {
    return absl::StrCat("(", v(k), ", ", v(k + 1), ", ", v(k + 2), ", ", v(k),
                        ")");
  };
  switch (type) {
    case GeometryType::POINT:
      return absl::StrCat("POINT", dims, " (", v(0), ")");
    case GeometryType::LINESTRING:
      return absl::StrCat("LINESTRING", dims, " (", v(0), ", ", v(1), ", ",
                          v(2), ")");
    case GeometryType::POLYGON:
      return absl::StrCat("POLYGON", dims, " (", ring(0), ", ", ring(3), ")");
    case GeometryType::MULTIPOINT:
      return absl::StrCat("MULTIPOINT", dims, " ((", v(0), "), (", v(1), "))");
    case GeometryType::MULTILINESTRING:
      return absl::StrCat("MULTILINESTRING", dims, " ((", v(0), ", ", v(1),
                          "), (", v(2), ", ", v(3), ", ", v(4), "))");
    case GeometryType::MULTIPOLYGON:
      return absl::StrCat("MULTIPOLYGON", dims, " ((", ring(0), "), (", ring(3),
                          ", ", ring(6), "))");
    default:
      return "";
  }
}

std::string Wkb(std::string_view wkt) {
  duckdb::Vector heap{duckdb::LogicalType::GEOMETRY(), 1};
  duckdb::string_t wkb;
  EXPECT_TRUE(duckdb::Geometry::FromString(
    duckdb::string_t{wkt}, wkb, duckdb::StringVector::GetStringHeap(heap), true,
    duckdb::optional_idx::Invalid()))
    << wkt;
  return std::string{wkb.AsView()};
}

duckdb::Vector Blobs(std::span<const std::optional<std::string>> rows) {
  duckdb::Vector out{duckdb::LogicalType::GEOMETRY(), rows.size()};
  duckdb::FlatVector::SetSize(out, rows.size());
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out);
  auto& validity = duckdb::FlatVector::ValidityMutable(out);
  for (size_t i = 0; i != rows.size(); ++i) {
    if (!rows[i]) {
      validity.SetInvalid(i);
      continue;
    }
    data[i] = duckdb::StringVector::AddStringOrBlob(out, rows[i]->data(),
                                                    rows[i]->size());
  }
  return out;
}

bool Shreds(GeometryType type, VertexType vertex, const Rows& rows) {
  const auto source = Blobs(rows);
  duckdb::Vector shredded{duckdb::Geometry::GetVectorizedType(type, vertex),
                          rows.size()};
  return duckdb::Geometry::TryToVectorizedFormat(source, shredded, rows.size(),
                                                 type, vertex);
}

std::string Trace(GeometryType type, VertexType vertex) {
  return absl::StrCat(magic_enum::enum_name(type), " ",
                      magic_enum::enum_name(vertex));
}

TEST(GeometryVectorizedTests, EveryShapeAndDimensionRoundTripsThroughDoubles) {
  for (const auto type : kShapes) {
    for (const auto vertex : kVertices) {
      SCOPED_TRACE(Trace(type, vertex));
      const Rows rows = {Wkb(Wkt(type, vertex, 1)), std::nullopt,
                         Wkb(Wkt(type, vertex, 2))};
      const auto source = Blobs(rows);
      duckdb::Vector shredded{duckdb::Geometry::GetVectorizedType(type, vertex),
                              rows.size()};
      ASSERT_TRUE(duckdb::Geometry::TryToVectorizedFormat(
        source, shredded, rows.size(), type, vertex));

      constexpr duckdb::idx_t kOffset = 2;
      duckdb::Vector rebuilt{duckdb::LogicalType::GEOMETRY(),
                             kOffset + rows.size()};
      duckdb::Geometry::FromVectorizedFormat(shredded, rebuilt, rows.size(),
                                             type, vertex, kOffset);
      const auto* values =
        duckdb::FlatVector::GetData<duckdb::string_t>(rebuilt);
      const auto& validity = duckdb::FlatVector::Validity(rebuilt);
      for (size_t i = 0; i != rows.size(); ++i) {
        ASSERT_EQ(validity.RowIsValid(kOffset + i), static_cast<bool>(rows[i]))
          << "row " << i;
        if (rows[i]) {
          EXPECT_EQ(values[kOffset + i].AsView(), *rows[i]) << "row " << i;
        }
      }
    }
  }
}

TEST(GeometryVectorizedTests, SlicedAndConstantNumbersRebuildTheirBlobs) {
  const auto geometry = duckdb::LogicalType::GEOMETRY();
  for (const auto type : kShapes) {
    for (const auto vertex : kVertices) {
      SCOPED_TRACE(Trace(type, vertex));
      const Rows rows = {Wkb(Wkt(type, vertex, 1)), std::nullopt,
                         Wkb(Wkt(type, vertex, 2)), Wkb(Wkt(type, vertex, 3))};
      const auto source = Blobs(rows);
      duckdb::Vector numbers{duckdb::Geometry::GetVectorizedType(type, vertex),
                             rows.size()};
      ASSERT_TRUE(duckdb::Geometry::TryToVectorizedFormat(
        source, numbers, rows.size(), type, vertex));
      const auto expect = [&](const duckdb::Vector& from,
                              std::span<const size_t> wanted) {
        duckdb::Vector rebuilt{geometry, wanted.size()};
        duckdb::Geometry::FromVectorizedFormat(from, rebuilt, wanted.size(),
                                               type, vertex, 0);
        for (size_t i = 0; i != wanted.size(); ++i) {
          const auto& row = rows[wanted[i]];
          const auto value = rebuilt.GetValue(i);
          ASSERT_EQ(value.IsNull(), !row) << "row " << i;
          if (row) {
            EXPECT_EQ(duckdb::StringValue::Get(value), *row) << "row " << i;
          }
        }
      };
      constexpr std::array<size_t, 6> kPicked = {3, 0, 1, 3, 2, 0};
      duckdb::SelectionVector sel{kPicked.size()};
      for (size_t i = 0; i != kPicked.size(); ++i) {
        sel.set_index(i, kPicked[i]);
      }
      expect(duckdb::Vector{numbers, sel, kPicked.size()}, kPicked);
      for (const size_t row : {1, 2}) {
        const std::array<size_t, 3> same = {row, row, row};
        expect(duckdb::Vector{numbers.GetValue(row), duckdb::count_t{3}}, same);
      }
    }
  }
}

TEST(GeometryVectorizedTests, AnAxisWithANanIsUnknown) {
  constexpr auto kNan = std::numeric_limits<double>::quiet_NaN();
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  constexpr size_t kAxes = 4;
  constexpr size_t kPointHeader = 5;
  constexpr size_t kLineHeader = 9;
  const auto with_nan = [&](std::string wkb, size_t offset) {
    std::memcpy(wkb.data() + offset, &kNan, sizeof(kNan));
    return wkb;
  };
  const auto expect_range = [](const std::string& wkb, size_t axis, double min,
                               double max) {
    auto extent = duckdb::GeometryExtent::Empty();
    ASSERT_NE(duckdb::Geometry::GetExtent(duckdb::string_t{wkb}, extent), 0);
    const std::array ranges = {
      std::pair{extent.x_min, extent.x_max},
      std::pair{extent.y_min, extent.y_max},
      std::pair{extent.z_min, extent.z_max},
      std::pair{extent.m_min, extent.m_max},
    };
    for (size_t i = 0; i != kAxes; ++i) {
      SCOPED_TRACE(i);
      const auto known = static_cast<double>(i + 1);
      EXPECT_EQ(ranges[i].first, i == axis ? min : known);
      EXPECT_EQ(ranges[i].second, i == axis ? max : known);
    }
  };
  const auto point = Wkb("POINT ZM (1 2 3 4)");
  const auto line = Wkb("LINESTRING ZM (1 2 3 4, 1 2 3 4)");
  for (size_t axis = 0; axis != kAxes; ++axis) {
    SCOPED_TRACE(axis);
    const auto at = axis * sizeof(double);
    expect_range(with_nan(point, kPointHeader + at), axis, -kInfinity,
                 kInfinity);
    const auto half = with_nan(line, kLineHeader + at);
    expect_range(half, axis, -kInfinity, kInfinity);
    expect_range(with_nan(half, kLineHeader + kAxes * sizeof(double) + at),
                 axis, -kInfinity, kInfinity);
  }
  for (const std::string_view text : {"POINT Z (1 2 3)", "POINT M (1 2 3)"}) {
    SCOPED_TRACE(text);
    auto extent = duckdb::GeometryExtent::Empty();
    const auto wkb =
      with_nan(Wkb(std::string{text}), kPointHeader + 2 * sizeof(double));
    ASSERT_NE(duckdb::Geometry::GetExtent(duckdb::string_t{wkb}, extent), 0);
    const bool z = text.contains('Z');
    EXPECT_EQ(extent.x_min, 1);
    EXPECT_EQ(extent.y_max, 2);
    EXPECT_EQ(z ? extent.z_min : extent.m_min, -kInfinity);
    EXPECT_EQ(z ? extent.z_max : extent.m_max, kInfinity);
  }
}

TEST(GeometryVectorizedTests,
     BlobsThatWouldNotRebuildByteForByteStopShredding) {
  for (const auto type : kShapes) {
    for (const auto vertex : kVertices) {
      SCOPED_TRACE(Trace(type, vertex));
      const auto good = Wkb(Wkt(type, vertex, 1));
      const auto multi = type >= GeometryType::MULTIPOINT;
      struct Broken {
        std::string_view name;
        std::string blob;
      };
      std::vector<Broken> broken;
      broken.emplace_back("empty", "");
      broken.emplace_back("cut inside the header", good.substr(0, 3));
      broken.emplace_back("cut at the end", good.substr(0, good.size() - 1));
      broken.emplace_back("trailing byte", good + '\0');
      auto big_endian = good;
      big_endian[0] = 0;
      broken.emplace_back("big-endian", big_endian);
      auto other_type = good;
      other_type[1] = static_cast<char>(other_type[1] + 1);
      broken.emplace_back("another type", other_type);
      if (type != GeometryType::POINT) {
        auto huge_count = good;
        huge_count.replace(5, 4, "\xff\xff\xff\xff");
        broken.emplace_back("count past the end", huge_count);
      }
      if (multi) {
        auto part_order = good;
        part_order[9] = 0;
        broken.emplace_back("part in big-endian", part_order);
      }
      for (const auto& [name, blob] : broken) {
        SCOPED_TRACE(name);
        EXPECT_FALSE(Shreds(type, vertex, {good, blob, good}));
      }
      EXPECT_TRUE(Shreds(type, vertex, {good, std::nullopt, good}));
    }
  }
}

TEST(GeometryVectorizedTests, EmptyShapesAndPartsStopShredding) {
  struct Case {
    GeometryType type;
    std::string_view wkt;
  };
  constexpr std::array kCases = {
    Case{GeometryType::POINT, "POINT EMPTY"},
    Case{GeometryType::LINESTRING, "LINESTRING EMPTY"},
    Case{GeometryType::POLYGON, "POLYGON EMPTY"},
    Case{GeometryType::MULTIPOINT, "MULTIPOINT EMPTY"},
    Case{GeometryType::MULTIPOINT, "MULTIPOINT ((1 2), EMPTY)"},
    Case{GeometryType::MULTILINESTRING, "MULTILINESTRING EMPTY"},
    Case{GeometryType::MULTILINESTRING, "MULTILINESTRING ((0 0, 1 1), EMPTY)"},
    Case{GeometryType::MULTIPOLYGON, "MULTIPOLYGON EMPTY"},
    Case{GeometryType::MULTIPOLYGON,
         "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), EMPTY)"},
  };
  for (const auto& [type, wkt] : kCases) {
    SCOPED_TRACE(wkt);
    const auto good = Wkb(Wkt(type, VertexType::XY, 1));
    EXPECT_FALSE(Shreds(type, VertexType::XY, {good, Wkb(wkt)}));
    EXPECT_TRUE(Shreds(type, VertexType::XY, {std::nullopt, good}));
  }
  const std::string empty_ring{"\1\3\0\0\0\1\0\0\0\0\0\0\0", 13};
  EXPECT_FALSE(Shreds(GeometryType::POLYGON, VertexType::XY, {empty_ring}));
}

TEST(GeometryVectorizedTests, CollectionsAndUnknownTypesAreRefused) {
  const Rows rows = {Wkb("POINT (1 2)")};
  const auto source = Blobs(rows);
  duckdb::Vector shredded{
    duckdb::Geometry::GetVectorizedType(GeometryType::POINT, VertexType::XY),
    1};
  duckdb::Vector rebuilt{duckdb::LogicalType::GEOMETRY(), 1};
  constexpr VertexType kUnknownVertex{4};

  EXPECT_THROW(
    duckdb::Geometry::TryToVectorizedFormat(
      source, shredded, 1, GeometryType::GEOMETRYCOLLECTION, VertexType::XY),
    duckdb::NotImplementedException);
  EXPECT_THROW(duckdb::Geometry::TryToVectorizedFormat(
                 source, shredded, 1, GeometryType::POINT, kUnknownVertex),
               duckdb::InvalidInputException);
  EXPECT_THROW(duckdb::Geometry::FromVectorizedFormat(
                 shredded, rebuilt, 1, GeometryType::GEOMETRYCOLLECTION,
                 VertexType::XY, 0),
               duckdb::NotImplementedException);
  EXPECT_THROW(duckdb::Geometry::FromVectorizedFormat(
                 shredded, rebuilt, 1, GeometryType::POINT, kUnknownVertex, 0),
               duckdb::InvalidInputException);
  EXPECT_THROW(duckdb::Geometry::GetVectorizedType(
                 GeometryType::GEOMETRYCOLLECTION, VertexType::XY),
               duckdb::NotImplementedException);
  EXPECT_THROW(
    duckdb::Geometry::GetVectorizedType(GeometryType::INVALID, VertexType::XY),
    duckdb::InvalidInputException);
  EXPECT_THROW(
    duckdb::Geometry::GetVectorizedType(GeometryType::POINT, kUnknownVertex),
    duckdb::InvalidInputException);
}

}  // namespace
