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
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/geo/statistics.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::GeometryLayout;
using duckdb::GeometryShape;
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

constexpr GeometryLayout kWidest{.lists = 3, .vertex = VertexType::XYZM};

using Rows = std::vector<std::optional<std::string>>;

std::string Vertex(VertexType vertex, int seed, int k) {
  const double x = seed * 10 + k + 0.5;
  auto out = absl::StrCat(x, " ", -x);
  if (duckdb::HasZ(vertex)) {
    absl::StrAppend(&out, " ", k * 2 + 0.25);
  }
  if (duckdb::HasM(vertex)) {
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

GeometryLayout LayoutFor(const Rows& rows) {
  irs::geo::ShapeCensus census;
  census.Add(Blobs(rows), rows.size());
  return census.Layout();
}

irs::geo::ShreddedRows Parts(const Rows& rows, GeometryLayout layout) {
  return irs::geo::Shred(Blobs(rows), rows.size(), layout);
}

duckdb::Vector Shredded(const Rows& rows, GeometryLayout layout) {
  auto parts = Parts(rows, layout);
  const auto type = irs::geo::ShreddedType(duckdb::LogicalType::GEOMETRY(),
                                           parts.shapes.GetType());
  auto data = std::move(parts).Assemble(type, rows.size());
  duckdb::Vector out{duckdb::LogicalType::GEOMETRY(), rows.size()};
  out.Shred(data, rows.size());
  return out;
}

void ExpectRows(const duckdb::Vector& vector, const Rows& rows) {
  ASSERT_EQ(vector.size(), rows.size());
  for (size_t i = 0; i != rows.size(); ++i) {
    const auto value = vector.GetValue(i);
    ASSERT_EQ(value.IsNull(), !rows[i]) << "row " << i;
    if (rows[i]) {
      EXPECT_EQ(duckdb::StringValue::Get(value), *rows[i]) << "row " << i;
    }
  }
}

void ExpectUnshreds(const irs::geo::ShreddedRows& parts, const Rows& rows) {
  constexpr duckdb::idx_t kAt = 2;
  duckdb::Vector blobs{duckdb::LogicalType::GEOMETRY(), kAt + rows.size()};
  irs::geo::Unshred(parts, rows.size(), blobs, kAt);
  const duckdb::Vector tail{blobs, kAt, kAt + rows.size()};
  ExpectRows(tail, rows);
}

std::string Trace(GeometryType type, VertexType vertex) {
  return absl::StrCat(magic_enum::enum_name(type), " ",
                      magic_enum::enum_name(vertex));
}

Rows EveryShape() {
  Rows rows{std::nullopt};
  int seed = 0;
  for (const auto vertex : kVertices) {
    for (const auto type : kShapes) {
      rows.emplace_back(Wkb(Wkt(type, vertex, ++seed)));
    }
  }
  rows.emplace_back();
  return rows;
}

void WithoutAxes(const duckdb::Vector& from, duckdb::GeometryAxes axes,
                 duckdb::Vector& to, duckdb::idx_t count) {
  duckdb::FlatVector::SetSize(to, count);
  duckdb::FlatVector::ValidityMutable(to).Combine(
    duckdb::FlatVector::Validity(from), count);
  if (from.GetType().id() == duckdb::LogicalTypeId::LIST) {
    const auto size = duckdb::ListVector::GetListSize(from);
    duckdb::ListVector::Reserve(to, size);
    std::copy_n(duckdb::FlatVector::GetData<duckdb::list_entry_t>(from), count,
                duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(to));
    WithoutAxes(duckdb::ListVector::GetChild(from), axes,
                duckdb::ListVector::GetChildMutable(to), size);
    duckdb::ListVector::SetListSize(to, size);
    return;
  }
  size_t kept = 0;
  for (size_t axis = 0; axis != irs::geo::kAxes; ++axis) {
    if (axes.Has(axis)) {
      std::copy_n(duckdb::FlatVector::GetData<double>(
                    duckdb::StructVector::GetEntries(from)[axis]),
                  count,
                  duckdb::FlatVector::GetDataMutable<double>(
                    duckdb::StructVector::GetEntries(to)[kept++]));
    }
  }
}

std::string Zeroed(std::string wkb, duckdb::GeometryAxes axes) {
  struct Sink {
    void Begin(GeometryShape shape, uint32_t) { vertex = shape.vertex; }
    void Part(const irs::geo::Vertices& vertices) {
      for (size_t axis = 0; axis != irs::geo::kAxes; ++axis) {
        for (duckdb::idx_t at = 0;
             vertices.Has(axis) && !axes.Has(axis) && at != vertices.size();
             ++at) {
          std::memset(const_cast<uint8_t*>(vertices.DataAt(axis, at)), 0,
                      sizeof(double));
        }
      }
    }
    void End() {}

    duckdb::GeometryAxes axes;
    VertexType vertex = VertexType::XY;
  };
  Sink sink{.axes = axes};
  irs::geo::BlobStream{duckdb::string_t{wkb}, sink}.Read();
  return wkb;
}

const std::array kEmpty = {
  "POINT EMPTY",           "POINT Z EMPTY",
  "LINESTRING EMPTY",      "POLYGON EMPTY",
  "MULTIPOINT EMPTY",      "MULTIPOINT ((1 2), EMPTY)",
  "MULTILINESTRING EMPTY", "MULTILINESTRING ((0 0, 1 1), EMPTY)",
  "MULTIPOLYGON EMPTY",    "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), EMPTY)",
};

const std::array kCollections = {
  "GEOMETRYCOLLECTION EMPTY",
  "GEOMETRYCOLLECTION (POINT (7 8), LINESTRING (0 0, 9 9))",
  "GEOMETRYCOLLECTION Z (POINT Z (7 8 9))",
};

TEST(GeometryShreddingTests, OneShapeKeepsItsOwnLayout) {
  for (const auto type : kShapes) {
    for (const auto vertex : kVertices) {
      SCOPED_TRACE(Trace(type, vertex));
      const Rows rows = {Wkb(Wkt(type, vertex, 1)), std::nullopt,
                         Wkb(Wkt(type, vertex, 2))};
      const auto layout = LayoutFor(rows);
      EXPECT_EQ(layout, (GeometryLayout{irs::geo::ListsOf(type), vertex}));
      const auto parts = Parts(rows, layout);
      EXPECT_EQ(parts.shapes.GetType(), irs::geo::ShapeType(layout));
      EXPECT_EQ(irs::geo::LayoutOf(parts.shapes.GetType()), layout);
      EXPECT_FALSE(parts.HasOthers());
      ASSERT_EQ(parts.kinds.GetVectorType(),
                duckdb::VectorType::CONSTANT_VECTOR);
      const GeometryShape shape{type, vertex};
      EXPECT_EQ(parts.kinds.GetValue(0).GetValue<uint8_t>(), shape.Code());
      EXPECT_EQ(GeometryShape::Of(shape.Code()), shape);
      EXPECT_TRUE(irs::geo::IsLayoutOf(layout, shape.Code()));
      ExpectUnshreds(parts, rows);
    }
  }
}

TEST(GeometryShreddingTests, AnyTwoShapesShareALayout) {
  for (const auto type : kShapes) {
    for (const auto vertex : kVertices) {
      for (const auto other_type : kShapes) {
        for (const auto other_vertex : kVertices) {
          SCOPED_TRACE(absl::StrCat(Trace(type, vertex), " beside ",
                                    Trace(other_type, other_vertex)));
          const Rows rows = {Wkb(Wkt(type, vertex, 1)),
                             Wkb(Wkt(other_type, other_vertex, 2)),
                             std::nullopt, Wkb(Wkt(type, vertex, 3))};
          const auto parts = Parts(rows, LayoutFor(rows));
          EXPECT_FALSE(parts.HasOthers());
          irs::geo::Check(parts, rows.size(),
                          irs::geo::LayoutOf(parts.shapes.GetType()));
          ExpectUnshreds(parts, rows);
        }
      }
    }
  }
}

void AppendShape(std::mt19937& random, GeometryShape shape, std::string& blob) {
  const auto append = [&](auto value) {
    blob.append(reinterpret_cast<const char*>(&value), sizeof(value));
  };
  const auto count = [&](uint32_t most) {
    const auto n = static_cast<uint32_t>(random() % (most + 1));
    append(n);
    return n;
  };
  const auto vertices = [&](uint32_t n) {
    for (uint32_t i = 0; i != n * duckdb::GetDimensions(shape.vertex); ++i) {
      append(static_cast<double>(random() % 100000) / 8);
    }
  };
  append(uint8_t{1});
  append(duckdb::WKBTypeCode::Encode(shape.type, shape.vertex));
  if (shape.type == GeometryType::POINT) {
    vertices(1);
  } else if (shape.type == GeometryType::LINESTRING) {
    vertices(count(9));
  } else {
    for (auto part = count(3); part != 0; --part) {
      if (shape.type == GeometryType::POLYGON) {
        vertices(count(9));
      } else {
        AppendShape(random, {irs::geo::PartOf(shape.type), shape.vertex}, blob);
      }
    }
  }
}

TEST(GeometryShreddingTests, RebuiltBlobsAreTheOriginals) {
  std::mt19937 random{11};
  const auto any_of = [&](const auto& values) {
    return values[random() % values.size()];
  };
  const auto collection = Wkb(kCollections[1]);
  for (size_t round = 0; round != 2000; ++round) {
    SCOPED_TRACE(round);
    const bool one_type = random() % 2 == 0;
    const bool one_vertex = random() % 4 != 0;
    const auto gaps = random() % 3 == 0 ? 5U : 0U;
    const auto others = random() % 8 == 0 ? 5U : 0U;
    const GeometryShape first{any_of(kShapes), any_of(kVertices)};
    Rows rows;
    for (auto left = 1 + random() % 40; left != 0; --left) {
      if (gaps != 0 && random() % gaps == 0) {
        rows.emplace_back();
      } else if (others != 0 && random() % others == 0) {
        rows.emplace_back(collection);
      } else {
        AppendShape(random,
                    {one_type ? first.type : any_of(kShapes),
                     one_vertex ? first.vertex : any_of(kVertices)},
                    rows.emplace_back("").value());
      }
    }
    const auto layout = random() % 4 == 0 ? kWidest : LayoutFor(rows);
    const auto parts = Parts(rows, layout);
    irs::geo::Check(parts, rows.size(),
                    irs::geo::LayoutOf(parts.shapes.GetType()));
    ExpectUnshreds(parts, rows);

    duckdb::Vector blobs{duckdb::LogicalType::GEOMETRY(), rows.size()};
    duckdb::FlatVector::ValidityMutable(blobs).SetAllInvalid(rows.size());
    irs::geo::Unshred(parts, rows.size(), blobs, 0);
    ExpectRows(blobs, rows);

    const auto picks = 1 + random() % 50;
    duckdb::SelectionVector sel{picks};
    Rows picked;
    for (size_t i = 0; i != picks; ++i) {
      const auto row = random() % rows.size();
      sel.set_index(i, row);
      picked.push_back(rows[row]);
    }
    ExpectRows(duckdb::Vector{Shredded(rows, layout), sel, picks}, picked);
    if (HasFailure()) {
      return;
    }
  }
  ExpectUnshreds(Parts({}, kWidest), {});
}

TEST(GeometryShreddingTests, EmptyShapesAndPartsAreShapes) {
  Rows rows{std::nullopt};
  for (const auto* wkt : kEmpty) {
    SCOPED_TRACE(wkt);
    const Rows one = {Wkb(wkt)};
    const auto parts = Parts(one, LayoutFor(one));
    EXPECT_FALSE(parts.HasOthers());
    ExpectUnshreds(parts, one);
    rows.emplace_back(one.front());
  }
  const std::string empty_ring{"\1\3\0\0\0\1\0\0\0\0\0\0\0", 13};
  rows.emplace_back(empty_ring);
  const auto parts = Parts(rows, LayoutFor(rows));
  EXPECT_FALSE(parts.HasOthers());
  ExpectUnshreds(parts, rows);
}

TEST(GeometryShreddingTests, CollectionsAndBrokenBlobsStayAsTheyAre) {
  for (const auto* wkt : kCollections) {
    SCOPED_TRACE(wkt);
    const Rows rows = {Wkb("POINT (1 2)"), Wkb(wkt), std::nullopt};
    const auto parts = Parts(rows, LayoutFor(rows));
    EXPECT_TRUE(parts.HasOthers());
    ExpectUnshreds(parts, rows);
  }
  for (const auto type : kShapes) {
    for (const auto vertex : kVertices) {
      SCOPED_TRACE(Trace(type, vertex));
      const auto good = Wkb(Wkt(type, vertex, 1));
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
      auto flag = good;
      flag[4] = 1;
      broken.emplace_back("flag bit", flag);
      if (type != GeometryType::POINT) {
        auto huge_count = good;
        huge_count.replace(5, 4, "\xff\xff\xff\xff");
        broken.emplace_back("count past the end", huge_count);
      }
      if (type >= GeometryType::MULTIPOINT) {
        auto part_order = good;
        part_order[9] = 0;
        broken.emplace_back("part in big-endian", part_order);
      }
      for (const auto& [name, blob] : broken) {
        SCOPED_TRACE(name);
        const Rows rows = {good, blob, std::nullopt, good};
        const auto parts = Parts(rows, LayoutFor({good}));
        EXPECT_TRUE(parts.HasOthers());
        ExpectUnshreds(parts, rows);
      }
    }
  }
}

TEST(GeometryShreddingTests, ShapesMoveIntoAWiderLayout) {
  for (const auto type : kShapes) {
    for (const auto vertex : kVertices) {
      SCOPED_TRACE(Trace(type, vertex));
      const Rows rows = {Wkb(Wkt(type, vertex, 1)), std::nullopt,
                         Wkb("GEOMETRYCOLLECTION (POINT (1 2))"),
                         Wkb(Wkt(type, vertex, 2))};
      const auto own = Parts(rows, LayoutFor(rows));
      const auto wide = irs::geo::Shred(own, rows.size(), kWidest);
      EXPECT_EQ(irs::geo::LayoutOf(wide.shapes.GetType()), kWidest);
      irs::geo::Check(wide, rows.size(),
                      irs::geo::LayoutOf(wide.shapes.GetType()));
      ExpectUnshreds(wide, rows);
    }
  }
}

TEST(GeometryShreddingTests, SlicedAndConstantVectorsKeepTheirRows) {
  auto rows = EveryShape();
  rows.emplace_back(Wkb(kCollections[1]));
  for (const auto& layout : {LayoutFor(rows), kWidest}) {
    const auto vector = Shredded(rows, layout);
    ASSERT_EQ(vector.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);
    ExpectRows(vector, rows);

    const std::vector<size_t> picked = {26, 3, 0, 1, 3, 25, 12, 0};
    duckdb::SelectionVector sel{picked.size()};
    Rows expected;
    for (size_t i = 0; i != picked.size(); ++i) {
      sel.set_index(i, picked[i]);
      expected.push_back(rows[picked[i]]);
    }
    const duckdb::Vector slice{vector, sel, picked.size()};
    ASSERT_EQ(slice.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);
    ExpectRows(slice, expected);
    duckdb::SelectionVector again{2};
    again.set_index(0, 6);
    again.set_index(1, 1);
    ExpectRows(duckdb::Vector{slice, again, 2}, {expected[6], expected[1]});
    ExpectRows(duckdb::Vector{vector, 5, 9},
               {rows[5], rows[6], rows[7], rows[8]});

    auto flat = duckdb::Vector::Ref(slice);
    flat.Flatten();
    ASSERT_EQ(flat.GetVectorType(), duckdb::VectorType::FLAT_VECTOR);
    ExpectRows(flat, expected);
  }
  const Rows same = {Wkb("POINT (1 2)")};
  const auto point = Shredded(same, LayoutFor(same));
  ExpectRows(duckdb::Vector{point.GetValue(0), duckdb::count_t{3}},
             {same[0], same[0], same[0]});
}

TEST(GeometryShreddingTests, VectorOperationsSeeTheSameRows) {
  auto rows = EveryShape();
  rows.emplace_back(Wkb(kCollections[1]));
  const auto count = rows.size();
  const auto blobs = Blobs(rows);
  const auto shredded = Shredded(rows, kWidest);

  const auto validity = shredded.Validity();
  EXPECT_EQ(shredded.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);
  for (size_t i = 0; i != count; ++i) {
    EXPECT_EQ(validity.IsValid(i), static_cast<bool>(rows[i])) << "row " << i;
  }
  EXPECT_EQ(duckdb::VectorOperations::CountNotNull(shredded),
            duckdb::VectorOperations::CountNotNull(blobs));
  EXPECT_EQ(shredded.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);

  duckdb::Vector copy{duckdb::LogicalType::GEOMETRY(), count};
  duckdb::VectorOperations::Copy(shredded, copy, count, 0, 0);
  duckdb::FlatVector::SetSize(copy, count);
  ExpectRows(copy, rows);

  duckdb::Vector blob_hashes{duckdb::LogicalType::HASH, count};
  duckdb::Vector shape_hashes{duckdb::LogicalType::HASH, count};
  duckdb::VectorOperations::Hash(blobs, blob_hashes, count);
  duckdb::VectorOperations::Hash(shredded, shape_hashes, count);
  for (size_t i = 0; i != count; ++i) {
    EXPECT_EQ(blob_hashes.GetValue(i), shape_hashes.GetValue(i)) << "row " << i;
  }
}

TEST(GeometryShreddingTests, VectorsShredInPlaceUnlessNothingFits) {
  auto rows = EveryShape();
  auto vector = Blobs(rows);
  irs::geo::ShredVector(vector, rows.size());
  EXPECT_EQ(vector.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);
  ExpectRows(vector, rows);

  const Rows collections = {Wkb(kCollections[0]), std::nullopt};
  auto blobs = Blobs(collections);
  irs::geo::ShredVector(blobs, collections.size());
  EXPECT_EQ(blobs.GetVectorType(), duckdb::VectorType::FLAT_VECTOR);
  ExpectRows(blobs, collections);
}

TEST(GeometryShreddingTests, ReferencesShareTheBlobsBuiltOnce) {
  const Rows rows = {Wkb("LINESTRING (1 2, 3 4)"), std::nullopt};
  const auto vector = Shredded(rows, LayoutFor(rows));
  auto first = duckdb::Vector::Ref(vector);
  auto second = duckdb::Vector::Ref(vector);
  first.Flatten();
  second.Flatten();
  EXPECT_EQ(first.GetBufferRef(), second.GetBufferRef());
  ExpectRows(second, rows);
}

TEST(GeometryShreddingTests, SerializedVectorsStayShredded) {
  auto rows = EveryShape();
  rows.emplace_back(Wkb(kCollections[1]));
  const Rows points = {Wkb("POINT (1 2)"), std::nullopt, Wkb("POINT (3 4)")};
  for (const auto& of : {rows, points}) {
    auto vector = Shredded(of, LayoutFor(of));
    for (const bool compressed : {false, true}) {
      duckdb::MemoryStream stream;
      duckdb::BinarySerializer out{stream};
      out.Begin();
      vector.Serialize(out, compressed);
      out.End();
      stream.Rewind();
      duckdb::BinaryDeserializer in{stream};
      in.Begin();
      duckdb::Vector back{duckdb::LogicalType::GEOMETRY()};
      back.Deserialize(in, of.size());
      in.End();
      EXPECT_EQ(back.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);
      ExpectRows(back, of);
    }
  }
}

TEST(GeometryShreddingTests, StatisticsMatchTheBlobs) {
  constexpr auto kNan = std::numeric_limits<double>::quiet_NaN();
  const auto type = duckdb::LogicalType::GEOMETRY();
  std::vector<Rows> cases;
  for (const auto shape : kShapes) {
    for (const auto vertex : kVertices) {
      cases.push_back(
        {Wkb(Wkt(shape, vertex, 3)), Wkb(Wkt(shape, vertex, -2))});
      cases.push_back({std::nullopt, Wkb(Wkt(shape, vertex, 3))});
      auto nan = Wkb(Wkt(shape, vertex, 5));
      std::memcpy(nan.data() + nan.size() - sizeof(double), &kNan,
                  sizeof(kNan));
      cases.push_back({Wkb(Wkt(shape, vertex, 3)), nan});
    }
  }
  cases.push_back({std::nullopt, std::nullopt, Wkb("POINT (1 2)")});
  cases.push_back(
    {Wkb("POLYGON ((0 0, 4 0, 4 4, 0 0))"),
     Wkb("MULTIPOLYGON (((9 9, 8 9, 8 8, 9 9)), ((1 1, 2 1, 2 2, 1 1)))")});
  cases.push_back({Wkb("POINT (1 2)"), Wkb("POINT Z (3 4 5)")});
  cases.push_back({Wkb("POINT (1 2)"), Wkb(kCollections[1])});
  for (const auto* wkt : kEmpty) {
    cases.push_back({Wkb(wkt)});
    cases.push_back({Wkb("POINT (-3 -4)"), Wkb(wkt)});
  }
  cases.push_back(EveryShape());
  for (size_t i = 0; i != cases.size(); ++i) {
    SCOPED_TRACE(i);
    const auto& rows = cases[i];
    auto expected = duckdb::BaseStatistics::CreateEmpty(type);
    for (const auto& row : rows) {
      expected.AddCounts(row ? 0 : 1, row ? 1 : 0);
      if (row) {
        duckdb::GeometryStats::Update(expected, duckdb::string_t{*row});
      }
    }
    for (const auto& layout : {LayoutFor(rows), kWidest}) {
      const auto actual =
        irs::geo::StatisticsOf(type, Parts(rows, layout), rows.size());
      EXPECT_EQ(actual.ToStruct().ToString(), expected.ToStruct().ToString());
      EXPECT_EQ(duckdb::GeometryStats::GetTypes(actual).ToWKBList(),
                duckdb::GeometryStats::GetTypes(expected).ToWKBList());
    }
  }
}

TEST(GeometryShreddingTests, CheckRefusesKindsThatDontFitTheShapes) {
  const Rows rows = {
    Wkb("POLYGON ((0 0, 1 0, 1 1, 0 0), (2 2, 3 3, 4 2, 2 2))")};
  const auto good = Parts(rows, LayoutFor(rows));
  const auto with_kind = [&](uint8_t code) {
    return irs::geo::ShreddedRows{
      duckdb::Vector::Ref(good.shapes),
      duckdb::Vector{duckdb::Value::UTINYINT(code), duckdb::count_t{1}},
      duckdb::Vector::Ref(good.others)};
  };
  const auto code = [](GeometryType type, VertexType vertex) {
    return GeometryShape{type, vertex}.Code();
  };
  const auto layout = irs::geo::LayoutOf(good.shapes.GetType());
  EXPECT_NO_THROW(irs::geo::Check(good, 1, layout));
  EXPECT_NO_THROW(irs::geo::Check(
    with_kind(code(GeometryType::MULTILINESTRING, VertexType::XY)), 1, layout));
  for (const uint8_t bad : {
         code(GeometryType::GEOMETRYCOLLECTION, VertexType::XY),
         code(GeometryType::MULTIPOLYGON, VertexType::XY),
         code(GeometryType::POLYGON, VertexType::XYZ),
         code(GeometryType::LINESTRING, VertexType::XY),
         code(GeometryType::POINT, VertexType::XY),
         uint8_t{8},
         uint8_t{255},
       }) {
    SCOPED_TRACE(static_cast<int>(bad));
    EXPECT_THROW(irs::geo::Check(with_kind(bad), 1, layout), irs::SqlException);
  }
}

TEST(GeometryShreddingTests, OnlyStructsOfShapesAreShreddedTypes) {
  using duckdb::LogicalType;
  const auto geometry = LogicalType::GEOMETRY();
  for (uint8_t lists = 0; lists <= irs::geo::kMostLists; ++lists) {
    for (const auto vertex : kVertices) {
      const auto shape = irs::geo::ShapeType({lists, vertex});
      EXPECT_TRUE(
        irs::geo::IsShredded(irs::geo::ShreddedType(geometry, shape)));
    }
  }
  const auto four_lists = LogicalType::LIST(irs::geo::ShapeType(kWidest));
  const auto swapped = LogicalType::STRUCT(
    {{"y", LogicalType::DOUBLE}, {"x", LogicalType::DOUBLE}});
  const auto unknown_axis = LogicalType::STRUCT({{"w", LogicalType::DOUBLE}});
  for (const auto& shape :
       {four_lists, swapped, unknown_axis, LogicalType{LogicalType::DOUBLE}}) {
    SCOPED_TRACE(shape.ToString());
    EXPECT_FALSE(irs::geo::IsShredded(irs::geo::ShreddedType(geometry, shape)));
  }
  EXPECT_FALSE(irs::geo::IsShredded(geometry));
  EXPECT_FALSE(irs::geo::IsShredded(swapped));
}

TEST(GeometryShreddingTests, AxesThatWereNotReadAreZero) {
  constexpr size_t kAxes = irs::geo::kAxes;
  const Rows rows = EveryShape();
  const auto blobs = Blobs(rows);
  const auto parts = Parts(rows, kWidest);
  for (uint8_t bits = 0; bits != 1 << kAxes; ++bits) {
    SCOPED_TRACE(static_cast<int>(bits));
    auto axes = duckdb::GeometryAxes::None();
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (bits >> axis & 1) {
        axes |= duckdb::GeometryAxes::Of(axis);
      }
    }
    const auto shape_type = irs::geo::ShapeType(kWidest.lists, axes);
    const auto type =
      irs::geo::ShreddedType(duckdb::LogicalType::GEOMETRY(), shape_type);
    ASSERT_TRUE(irs::geo::IsShredded(type));
    duckdb::Vector shapes{shape_type, rows.size()};
    WithoutAxes(parts.shapes, axes, shapes, rows.size());
    irs::geo::ShreddedRows some{std::move(shapes),
                                duckdb::Vector::Ref(parts.kinds),
                                duckdb::Vector::Ref(parts.others)};
    irs::geo::Check(some, rows.size(), kWidest);
    Rows expected;
    for (const auto& row : rows) {
      expected.emplace_back(row ? std::optional{Zeroed(*row, axes)}
                                : std::nullopt);
    }
    ExpectUnshreds(some, expected);
  }
}

TEST(GeometryShreddingTests, AnAxisWithANanIsUnknown) {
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

TEST(GeometryShreddingTests, AHeightWithANanIsUnknownOnTheGlobe) {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  struct Row {
    std::string_view text;
    double z_min;
    double z_max;
    double m_min;
    double m_max;
  };
  for (const auto& row : {
         Row{"LINESTRING ZM (1 2 3 4, 2 2 5 0, 3 2 4 2)", 3, 5, 0, 4},
         Row{"LINESTRING ZM (1 2 3 4, 2 2 nan 0, 3 2 4 2)", -kInfinity,
             kInfinity, 0, 4},
         Row{"LINESTRING ZM (1 2 3 nan, 2 2 5 0, 3 2 4 2)", 3, 5, -kInfinity,
             kInfinity},
         Row{"POINT ZM (1 2 nan 4)", -kInfinity, kInfinity, 4, 4},
         Row{"MULTIPOINT ZM (EMPTY, 1 2 3 4)", 3, 3, 4, 4},
         Row{"MULTIPOINT ZM (1 2 3 nan, EMPTY, 1 2 3 4)", 3, 3, -kInfinity,
             kInfinity},
         Row{"MULTILINESTRING ZM ((1 2 nan 4, 2 2 5 0), (1 2 3 4, 2 2 5 0))",
             -kInfinity, kInfinity, 0, 4},
       }) {
    SCOPED_TRACE(row.text);
    auto extent = duckdb::GeometryExtent::Empty();
    bool empty = false;
    const auto wkb = Wkb(row.text);
    ASSERT_NE(irs::geo::ExtendOnSphere(duckdb::string_t{wkb}, extent, empty),
              0);
    EXPECT_EQ(extent.z_min, row.z_min);
    EXPECT_EQ(extent.z_max, row.z_max);
    EXPECT_EQ(extent.m_min, row.m_min);
    EXPECT_EQ(extent.m_max, row.m_max);
  }
}

}  // namespace
