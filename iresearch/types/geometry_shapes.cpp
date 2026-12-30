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
#include <absl/strings/match.h>

#include <array>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shape_text.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowNullPart() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid geometry: a part or a coordinate of a shape is NULL"));
}

class ShapeParts {
 public:
  explicit ShapeParts(const Vector& shapes) : _arrays{shapes} {
    const auto* vector = &shapes;
    for (uint8_t level = 0; level != _arrays.layout.lists; ++level) {
      vector = &ListVector::GetChild(*vector);
      _parts[level] = &FlatVector::Validity(*vector);
      _whole &= _parts[level]->CannotHaveNull();
    }
    for (const auto& axis : StructVector::GetEntries(*vector)) {
      _axes[_dimensions] = &FlatVector::Validity(axis);
      _whole &= _axes[_dimensions++]->CannotHaveNull();
    }
  }

  void CheckNulls(idx_t count) const {
    if (_whole) {
      return;
    }
    for (idx_t row = 0; row != count; ++row) {
      const auto at = _arrays.rows.sel->get_index(row);
      if (!_arrays.rows.validity.RowIsValid(at)) {
        continue;
      }
      if (_arrays.layout.lists == 0) {
        CheckVertices({at, 1});
      } else {
        CheckParts(0, _arrays.lists[0][at]);
      }
    }
  }

  bool HasEmptyRing(idx_t count) const {
    for (idx_t row = 0; row != count; ++row) {
      const auto at = _arrays.rows.sel->get_index(row);
      if (_arrays.rows.validity.RowIsValid(at) &&
          HasEmptyRing(0, _arrays.lists[0][at])) {
        return true;
      }
    }
    return false;
  }

 private:
  void CheckVertices(const list_entry_t& vertices) const {
    for (size_t axis = 0; axis != _dimensions; ++axis) {
      if (!_axes[axis]->CheckAllValid(vertices.offset + vertices.length,
                                      vertices.offset)) {
        ThrowNullPart();
      }
    }
  }

  void CheckParts(uint8_t level, const list_entry_t& parts) const {
    const auto end = parts.offset + parts.length;
    if (!_parts[level]->CheckAllValid(end, parts.offset)) {
      ThrowNullPart();
    }
    if (level + 1 == _arrays.layout.lists) {
      CheckVertices(parts);
      return;
    }
    for (auto part = parts.offset; part != end; ++part) {
      CheckParts(level + 1, _arrays.lists[level + 1][part]);
    }
  }

  bool HasEmptyRing(uint8_t level, const list_entry_t& parts) const {
    if (level + 1 == _arrays.layout.lists) {
      return parts.length == 0;
    }
    for (idx_t part = 0; part != parts.length; ++part) {
      if (HasEmptyRing(level + 1,
                       _arrays.lists[level + 1][parts.offset + part])) {
        return true;
      }
    }
    return false;
  }

  irs::geo::ShapeArrays _arrays;
  std::array<const ValidityMask*, irs::geo::kMostLists> _parts{};
  std::array<const ValidityMask*, irs::geo::kAxes> _axes{};
  size_t _dimensions = 0;
  bool _whole = true;
};

Vector SeparateVertices(Vector& vertices, VertexType vertex) {
  const auto count = vertices.size();
  const auto width = GetDimensions(vertex);
  auto& values = ArrayVector::GetChildMutable(vertices);
  values.Flatten();
  const auto& values_validity = FlatVector::Validity(values);
  Vector out{irs::geo::ShapeType({.lists = 0, .vertex = vertex}), count};
  FlatVector::SetSize(out, count);
  FlatVector::ValidityMutable(out).Initialize(FlatVector::Validity(vertices));
  auto& axes = StructVector::GetEntries(out);
  irs::Resolve(vertex, [&]<VertexType VERTEX> {
    constexpr size_t kWidth = GetDimensions(VERTEX);
    const auto* from = FlatVector::GetData<double>(values);
    std::array<double*, kWidth> to;
    for (size_t axis = 0; axis != kWidth; ++axis) {
      to[axis] = FlatVector::GetDataMutable<double>(axes[axis]);
    }
    for (idx_t i = 0; i != count; ++i) {
      for (size_t axis = 0; axis != kWidth; ++axis) {
        to[axis][i] = from[i * kWidth + axis];
      }
    }
  });
  for (idx_t i = 0; values_validity.CanHaveNull() && i != count; ++i) {
    if (!values_validity.CheckAllValid((i + 1) * width, i * width)) {
      FlatVector::ValidityMutable(axes[0]).SetInvalid(i);
    }
  }
  return out;
}

Vector SeparateAxes(Vector& shapes, VertexType vertex) {
  if (shapes.GetType().id() == LogicalTypeId::ARRAY) {
    return SeparateVertices(shapes, vertex);
  }
  const auto parts = SeparateAxes(ListVector::GetChildMutable(shapes), vertex);
  auto buffer = std::make_shared<VectorListBuffer>(
    FlatVector::GetDataMutable(shapes), count_t{shapes.size()}, parts);
  buffer->GetValidityMask().Initialize(FlatVector::Validity(shapes));
  buffer->AddAuxiliaryData(
    std::make_unique<VectorBufferHolder>(shapes.GetBufferRef()));
  return {LogicalType::LIST(parts.GetType()), std::move(buffer)};
}

const LogicalType& VertexOf(const LogicalType& type) {
  return type.id() == LogicalTypeId::LIST
           ? VertexOf(ListType::GetChildType(type))
           : type;
}

void OntoGlobe(const Vector& geometries, idx_t count, Vector& result) {
  irs::geo::OntoGlobe(geometries, count, result,
                      [](std::string_view) { irs::geo::ThrowOffGlobe(); });
}

template<typename Source, typename Read>
void ReadBlobs(const Vector& source, Vector& result, idx_t count, Read&& read) {
  if (ModelOf(result.GetType()) == GeometryModel::SPHERE) {
    Vector geometries{LogicalType::GEOMETRY(), count};
    ReadBlobs<Source>(source, geometries, count, read);
    OntoGlobe(geometries, count, result);
    return;
  }
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<Source, string_t>(
    source, result, count,
    [&](const Source& stored) { return read(stored, heap); });
}

auto Parsing(auto parse) {
  return [parse, error = std::string{}](const string_t& stored,
                                        StringHeap& heap) mutable {
    string_t shape;
    if (!parse(stored, shape, heap, error)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(error));
    }
    return shape;
  };
}

void ReadShapes(GeometryType type, Vector shapes, Vector& result, idx_t count) {
  if (ModelOf(result.GetType()) == GeometryModel::SPHERE) {
    Vector geometries{LogicalType::GEOMETRY(), nullptr};
    ReadShapes(type, std::move(shapes), geometries, count);
    OntoGlobe(geometries, count, result);
    return;
  }
  const ShapeParts parts{shapes};
  parts.CheckNulls(count);
  const bool has_empty_ring =
    (type == GeometryType::POLYGON || type == GeometryType::MULTIPOLYGON) &&
    parts.HasEmptyRing(count);
  if (!has_empty_ring) {
    irs::geo::MakeShapes(type, std::move(shapes), count, result);
    return;
  }
  Vector geometries{result.GetType(), nullptr};
  irs::geo::MakeShapes(type, std::move(shapes), count, geometries);
  Geometry::FromStoredBinary(geometries, result, count);
}

}  // namespace

std::optional<GeometryModel> Geometry::ModelOfEdges(std::string_view edges) {
  constexpr std::array<std::string_view, 5> kArcs = {
    "spherical", "vincenty", "thomas", "andoyer", "karney"};
  if (absl::EqualsIgnoreCase(edges, "planar")) {
    return GeometryModel::PLANE;
  }
  const bool are_arcs = absl::c_any_of(kArcs, [&](std::string_view known) {
    return absl::EqualsIgnoreCase(edges, known);
  });
  return are_arcs ? std::optional{GeometryModel::SPHERE} : std::nullopt;
}

GeometryType Geometry::TypeOfEncoding(std::string_view encoding) {
  for (auto type = GeometryType::POINT; type <= GeometryType::MULTIPOLYGON;
       type =
         GeometryType{static_cast<uint8_t>(std::to_underlying(type) + 1)}) {
    if (absl::EqualsIgnoreCase(encoding, irs::geo::NameOf(type))) {
      return type;
    }
  }
  return GeometryType::INVALID;
}

void Geometry::FromStoredBinary(const Vector& source, Vector& result,
                                idx_t count) {
  ReadBlobs<string_t>(source, result, count,
                      Parsing([](const string_t& wkb, string_t& shape,
                                 StringHeap& heap, std::string& error) {
                        return TryFromBinary(wkb, shape, heap,
                                             BrokenShapes::KEEP, error);
                      }));
}

void Geometry::FromStoredText(const Vector& source, Vector& result,
                              idx_t count) {
  ReadBlobs<string_t>(source, result, count, Parsing(TryFromWKT));
}

void Geometry::FromStoredShapes(GeometryShape shape, Vector& source,
                                Vector& result, idx_t count) {
  const bool are_separate =
    VertexOf(source.GetType()).id() == LogicalTypeId::STRUCT;
  ReadShapes(
    shape.type,
    are_separate ? Vector::Ref(source) : SeparateAxes(source, shape.vertex),
    result, count);
}

void Geometry::FromStoredUnion(const Vector& source, Vector& result,
                               idx_t count) {
  if (ModelOf(result.GetType()) == GeometryModel::SPHERE) {
    Vector geometries{LogicalType::GEOMETRY(), nullptr};
    FromStoredUnion(source, geometries, count);
    OntoGlobe(geometries, count, result);
    return;
  }
  const std::span members{StructVector::GetEntries(source)};
  irs::geo::ChooseShapes(members.subspan(1),
                         FlatVector::GetData<uint8_t>(members[0]),
                         FlatVector::Validity(source), count, result);
}

void Geometry::FromStoredCollections(VertexType vertex, const Vector& source,
                                     Vector& result, idx_t count) {
  const auto& parts = ListVector::GetChild(source);
  parts.Flatten();
  const auto& parts_validity = FlatVector::Validity(parts);
  const auto* blobs = FlatVector::GetData<string_t>(parts);
  ReadBlobs<list_entry_t>(
    source, result, count,
    [&](const list_entry_t& collection, StringHeap& heap) {
      const auto end = collection.offset + collection.length;
      if (!parts_validity.CheckAllValid(end, collection.offset)) {
        ThrowNullPart();
      }
      const std::span shapes{blobs + collection.offset, collection.length};
      if (!absl::c_all_of(shapes, [&](const string_t& shape) {
            return GetType(shape).second == vertex;
          })) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("invalid geometry: the shapes of a collection "
                                "don't all have the same axes"));
      }
      return irs::geo::ShapeWriter{heap}.Collection(
        {GeometryType::GEOMETRYCOLLECTION, vertex}, shapes);
    });
}

}  // namespace duckdb
