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

#include "server/formats/arrow/geoarrow.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/string_view.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shape_text.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/json/document.hpp"
#include "server/formats/arrow/format.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/function/types/geometric.hpp"

namespace duckdb {
namespace {

using Kind = GeoArrowStorage::Kind;

LogicalType TypeOf(std::string_view text) {
  if (text.empty()) {
    return LogicalType::GEOMETRY();
  }
  JSONParseError error;
  const auto doc = JSONDocument::TryParse(text.data(), text.size(), error);
  if (!doc) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid JSON in GeoArrow metadata"));
  }
  const auto& metadata = doc->GetRoot();
  if (metadata.type != JSONValueType::OBJECT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid GeoArrow metadata: not a JSON object"));
  }
  const auto model = [&] {
    const auto* edges = metadata.Get("edges");
    if (!edges || edges->type == JSONValueType::JSON_NULL) {
      return GeometryModel::PLANE;
    }
    const auto known = edges->type == JSONValueType::STRING
                         ? Geometry::ModelOfEdges(edges->GetString())
                         : std::nullopt;
    if (!known) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid GeoArrow metadata: unknown edges ",
                              edges->ToString()));
    }
    return *known;
  }();
  const auto system = [&] -> std::optional<CoordinateReferenceSystem> {
    const auto* crs = metadata.Get("crs");
    if (!crs) {
      return std::nullopt;
    }
    switch (crs->type) {
      case JSONValueType::STRING:
        return CoordinateReferenceSystem::Identify(crs->GetString());
      case JSONValueType::OBJECT:
        return CoordinateReferenceSystem::Identify(crs->ToString());
      default:
        return std::nullopt;
    }
  }();
  auto type = model == GeometryModel::SPHERE ? LogicalType::GEOGRAPHY()
                                             : LogicalType::GEOMETRY();
  return system ? GeoType::WithCRS(type, *system) : type;
}

std::unique_ptr<ArrowType> StorageOf(const ArrowSchema& schema) {
  return ArrowType::GetTypeFromFormat(schema, schema.format);
}

std::optional<ArrowFormat> UnionOf(const ArrowSchema& schema) {
  auto format = ArrowFormat::Parse(schema.format);
  return format && IsUnion(format->kind) ? std::move(format) : std::nullopt;
}

[[noreturn]] IRS_NO_INLINE void ThrowStorage(std::string_view name,
                                             const LogicalType& storage) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Arrow extension type geoarrow.", absl::AsciiStrToLower(name),
            " can't be stored as ", storage.ToString()));
}

std::optional<VertexType> VertexOf(const LogicalType& vertices,
                                   const ArrowSchema& schema,
                                   std::optional<VertexType> known) {
  const bool are_separate = vertices.id() == LogicalTypeId::STRUCT;
  const bool are_doubles =
    are_separate ? absl::c_all_of(StructType::GetChildTypes(vertices),
                                  [](const auto& axis) {
                                    return axis.second == LogicalType::DOUBLE;
                                  })
                 : vertices.id() == LogicalTypeId::ARRAY &&
                     ArrayType::GetChildType(vertices) == LogicalType::DOUBLE;
  if (!are_doubles) {
    return std::nullopt;
  }
  const auto dimensions = are_separate ? StructType::GetChildCount(vertices)
                                       : ArrayType::GetSize(vertices);
  const auto name_of = [&](uint64_t child) {
    return absl::NullSafeStringView(schema.children[child]->name);
  };
  const auto vertex = [&] -> std::optional<VertexType> {
    if (known) {
      return GetDimensions(*known) == dimensions ? known : std::nullopt;
    }
    switch (dimensions) {
      case 2:
        return VertexType::XY;
      case 3:
        return (are_separate ? name_of(2) == "m" : name_of(0) == "xym")
                 ? VertexType::XYM
                 : VertexType::XYZ;
      case 4:
        return VertexType::XYZM;
      default:
        return std::nullopt;
    }
  }();
  if (!vertex || !are_separate) {
    return vertex;
  }
  const auto axes = irs::geo::ShapeType({.lists = 0, .vertex = *vertex});
  for (uint64_t axis = 0; axis != dimensions; ++axis) {
    const auto name = name_of(axis);
    const bool is_axis = name.size() == 1 && absl::StrContains("xyzm", name);
    if (is_axis && StructType::GetChildName(axes, axis) != name) {
      return std::nullopt;
    }
  }
  return vertex;
}

std::unique_ptr<ArrowType> ReadShapes(const ArrowSchema& schema,
                                      LogicalType type, GeometryType shape,
                                      std::optional<VertexType> known_vertex) {
  auto result = StorageOf(schema);
  const auto stored = result->GetDuckType(true);
  const auto* vertices = &stored;
  const auto* field = &schema;
  uint8_t lists = 0;
  for (; vertices->id() == LogicalTypeId::LIST; ++lists) {
    vertices = &ListType::GetChildType(*vertices);
    field = field->children[0];
  }
  const auto vertex = lists == irs::geo::ListsOf(shape)
                        ? VertexOf(*vertices, *field, known_vertex)
                        : std::nullopt;
  if (!vertex) {
    ThrowStorage(irs::geo::NameOf(shape), stored);
  }
  result->SetShapes(
    std::move(type),
    {.type = vertices->id() == LogicalTypeId::STRUCT
               ? irs::geo::ShapeType({.lists = lists, .vertex = *vertex})
               : stored,
     .shape = {shape, *vertex},
     .kind = Kind::Shapes});
  return result;
}

GeometryShape ShapeOfId(int8_t id) {
  constexpr int8_t kIdsPerVertex = 10;
  const GeometryShape shape{
    .type = GeometryType{static_cast<uint8_t>(id % kIdsPerVertex)},
    .vertex = VertexType{static_cast<uint8_t>(id / kIdsPerVertex)},
  };
  if (shape.type == GeometryType::INVALID ||
      shape.type > GeometryType::GEOMETRYCOLLECTION ||
      shape.vertex > VertexType::XYZM) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Arrow extension type geoarrow.geometry can't "
                            "hold shapes with the type id ",
                            static_cast<int>(id)));
  }
  return shape;
}

std::unique_ptr<ArrowType> ReadCollections(const ArrowSchema& schema,
                                           LogicalType type);

std::unique_ptr<ArrowType> ReadUnion(const ArrowSchema& schema,
                                     LogicalType type) {
  const auto format = UnionOf(schema);
  if (!format) {
    ThrowStorage("geometry", StorageOf(schema)->GetDuckType(true));
  }
  const auto& ids = format->type_ids;
  std::vector<std::shared_ptr<ArrowType>> children;
  child_list_t<LogicalType> members;
  const auto count =
    std::min(ids.size(), static_cast<size_t>(schema.n_children));
  children.reserve(count);
  members.reserve(count);
  for (size_t i = 0; i != count; ++i) {
    const auto& child = *schema.children[i];
    const auto shape = ShapeOfId(ids[i]);
    children.push_back(
      shape.type == GeometryType::GEOMETRYCOLLECTION
        ? ReadCollections(child, LogicalType::GEOMETRY())
        : ReadShapes(child, LogicalType::GEOMETRY(), shape.type, shape.vertex));
    members.emplace_back(absl::StrCat(ids[i]), LogicalType::GEOMETRY());
  }
  auto storage = LogicalType::UNION(std::move(members));
  auto result = std::make_unique<ArrowType>(
    storage, ArrowType::CreateUnionInfo(*format, std::move(children)));
  result->SetShapes(std::move(type),
                    {.type = std::move(storage), .kind = Kind::Union});
  return result;
}

std::unique_ptr<ArrowType> ReadCollections(const ArrowSchema& schema,
                                           LogicalType type) {
  const auto list = ArrowFormat::Parse(schema.format);
  const auto shapes = list && IsList(list->kind) && schema.n_children == 1
                        ? UnionOf(*schema.children[0])
                        : std::nullopt;
  if (!shapes || shapes->type_ids.empty()) {
    ThrowStorage("geometrycollection", StorageOf(schema)->GetDuckType(true));
  }
  const auto& ids = shapes->type_ids;
  auto result = ArrowType::CreateListType(
    ReadUnion(*schema.children[0], LogicalType::GEOMETRY()), list->kind);
  result->SetShapes(
    std::move(type),
    {.type = LogicalType::LIST(LogicalType::GEOMETRY()),
     .shape = {GeometryType::GEOMETRYCOLLECTION, ShapeOfId(ids[0]).vertex},
     .kind = Kind::Collections});
  return result;
}

std::unique_ptr<ArrowType> ReadTexts(std::string_view name,
                                     const ArrowSchema& schema,
                                     LogicalType type, Kind kind) {
  auto result = StorageOf(schema);
  const LogicalType wanted =
    kind == Kind::Text ? LogicalType::VARCHAR : LogicalType::BLOB;
  if (result->GetDuckType() != wanted) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(name, " column must have a ",
                            kind == Kind::Text ? "varchar" : "blob",
                            " storage type, got format '", schema.format, "'"));
  }
  result->SetShapes(std::move(type), {.type = wanted, .kind = kind});
  return result;
}

std::unique_ptr<ArrowType> ReadBoxes(const ArrowSchema& schema) {
  auto result = StorageOf(schema);
  const auto stored = result->GetDuckType(true);
  for (const auto& box : {irs::pg::BOX2D(), irs::pg::BOX3D()}) {
    if (stored == LogicalType::STRUCT(StructType::GetChildTypes(box))) {
      result->SetType(box);
      break;
    }
  }
  return result;
}

void WriteCRS(JSONStringWriter& writer, const CoordinateReferenceSystem& crs) {
  const auto converted = crs.ToProjJson();
  const auto& written = converted ? *converted : crs;
  const auto& definition = written.GetDefinition();
  if (written.GetType() == CoordinateReferenceSystemType::PROJJSON) {
    JSONParseError error;
    const auto document =
      JSONDocument::TryParse(definition.data(), definition.size(), error);
    if (!document) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Could not parse PROJJSON CRS for GeoArrow metadata"));
    }
    writer.Key("crs_type");
    writer.String("projjson");
    writer.Key("crs");
    writer.Value(document->GetRoot());
    return;
  }
  const auto type = [&] -> std::string_view {
    switch (written.GetType()) {
      case CoordinateReferenceSystemType::AUTH_CODE:
        return "authority_code";
      case CoordinateReferenceSystemType::SRID:
        return "srid";
      case CoordinateReferenceSystemType::WKT2_2019:
        return "wkt2:2019";
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Could not serialize CRS of type ",
                                static_cast<int>(written.GetType()),
                                " for GeoArrow metadata"));
    }
  }();
  writer.Key("crs_type");
  writer.String(type);
  writer.Key("crs");
  writer.String(definition);
}

}  // namespace

void GeoArrowStorage::ToShapes(Vector& storage, idx_t count,
                               Vector& result) const {
  switch (kind) {
    case Kind::Binary:
      return Geometry::FromStoredBinary(storage, result, count);
    case Kind::Text:
      return Geometry::FromStoredText(storage, result, count);
    case Kind::Shapes:
      return Geometry::FromStoredShapes(shape, storage, result, count);
    case Kind::Union:
      return Geometry::FromStoredUnion(storage, result, count);
    case Kind::Collections:
      return Geometry::FromStoredCollections(shape.vertex, storage, result,
                                             count);
  }
}

std::unique_ptr<ArrowType> GeoArrowType(std::string_view name,
                                        const ArrowSchema& schema,
                                        std::string_view metadata) {
  if (name == "geoarrow.box") {
    return ReadBoxes(schema);
  }
  auto type = TypeOf(metadata);
  if (absl::EndsWith(name, ".wkb") || absl::EndsWith(name, ".wkt")) {
    return ReadTexts(name, schema, std::move(type),
                     name.back() == 't' ? Kind::Text : Kind::Binary);
  }
  absl::ConsumePrefix(&name, "geoarrow.");
  if (name == "geometry") {
    return ReadUnion(schema, std::move(type));
  }
  if (name == "geometrycollection") {
    return ReadCollections(schema, std::move(type));
  }
  return ReadShapes(schema, std::move(type), Geometry::TypeOfEncoding(name),
                    std::nullopt);
}

std::string GeoArrowMetadata(const LogicalType& type) {
  JSONStringWriter writer(JSONWriteFlags::NONE);
  writer.StartObject();
  if (type.id() == LogicalTypeId::GEOGRAPHY) {
    writer.Key("edges");
    writer.String("spherical");
  }
  if (const auto* crs = GeoType::GetCRS(type)) {
    WriteCRS(writer, *crs);
  }
  writer.EndObject();
  return writer.ToString();
}

}  // namespace duckdb
