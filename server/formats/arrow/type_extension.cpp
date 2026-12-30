////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/arrow/type_extension.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/string_view.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/hash.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shape_text.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/schema_metadata.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/formats/arrow/to_arrow_schema.hpp"
#include "server/formats/arrow/type_info.hpp"
#include "server/formats/parquet/variant_iterator.hpp"
#include "server/function/types/geometric.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

std::unique_ptr<ArrowStringInfo> StringInfoOf(std::string_view format,
                                              char data,
                                              std::string_view type) {
  const auto size = [&] -> std::optional<ArrowVariableSizeType> {
    if (format == std::string_view{&data, 1}) {
      return ArrowVariableSizeType::NORMAL;
    }
    if (format.size() == 1 && absl::ascii_tolower(format[0]) == data) {
      return ArrowVariableSizeType::SUPER_SIZE;
    }
    if (format.size() == 2 && format[0] == 'v' && format[1] == data) {
      return ArrowVariableSizeType::VIEW;
    }
    return std::nullopt;
  }();
  if (!size) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Arrow extension type \"", format,
                            "\" not supported for ", type));
  }
  return std::make_unique<ArrowStringInfo>(*size);
}

const char* BinaryFormat(ClientContext& context) {
  const auto options =
    sdb::ConnectionContext::Get(context).GetClientProperties();
  if (options.arrow_output_version >= ArrowFormatVersion::V1_4) {
    // >= 1.4 appends the binary view (4-buffer) layout; declare it to match.
    return "vz";
  }
  return options.arrow_offset_size == ArrowOffsetSize::LARGE ? "Z" : "z";
}

void SetMetadata(DuckDBArrowSchemaHolder& root_holder, ArrowSchema& schema,
                 const ArrowSchemaMetadata& metadata) {
  root_holder.metadata_info.emplace_back(metadata.SerializeMetadata());
  schema.metadata = root_holder.metadata_info.back().get();
}

}  // namespace

ArrowTypeExtension::ArrowTypeExtension(
  std::string extension_name, std::string arrow_format,
  std::shared_ptr<ArrowTypeExtensionData> type)
  : extension_metadata(std::move(extension_name), {}, {},
                       std::move(arrow_format)),
    type_extension(std::move(type)) {}

ArrowTypeExtension::ArrowTypeExtension(
  ArrowExtensionMetadata& extension_metadata, std::unique_ptr<ArrowType> type)
  : extension_metadata(extension_metadata) {
  type_extension =
    std::make_shared<ArrowTypeExtensionData>(type->GetDuckType());
}

ArrowExtensionMetadata::ArrowExtensionMetadata(std::string extension_name,
                                               std::string vendor_name,
                                               std::string type_name,
                                               std::string arrow_format)
  : extension_name(std::move(extension_name)),
    vendor_name(std::move(vendor_name)),
    type_name(std::move(type_name)),
    arrow_format(std::move(arrow_format)) {}

hash_t ArrowExtensionMetadata::GetHash() const {
  const auto h_extension = Hash(extension_name.c_str());
  const auto h_vendor = Hash(vendor_name.c_str());
  const auto h_type = Hash(type_name.c_str());
  // Most arrow extensions are unique on the extension name
  // However we use arrow.opaque as all the non-canonical extensions, hence we
  // do a hash-aroo of all.
  return CombineHash(h_extension, CombineHash(h_vendor, h_type));
}

std::string ArrowExtensionMetadata::GetExtensionName() const {
  return extension_name;
}

std::string ArrowExtensionMetadata::GetVendorName() const {
  return vendor_name;
}

std::string ArrowExtensionMetadata::GetTypeName() const { return type_name; }

std::string ArrowExtensionMetadata::GetArrowFormat() const {
  return arrow_format;
}

void ArrowExtensionMetadata::SetArrowFormat(std::string arrow_format_p) {
  arrow_format = std::move(arrow_format_p);
}

bool ArrowExtensionMetadata::IsCanonical() const {
  D_ASSERT((!vendor_name.empty() && !type_name.empty()) ||
           (vendor_name.empty() && type_name.empty()));
  return vendor_name.empty();
}

bool ArrowExtensionMetadata::operator==(
  const ArrowExtensionMetadata& other) const {
  return extension_name == other.extension_name &&
         type_name == other.type_name && vendor_name == other.vendor_name;
}

ArrowTypeExtension::ArrowTypeExtension(
  std::string vendor_name, std::string type_name, std::string arrow_format,
  std::shared_ptr<ArrowTypeExtensionData> type)
  : extension_metadata(ArrowExtensionMetadata::ARROW_EXTENSION_NON_CANONICAL,
                       std::move(vendor_name), std::move(type_name),
                       std::move(arrow_format)),
    type_extension(std::move(type)) {}

ArrowTypeExtension::ArrowTypeExtension(
  std::string extension_name, populate_arrow_schema_t populate_arrow_schema,
  get_type_t get_type, std::shared_ptr<ArrowTypeExtensionData> type)
  : populate_arrow_schema(populate_arrow_schema),
    get_type(get_type),
    extension_metadata(std::move(extension_name), {}, {}, {}),
    type_extension(std::move(type)) {}

ArrowTypeExtension::ArrowTypeExtension(
  std::string vendor_name, std::string type_name,
  populate_arrow_schema_t populate_arrow_schema, get_type_t get_type,
  std::shared_ptr<ArrowTypeExtensionData> type,
  cast_arrow_duck_t arrow_to_duckdb, cast_duck_arrow_t duckdb_to_arrow)
  : populate_arrow_schema(populate_arrow_schema),
    get_type(get_type),
    extension_metadata(ArrowExtensionMetadata::ARROW_EXTENSION_NON_CANONICAL,
                       std::move(vendor_name), std::move(type_name), {}),
    type_extension(std::move(type)) {
  type_extension->arrow_to_duckdb = arrow_to_duckdb;
  type_extension->duckdb_to_arrow = duckdb_to_arrow;
}

ArrowExtensionMetadata ArrowTypeExtension::GetInfo() const {
  return extension_metadata;
}

std::unique_ptr<ArrowType> ArrowTypeExtension::GetType(
  ClientContext& context, const ArrowSchema& schema,
  const ArrowSchemaMetadata& schema_metadata) const {
  if (get_type) {
    return get_type(context, schema, schema_metadata);
  }
  // FIXME: THis is not good
  auto duckdb_type = type_extension->GetDuckDBType();
  return std::make_unique<ArrowType>(duckdb_type);
}

std::shared_ptr<ArrowTypeExtensionData> ArrowTypeExtension::GetTypeExtension()
  const {
  return type_extension;
}

LogicalType ArrowTypeExtension::GetLogicalType() const {
  return type_extension->GetDuckDBType();
}

void ArrowTypeExtension::PopulateArrowSchema(
  DuckDBArrowSchemaHolder& root_holder, ArrowSchema& child,
  const LogicalType& duckdb_type, ClientContext& context,
  const ArrowTypeExtension& extension) {
  if (extension.populate_arrow_schema) {
    extension.populate_arrow_schema(root_holder, child, duckdb_type, context,
                                    extension);
    return;
  }

  // We do the default way of populating the schema
  root_holder.extension_format.push_back(
    AddName(extension.extension_metadata.GetArrowFormat()));

  child.format = root_holder.extension_format.back().get();
  ArrowSchemaMetadata schema_metadata;
  if (extension.extension_metadata.IsCanonical()) {
    schema_metadata = ArrowSchemaMetadata::ArrowCanonicalType(
      extension.extension_metadata.GetExtensionName());
  } else {
    schema_metadata = ArrowSchemaMetadata::NonCanonicalType(
      extension.extension_metadata.GetTypeName(),
      extension.extension_metadata.GetVendorName());
  }
  SetMetadata(root_holder, child, schema_metadata);
}

namespace {

struct ArrowTypeExtensionSet {
  irs::containers::NodeHashMap<ArrowExtensionMetadata, ArrowTypeExtension,
                               HashArrowTypeExtension>
    type_extensions;

  void Add(const ArrowTypeExtension& extension) {
    [[maybe_unused]] const auto added =
      type_extensions.try_emplace(extension.GetInfo(), extension).second;
    SDB_ASSERT(added);
  }

  const ArrowTypeExtension* Find(const LogicalType& type) const {
    const auto entry = absl::c_find_if(type_extensions, [&](const auto& each) {
      const auto known = each.second.GetLogicalType();
      return known.id() == type.id() && known.Oid() == type.BaseOid();
    });
    return entry == type_extensions.end() ? nullptr : &entry->second;
  }
};

const ArrowTypeExtensionSet& ArrowExtensions();

}  // namespace

ArrowTypeExtension GetArrowExtension(ArrowExtensionMetadata info) {
  auto& type_extensions = ArrowExtensions().type_extensions;
  auto entry = type_extensions.find(info);
  if (entry == type_extensions.end()) {
    auto og_info = info;
    info.SetArrowFormat("");
    entry = type_extensions.find(info);
    if (entry == type_extensions.end()) {
      auto format = og_info.GetArrowFormat();
      auto type = ArrowType::GetTypeFromFormat(format);
      return ArrowTypeExtension(og_info, std::move(type));
    }
  }
  return entry->second;
}

ArrowTypeExtension GetArrowExtension(const LogicalType& type) {
  return *ArrowExtensions().Find(type);
}

bool HasArrowExtension(const LogicalType& type) {
  return static_cast<bool>(ArrowExtensions().Find(type));
}

bool HasArrowExtension(ArrowExtensionMetadata info) {
  auto& type_extensions = ArrowExtensions().type_extensions;
  if (type_extensions.find(info) != type_extensions.end()) {
    return true;
  }
  info.SetArrowFormat("");
  return type_extensions.find(info) != type_extensions.end();
}

struct ArrowJson {
  static std::unique_ptr<ArrowType> GetType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    return std::make_unique<ArrowType>(
      LogicalType::JSON(), StringInfoOf(schema.format, 'u', "arrow.json"));
  }

  static void PopulateSchema(DuckDBArrowSchemaHolder& root_holder,
                             ArrowSchema& schema, const LogicalType& type,
                             ClientContext& context,
                             const ArrowTypeExtension& extension) {
    SetMetadata(root_holder, schema,
                ArrowSchemaMetadata::ArrowCanonicalType(
                  extension.GetInfo().GetExtensionName()));
    const auto options =
      sdb::ConnectionContext::Get(context).GetClientProperties();
    if (options.arrow_offset_size == ArrowOffsetSize::LARGE) {
      schema.format = "U";
    } else {
      schema.format = "u";
    }
  }
};

struct ArrowBit {
  static std::unique_ptr<ArrowType> GetType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    return std::make_unique<ArrowType>(
      LogicalType::BIT, StringInfoOf(schema.format, 'z', "BIT type"));
  }

  static void PopulateSchema(DuckDBArrowSchemaHolder& root_holder,
                             ArrowSchema& schema, const LogicalType& type,
                             ClientContext& context,
                             const ArrowTypeExtension& extension) {
    SetMetadata(root_holder, schema,
                ArrowSchemaMetadata::NonCanonicalType(
                  extension.GetInfo().GetTypeName(),
                  extension.GetInfo().GetVendorName()));
    schema.format = BinaryFormat(context);
  }
};

struct ArrowBignum {
  static std::unique_ptr<ArrowType> GetType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    return std::make_unique<ArrowType>(
      LogicalType::BIGNUM, StringInfoOf(schema.format, 'z', "Bignum"));
  }

  static void PopulateSchema(DuckDBArrowSchemaHolder& root_holder,
                             ArrowSchema& schema, const LogicalType& type,
                             ClientContext& context,
                             const ArrowTypeExtension& extension) {
    SetMetadata(root_holder, schema,
                ArrowSchemaMetadata::NonCanonicalType(
                  extension.GetInfo().GetTypeName(),
                  extension.GetInfo().GetVendorName()));
    schema.format = BinaryFormat(context);
  }
};

struct ArrowBool8 {
  static void ArrowToDuck(ClientContext& context, Vector& source,
                          Vector& result, idx_t count) {
    auto source_ptr = FlatVector::GetData<int8_t>(source);
    auto result_data = FlatVector::Writer<bool>(result, count);
    for (idx_t i = 0; i < count; i++) {
      result_data.WriteValue(source_ptr[i]);
    }
  }
  static void DuckToArrow(ClientContext& context, const Vector& source,
                          Vector& result, idx_t count) {
    auto entries = source.Values<bool>();
    auto result_data = FlatVector::Writer<int8_t>(result, count);
    for (idx_t i = 0; i < count; i++) {
      auto entry = entries[i];
      if (entry.IsValid()) {
        result_data.WriteValue(static_cast<int8_t>(entry.GetValue()));
      } else {
        result_data.WriteNull();
      }
    }
  }
};

struct ArrowGeometry {
  static LogicalType TypeOf(const ArrowSchemaMetadata& schema_metadata) {
    const auto text =
      schema_metadata.GetOption(ArrowSchemaMetadata::ARROW_METADATA_KEY);
    if (text.empty()) {
      return LogicalType::GEOMETRY();
    }
    JSONParseError error;
    const auto doc = JSONDocument::TryParse(text.data(), text.size(), error);
    if (!doc) {
      throw SerializationException("Invalid JSON in GeoArrow metadata");
    }
    const auto metadata = doc->GetRoot();
    if (!metadata.IsObject()) {
      throw SerializationException(
        "Invalid GeoArrow metadata: not a JSON object");
    }
    const auto model = [&] {
      const auto edges = metadata.GetMember("edges");
      if (!edges.IsValid() || edges.IsNull()) {
        return GeometryModel::PLANE;
      }
      const auto known = edges.IsString()
                           ? Geometry::ModelOfEdges(edges.GetString())
                           : std::nullopt;
      if (!known) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Invalid GeoArrow metadata: unknown edges ",
                                edges.ToString()));
      }
      return *known;
    }();
    const auto system = [&] -> std::optional<CoordinateReferenceSystem> {
      const auto crs = metadata.GetMember("crs");
      if (crs.IsString()) {
        return CoordinateReferenceSystem::Identify(crs.GetString());
      }
      if (crs.IsObject()) {
        return CoordinateReferenceSystem::Identify(crs.ToString());
      }
      return std::nullopt;
    }();
    auto type = model == GeometryModel::SPHERE ? LogicalType::GEOGRAPHY()
                                               : LogicalType::GEOMETRY();
    return system ? GeoType::WithCRS(type, *system) : type;
  }

  static std::unique_ptr<ArrowType> StorageOf(ClientContext& context,
                                              const ArrowSchema& schema) {
    auto format = std::string{schema.format};
    return ArrowType::GetTypeFromFormat(context, schema, format);
  }

  static void SetStorage(ArrowType& arrow_type, const LogicalType& type,
                         const LogicalType& storage, cast_arrow_duck_t cast) {
    arrow_type.SetExtension(
      type, std::make_shared<ArrowTypeExtensionData>(type, storage, cast));
  }

  [[noreturn]] IRS_NO_INLINE static void ThrowStorage(
    std::string_view name, const LogicalType& storage) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Arrow extension type geoarrow.", absl::AsciiStrToLower(name),
              " can't be stored as ", storage.ToString()));
  }

  static std::optional<VertexType> VertexOf(const LogicalType& vertices,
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

  static std::unique_ptr<ArrowType> ShapesType(
    ClientContext& context, const ArrowSchema& schema, const LogicalType& type,
    GeometryType shape, std::optional<VertexType> known_vertex) {
    auto result = StorageOf(context, schema);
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
    const auto cast = irs::Resolve(shape, [&]<GeometryType SHAPE> {
      return irs::Resolve(*vertex, [&]<VertexType VERTEX> -> cast_arrow_duck_t {
        return ShapesToDuck<SHAPE, VERTEX>;
      });
    });
    SetStorage(*result, type,
               vertices->id() == LogicalTypeId::STRUCT
                 ? irs::geo::ShapeType({.lists = lists, .vertex = *vertex})
                 : stored,
               cast);
    return result;
  }

  static bool IsUnion(const ArrowSchema& schema) {
    return absl::StartsWith(schema.format, "+u");
  }

  static std::unique_ptr<ArrowType> UnionType(ClientContext& context,
                                              const ArrowSchema& schema,
                                              const LogicalType& type) {
    if (!IsUnion(schema)) {
      ThrowStorage("geometry", StorageOf(context, schema)->GetDuckType(true));
    }
    const auto ids = ArrowType::UnionTypeIds(schema.format);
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
          ? CollectionType(context, child, LogicalType::GEOMETRY())
          : ShapesType(context, child, LogicalType::GEOMETRY(), shape.type,
                       shape.vertex));
      members.emplace_back(absl::StrCat(ids[i]), LogicalType::GEOMETRY());
    }
    const auto storage = LogicalType::UNION(std::move(members));
    auto result = std::make_unique<ArrowType>(
      storage, ArrowType::CreateUnionInfo(schema.format, std::move(children)));
    SetStorage(*result, type, storage, UnionToDuck);
    return result;
  }

  static std::unique_ptr<ArrowType> CollectionType(ClientContext& context,
                                                   const ArrowSchema& schema,
                                                   const LogicalType& type) {
    auto result =
      schema.n_children == 1 && IsUnion(*schema.children[0])
        ? ArrowType::CreateListType(
            UnionType(context, *schema.children[0], LogicalType::GEOMETRY()),
            schema.format)
        : nullptr;
    if (!result) {
      ThrowStorage("geometrycollection",
                   StorageOf(context, schema)->GetDuckType(true));
    }
    const auto ids = ArrowType::UnionTypeIds(schema.children[0]->format);
    const auto cast = irs::Resolve(ShapeOfId(ids[0]).vertex,
                                   [&]<VertexType VERTEX> -> cast_arrow_duck_t {
                                     return CollectionToDuck<VERTEX>;
                                   });
    SetStorage(*result, type, LogicalType::LIST(LogicalType::GEOMETRY()), cast);
    return result;
  }

  static GeometryShape ShapeOfId(int8_t id) {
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

  static std::unique_ptr<ArrowType> GetType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    auto result = std::make_unique<ArrowType>(
      LogicalType::BLOB, StringInfoOf(schema.format, 'z', "geoarrow.wkb"));
    SetStorage(*result, TypeOf(schema_metadata), LogicalType::BLOB,
               ArrowToDuck);
    return result;
  }

  static std::unique_ptr<ArrowType> GetTextType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    auto result = std::make_unique<ArrowType>(
      LogicalType::VARCHAR, StringInfoOf(schema.format, 'u', "geoarrow.wkt"));
    SetStorage(*result, TypeOf(schema_metadata), LogicalType::VARCHAR,
               TextToDuck);
    return result;
  }

  template<GeometryType SHAPE>
  static std::unique_ptr<ArrowType> GetShapesType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    return ShapesType(context, schema, TypeOf(schema_metadata), SHAPE,
                      std::nullopt);
  }

  static std::unique_ptr<ArrowType> GetUnionType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    return UnionType(context, schema, TypeOf(schema_metadata));
  }

  static std::unique_ptr<ArrowType> GetCollectionType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    return CollectionType(context, schema, TypeOf(schema_metadata));
  }

  static std::unique_ptr<ArrowType> GetBoxType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    auto result = StorageOf(context, schema);
    const auto stored = result->GetDuckType(true);
    for (const auto& box : {irs::pg::BOX2D(), irs::pg::BOX3D()}) {
      if (stored == LogicalType::STRUCT(StructType::GetChildTypes(box))) {
        result->SetExtension(box,
                             std::make_shared<ArrowTypeExtensionData>(box));
        break;
      }
    }
    return result;
  }

  static void WriteCRS(JSONStringWriter& writer,
                       const CoordinateReferenceSystem& crs) {
    const auto converted = crs.ToProjJson();
    const auto& crs_def =
      converted ? converted->GetDefinition() : crs.GetDefinition();
    const auto& crs_type = converted ? converted->GetType() : crs.GetType();

    switch (crs_type) {
      case CoordinateReferenceSystemType::PROJJSON: {
        JSONParseError error;
        auto projjson_doc =
          JSONDocument::TryParse(crs_def.c_str(), crs_def.size(), error);
        if (projjson_doc) {
          writer.Key("crs_type");
          writer.String("projjson");
          writer.Key("crs");
          writer.Value(*projjson_doc->GetRoot().GetNode());
        } else {
          throw SerializationException(
            "Could not parse PROJJSON CRS for GeoArrow metadata");
        }
      } break;
      case CoordinateReferenceSystemType::AUTH_CODE: {
        writer.Key("crs_type");
        writer.String("authority_code");
        writer.Key("crs");
        writer.String(crs_def);
      } break;
      case CoordinateReferenceSystemType::SRID: {
        writer.Key("crs_type");
        writer.String("srid");
        writer.Key("crs");
        writer.String(crs_def);
      } break;
      case CoordinateReferenceSystemType::WKT2_2019: {
        writer.Key("crs_type");
        writer.String("wkt2:2019");
        writer.Key("crs");
        writer.String(crs_def);
      } break;
      default:
        throw SerializationException(
          "Could not serialize CRS of type %d for GeoArrow metadata",
          static_cast<int>(crs.GetType()));
    }
  }

  static void PopulateSchema(DuckDBArrowSchemaHolder& root_holder,
                             ArrowSchema& schema, const LogicalType& type,
                             ClientContext& context,
                             const ArrowTypeExtension& extension) {
    ArrowSchemaMetadata schema_metadata;

    schema_metadata.AddOption(ArrowSchemaMetadata::ARROW_EXTENSION_NAME,
                              "geoarrow.wkb");

    // Make a CRS entry if the type has a CRS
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

    schema_metadata.AddOption(ArrowSchemaMetadata::ARROW_METADATA_KEY,
                              writer.ToString());

    SetMetadata(root_holder, schema, schema_metadata);
    schema.format = BinaryFormat(context);
  }

  static void ArrowToDuck(ClientContext&, Vector& source, Vector& result,
                          idx_t count) {
    Geometry::FromStoredBinary(source, result, count);
  }

  static void TextToDuck(ClientContext&, Vector& source, Vector& result,
                         idx_t count) {
    Geometry::FromStoredText(source, result, count);
  }

  template<GeometryType SHAPE, VertexType VERTEX>
  static void ShapesToDuck(ClientContext&, Vector& source, Vector& result,
                           idx_t count) {
    Geometry::FromStoredShapes({SHAPE, VERTEX}, source, result, count);
  }

  static void UnionToDuck(ClientContext&, Vector& source, Vector& result,
                          idx_t count) {
    Geometry::FromStoredUnion(source, result, count);
  }

  template<VertexType VERTEX>
  static void CollectionToDuck(ClientContext&, Vector& source, Vector& result,
                               idx_t count) {
    Geometry::FromStoredCollections(VERTEX, source, result, count);
  }

  static void DuckToArrow(ClientContext& context, const Vector& source,
                          Vector& result, idx_t count) {
    Geometry::ToBinary(source, result);
  }
};

struct ArrowVariant {
  //! VARIANT travels as the canonical `arrow.parquet.variant` extension: the
  //! Variant spec's binary encoding in a struct<metadata: binary, value:
  //! binary> storage type. The values convert through
  //! ParquetVariantConversion's encode/decode directly -- never through the
  //! binder, since a conversion can run without a valid transaction (e.g.
  //! duckdb_result_arrow_array over a materialized result).

  static LogicalType StorageType() {
    child_list_t<LogicalType> children;
    children.emplace_back("metadata", LogicalType::BLOB);
    children.emplace_back("value", LogicalType::BLOB);
    return LogicalType::STRUCT(std::move(children));
  }

  //! Declares the storage schema: struct<metadata: binary, value: binary>,
  //! tagged with the canonical extension name.
  static void PopulateSchema(DuckDBArrowSchemaHolder& root_holder,
                             ArrowSchema& schema, const LogicalType& type,
                             ClientContext& context,
                             const ArrowTypeExtension& extension) {
    SetMetadata(root_holder, schema,
                ArrowSchemaMetadata::ArrowCanonicalType(
                  extension.GetInfo().GetExtensionName()));

    auto release_child = [](ArrowSchema* child) { child->release = nullptr; };

    schema.format = "+s";
    schema.n_children = 2;
    root_holder.nested_children.emplace_back();
    root_holder.nested_children.back().resize(2);
    root_holder.nested_children_ptr.emplace_back();
    root_holder.nested_children_ptr.back().push_back(
      &root_holder.nested_children.back()[0]);
    root_holder.nested_children_ptr.back().push_back(
      &root_holder.nested_children.back()[1]);
    schema.children = root_holder.nested_children_ptr.back().data();

    // The appender picks the binary layout from the session settings -- declare
    // the same one, or the schema and the produced buffers disagree (same rule
    // as SetArrowFormat's BLOB case).
    const auto* binary_format = BinaryFormat(context);

    const char* child_names[] = {"metadata", "value"};
    for (idx_t i = 0; i < 2; i++) {
      auto& child = *schema.children[i];
      child.format = binary_format;
      child.name = child_names[i];
      // the spec requires `metadata` non-nullable; `value` stays nullable (it
      // may be absent per row once shredding exists)
      child.flags = i == 0 ? 0 : ARROW_FLAG_NULLABLE;
      child.release = release_child;
    }
  }

  //! Maps a tagged schema back: the VARIANT logical type, with type info
  //! describing the storage struct for the reader's buffer walk. The spec
  //! allows the fields in ANY order, in any binary layout (binary / large
  //! binary / view), and dictionary- or run-end-encoded -- so the fields are
  //! resolved by NAME and the children are parsed from the actual schema. The
  //! resolved order is recorded on a per-column ArrowTypeExtensionData whose
  //! internal type is the storage struct in the schema's OWN field order (the
  //! buffer walk is positional), so the conversion can normalize by name.
  static std::unique_ptr<ArrowType> GetType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) {
    if (!schema.format || std::string_view(schema.format) != "+s") {
      throw InvalidInputException(
        "arrow.parquet.variant column must have a struct storage type, got "
        "format '%s'",
        schema.format ? schema.format : "(none)");
    }
    idx_t metadata_idx = DConstants::INVALID_INDEX;
    idx_t value_idx = DConstants::INVALID_INDEX;
    for (idx_t i = 0; i < NumericCast<idx_t>(schema.n_children); i++) {
      const std::string_view name =
        schema.children[i]->name ? schema.children[i]->name : "";
      if (name == "metadata" && metadata_idx == DConstants::INVALID_INDEX) {
        metadata_idx = i;
      } else if (name == "value" && value_idx == DConstants::INVALID_INDEX) {
        value_idx = i;
      } else if (name == "typed_value") {
        // TODO: support shredded variants -- the value has to be re-assembled
        // from typed_value (and, when both are present, merged with the
        // residual value field).
        throw NotImplementedException(
          "arrow.parquet.variant column with a 'typed_value' field (a shredded "
          "variant) is not supported "
          "yet");
      } else {
        throw InvalidInputException(
          "arrow.parquet.variant column has an unexpected or duplicate field "
          "'%s' (expected 'metadata' and "
          "'value')",
          name);
      }
    }
    if (metadata_idx == DConstants::INVALID_INDEX ||
        value_idx == DConstants::INVALID_INDEX) {
      throw InvalidInputException(
        "arrow.parquet.variant column must have a 'metadata' and a 'value' "
        "field, got %lld children",
        schema.n_children);
    }
    std::vector<std::shared_ptr<ArrowType>> children;
    child_list_t<LogicalType> storage_children;
    for (idx_t i = 0; i < NumericCast<idx_t>(schema.n_children); i++) {
      // GetArrowLogicalType, not GetTypeFromSchema: a dictionary-encoded child
      // carries its value type in schema.dictionary, which only this entry
      // point resolves.
      children.push_back(
        ArrowType::GetArrowLogicalType(context, *schema.children[i]));
      // Both fields are binary by the spec. Without this check a non-binary
      // field would be declared BLOB storage here and then reinterpreted as
      // bytes by the decode.
      const auto child_type = children.back()->GetDuckType(true);
      if (child_type.id() != LogicalTypeId::BLOB) {
        throw InvalidInputException(
          "arrow.parquet.variant field '%s' must be a binary type, got %s",
          schema.children[i]->name, child_type.ToString());
      }
      storage_children.emplace_back(schema.children[i]->name,
                                    LogicalType::BLOB);
    }
    auto result = std::make_unique<ArrowType>(
      LogicalType::VARIANT(),
      std::make_unique<ArrowStructInfo>(std::move(children)));
    result->extension_data = std::make_shared<ArrowTypeExtensionData>(
      LogicalType::VARIANT(), LogicalType::STRUCT(std::move(storage_children)),
      ArrowToDuck, DuckToArrow);
    return result;
  }

  //! DuckDB -> Arrow: convert VARIANT values into the storage struct via the
  //! Parquet Variant encode (the result vector declares no typed_value child,
  //! so the result is the unshredded struct<metadata, value>).
  static void DuckToArrow(ClientContext&, const Vector& source, Vector& result,
                          idx_t count) {
    Vector transformed(StorageType(), count);
    ParquetVariantConversion::ToParquetVariant(source, count, transformed);

    // The transform encodes SQL NULL as a Variant-null VALUE; Arrow needs the
    // source's top-level validity.
    UnifiedVectorFormat source_format;
    source.ToUnifiedFormat(source_format);
    bool has_nulls = false;
    for (idx_t i = 0; i < count; i++) {
      if (!source_format.validity.RowIsValid(source_format.sel->get_index(i)) ||
          FlatVector::IsNull(transformed, i)) {
        FlatVector::SetNull(result, i, true);
        has_nulls = true;
      }
    }

    // Move the encoded data over child-wise so `result` (the extension's
    // declared storage type) shares the encode's buffers where possible.
    auto& result_entries = StructVector::GetEntries(result);
    auto& transformed_entries = StructVector::GetEntries(transformed);
    if (!has_nulls) {
      result_entries[0].Reference(transformed_entries[0]);
      result_entries[1].Reference(transformed_entries[1]);
      return;
    }
    // `metadata` is declared non-nullable, as the spec requires -- so a NULL
    // row's child slots carry the minimal valid encoding (v1 empty-dictionary
    // metadata + a Variant null value) instead of the child-level NULLs a
    // strict consumer would reject. Copy into the result's OWN children rather
    // than patching buffers shared with the transform's output.
    static constexpr const char MINIMAL_METADATA[] = "\x01\x00\x00";
    static constexpr const char VARIANT_NULL_VALUE[] = "\x00";
    transformed_entries[0].Flatten();
    transformed_entries[1].Flatten();
    auto src_metadata = FlatVector::GetData<string_t>(transformed_entries[0]);
    auto src_value = FlatVector::GetData<string_t>(transformed_entries[1]);
    auto& metadata_entry = result_entries[0];
    auto& value_entry = result_entries[1];
    auto dst_metadata = FlatVector::GetDataMutable<string_t>(metadata_entry);
    auto dst_value = FlatVector::GetDataMutable<string_t>(value_entry);
    for (idx_t i = 0; i < count; i++) {
      if (FlatVector::IsNull(result, i)) {
        dst_metadata[i] = string_t(MINIMAL_METADATA, 3);
        dst_value[i] = string_t(VARIANT_NULL_VALUE, 1);
      } else {
        dst_metadata[i] =
          StringVector::CopyBlob(metadata_entry, src_metadata[i]);
        dst_value[i] = StringVector::CopyBlob(value_entry, src_value[i]);
      }
    }
    FlatVector::ValidityMutable(metadata_entry).SetAllValid(count);
    FlatVector::ValidityMutable(value_entry).SetAllValid(count);
  }

  //! Arrow -> DuckDB: concatenate each row's metadata and value bytes (the
  //! self-delimiting Variant binary form) and decode through the Parquet
  //! Variant binary decode.
  static void ArrowToDuck(ClientContext&, Vector& source, Vector& result,
                          idx_t count) {
    source.Flatten();
    // The storage vector's type records the incoming schema's own field order
    // (see GetType, which already established that these are exactly the two
    // fields) - so only their order is open here, the spec allowing them either
    // way round.
    auto& source_children = StructType::GetChildTypes(source.GetType());
    const idx_t metadata_idx = source_children[0].first == "metadata" ? 0 : 1;
    const idx_t value_idx = 1 - metadata_idx;
    auto& entries = StructVector::GetEntries(source);
    Vector& metadata = entries[metadata_idx];
    Vector& value = entries[value_idx];
    metadata.Flatten();
    value.Flatten();

    Vector blob(LogicalType::BLOB, count);
    auto blob_data = FlatVector::GetDataMutable<string_t>(blob);
    auto metadata_data = FlatVector::GetData<string_t>(metadata);
    auto value_data = FlatVector::GetData<string_t>(value);
    for (idx_t i = 0; i < count; i++) {
      if (FlatVector::IsNull(source, i) || FlatVector::IsNull(metadata, i) ||
          FlatVector::IsNull(value, i)) {
        // The decode reads the blob's validity and answers a Variant null for
        // an invalid row, so the slot itself is never read.
        FlatVector::SetNull(blob, i, true);
        continue;
      }
      auto& metadata_bytes = metadata_data[i];
      auto& value_bytes = value_data[i];
      auto total_size = metadata_bytes.GetSize() + value_bytes.GetSize();
      auto target = StringVector::EmptyString(blob, total_size);
      auto target_ptr = target.GetDataWriteable();
      memcpy(target_ptr, metadata_bytes.GetData(), metadata_bytes.GetSize());
      memcpy(target_ptr + metadata_bytes.GetSize(), value_bytes.GetData(),
             value_bytes.GetSize());
      target.Finalize();
      blob_data[i] = target;
    }

    ParquetVariantConversion::ConvertBinary(blob, result, count);
  }
};

namespace {

const ArrowTypeExtensionSet& ArrowExtensions() {
  static const ArrowTypeExtensionSet set = [] {
    ArrowTypeExtensionSet result;
    // Types that are 1:1
    result.Add({"arrow.uuid", "w:16",
                std::make_shared<ArrowTypeExtensionData>(LogicalType::UUID)});
    result.Add({"arrow.bool8", "c",
                std::make_shared<ArrowTypeExtensionData>(
                  LogicalType::BOOLEAN, LogicalType::TINYINT,
                  ArrowBool8::ArrowToDuck, ArrowBool8::DuckToArrow)});

    result.Add(
      {"DuckDB", "hugeint", "w:16",
       std::make_shared<ArrowTypeExtensionData>(LogicalType::HUGEINT)});
    result.Add(
      {"DuckDB", "uhugeint", "w:16",
       std::make_shared<ArrowTypeExtensionData>(LogicalType::UHUGEINT)});
    result.Add(
      {"DuckDB", "time_tz", "w:8",
       std::make_shared<ArrowTypeExtensionData>(LogicalType::TIME_TZ)});

    result.Add({"geoarrow.wkb", ArrowGeometry::PopulateSchema,
                ArrowGeometry::GetType,
                std::make_shared<ArrowTypeExtensionData>(
                  LogicalType::GEOMETRY(), LogicalType::BLOB,
                  ArrowGeometry::ArrowToDuck, ArrowGeometry::DuckToArrow)});

    result.Add({"geoarrow.wkb.geography", ArrowGeometry::PopulateSchema,
                ArrowGeometry::GetType,
                std::make_shared<ArrowTypeExtensionData>(
                  LogicalType::GEOGRAPHY(), LogicalType::BLOB,
                  ArrowGeometry::ArrowToDuck, ArrowGeometry::DuckToArrow)});

    const auto add_read = [&](std::string name, get_type_t get_type) {
      result.Add({std::move(name), nullptr, get_type,
                  std::make_shared<ArrowTypeExtensionData>(
                    LogicalType{LogicalTypeId::INVALID})});
    };
    add_read("ogc.wkb", ArrowGeometry::GetType);
    add_read("ogc.wkt", ArrowGeometry::GetTextType);
    add_read("geoarrow.wkt", ArrowGeometry::GetTextType);
    add_read("geoarrow.point",
             ArrowGeometry::GetShapesType<GeometryType::POINT>);
    add_read("geoarrow.linestring",
             ArrowGeometry::GetShapesType<GeometryType::LINESTRING>);
    add_read("geoarrow.polygon",
             ArrowGeometry::GetShapesType<GeometryType::POLYGON>);
    add_read("geoarrow.multipoint",
             ArrowGeometry::GetShapesType<GeometryType::MULTIPOINT>);
    add_read("geoarrow.multilinestring",
             ArrowGeometry::GetShapesType<GeometryType::MULTILINESTRING>);
    add_read("geoarrow.multipolygon",
             ArrowGeometry::GetShapesType<GeometryType::MULTIPOLYGON>);
    add_read("geoarrow.geometry", ArrowGeometry::GetUnionType);
    add_read("geoarrow.geometrycollection", ArrowGeometry::GetCollectionType);
    add_read("geoarrow.box", ArrowGeometry::GetBoxType);

    // Types that are 1:n
    result.Add({"arrow.json", &ArrowJson::PopulateSchema, &ArrowJson::GetType,
                std::make_shared<ArrowTypeExtensionData>(LogicalType::JSON())});

    result.Add({"DuckDB", "bit", &ArrowBit::PopulateSchema, &ArrowBit::GetType,
                std::make_shared<ArrowTypeExtensionData>(LogicalType::BIT),
                nullptr, nullptr});

    result.Add({"DuckDB", "bignum", &ArrowBignum::PopulateSchema,
                &ArrowBignum::GetType,
                std::make_shared<ArrowTypeExtensionData>(LogicalType::BIGNUM),
                nullptr, nullptr});

    result.Add({"arrow.parquet.variant", &ArrowVariant::PopulateSchema,
                &ArrowVariant::GetType,
                std::make_shared<ArrowTypeExtensionData>(
                  LogicalType::VARIANT(), ArrowVariant::StorageType(),
                  ArrowVariant::ArrowToDuck, ArrowVariant::DuckToArrow)});
    return result;
  }();
  return set;
}

}  // namespace
}  // namespace duckdb
