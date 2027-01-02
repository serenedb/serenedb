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

#include "server/formats/parquet/geometry.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>

#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/parquet/reader/expression.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

template<typename... Args>
[[noreturn]] IRS_NO_INLINE void ThrowInvalid(const Args&... what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Geoparquet ", what...));
}

const JSONNode* Member(const JSONNode& object, std::string_view name) {
  const auto* member = object.Get(name);
  return member && member->type != JSONValueType::JSON_NULL ? member : nullptr;
}

const JSONNode* StringMember(const JSONNode& object, std::string_view name) {
  const auto* member = Member(object, name);
  return member && member->type == JSONValueType::STRING ? member : nullptr;
}

std::string_view BoxColumnOf(const JSONNode& column) {
  const auto* covering = Member(column, "covering");
  const auto* box = covering && covering->type == JSONValueType::OBJECT
                      ? Member(*covering, "bbox")
                      : nullptr;
  if (!box || box->type != JSONValueType::OBJECT) {
    return {};
  }
  std::string_view name;
  for (const std::string_view side : {"xmin", "ymin", "xmax", "ymax"}) {
    const auto* path = Member(*box, side);
    if (!path || path->type != JSONValueType::ARRAY || path->size != 2) {
      return {};
    }
    const auto* root = path->Get(idx_t{0});
    const auto* field = path->Get(idx_t{1});
    if (root->type != JSONValueType::STRING ||
        field->type != JSONValueType::STRING || field->GetString() != side ||
        (!name.empty() && root->GetString() != name)) {
      return {};
    }
    name = root->GetString();
  }
  return name;
}

GeoParquetColumn ReadColumn(std::string_view name, const JSONNode& described) {
  if (described.type != JSONValueType::OBJECT) {
    ThrowInvalid("column '", name, "' is not an object");
  }
  const auto* encoding = StringMember(described, "encoding");
  if (!encoding) {
    ThrowInvalid("column '", name, "' does not have an encoding");
  }
  GeoParquetColumn column;
  if (encoding->GetString() != "WKB") {
    column.encoding = Geometry::TypeOfEncoding(encoding->GetString());
    if (column.encoding == GeometryType::INVALID) {
      ThrowInvalid("column '", name, "' has an unsupported encoding");
    }
  }
  const auto* types = Member(described, "geometry_types");
  if (!types || types->type != JSONValueType::ARRAY) {
    ThrowInvalid("column '", name, "' does not have geometry types");
  }
  if (const auto* edges = Member(described, "edges")) {
    const auto model = edges->type == JSONValueType::STRING
                         ? Geometry::ModelOfEdges(edges->GetString())
                         : std::nullopt;
    if (!model) {
      ThrowInvalid("column '", name, "' has invalid edges");
    }
    column.model = *model;
  }
  const auto* crs = described.Get("crs");
  if (!crs) {
    column.crs = CoordinateReferenceSystem::kDefaultInFiles;
  } else if (crs->type == JSONValueType::OBJECT) {
    JSONStringWriter writer;
    writer.Value(*crs);
    column.crs = writer.View();
  } else if (crs->type != JSONValueType::JSON_NULL) {
    ThrowInvalid("column '", name, "' has invalid CRS");
  }
  column.box_column = BoxColumnOf(described);
  return column;
}

struct StoredShapesCast final : BoundCastData {
  explicit StoredShapesCast(GeometryShape shape) noexcept : shape{shape} {}

  std::unique_ptr<BoundCastData> Copy() const final {
    return std::make_unique<StoredShapesCast>(shape);
  }

  static bool Cast(Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters) {
    Geometry::FromStoredShapes(
      downCast<StoredShapesCast>(*parameters.cast_data).shape, source, result,
      count);
    return true;
  }

  GeometryShape shape;
};

}  // namespace

std::unique_ptr<GeoParquetFileMetadata> GeoParquetFileMetadata::TryRead(
  const duckdb_parquet::FileMetaData& file) {
  const auto geo =
    absl::c_find_if(file.key_value_metadata,
                    [](const auto& entry) { return entry.key == "geo"; });
  if (geo == file.key_value_metadata.end()) {
    return nullptr;
  }
  JSONTreeParser parser;
  JSONParseError error;
  const auto* root = parser.Parse(geo->value.data(), geo->value.size(), error);
  if (!root) {
    return nullptr;
  }
  if (root->type != JSONValueType::OBJECT) {
    ThrowInvalid("metadata is not an object");
  }
  const auto* version = StringMember(*root, "version");
  if (!version) {
    ThrowInvalid("metadata does not have a version");
  }
  constexpr int kLastVersion = 2;
  const auto number = version->GetString();
  int major = 0;
  if (!absl::SimpleAtoi(number.substr(0, number.find('.')), &major) ||
      major > kLastVersion) {
    ThrowInvalid("version ", number, " is not supported");
  }
  const auto* columns = Member(*root, "columns");
  if (!columns || columns->type != JSONValueType::OBJECT) {
    ThrowInvalid("metadata does not have a columns object");
  }
  auto result = std::make_unique<GeoParquetFileMetadata>();
  result->_columns.reserve(columns->size);
  for (const auto& key : columns->Keys()) {
    const auto name = key.GetString();
    result->_columns.insert_or_assign(name, ReadColumn(name, *(&key + 1)));
  }
  return result;
}

bool GeoParquetFileMetadata::IsConversionEnabled(const ClientContext& context) {
  bool enabled = false;
  sdb::ConnectionContext::Get(context).TryGetCurrentSetting(
    "enable_geoparquet_conversion", enabled);
  return enabled;
}

const GeoParquetColumn* GeoParquetFileMetadata::Find(
  std::string_view name) const {
  return irs::FindIn(_columns, name);
}

void GeoParquetMetadataWriter::AddColumn(const std::string& name,
                                         const LogicalType& type) {
  const auto* crs = GeoType::GetCRS(type);
  const auto text = [&] -> std::optional<std::string> {
    if (!crs) {
      return std::nullopt;
    }
    if (absl::EqualsIgnoreCase(CoordinateReferenceSystem::kDefaultInFiles,
                               crs->GetIdentifier())) {
      return std::string{};
    }
    const auto projjson = crs->ToProjJson();
    return projjson ? std::optional{projjson->GetDefinition()} : std::nullopt;
  }();
  if (crs && !text) {
    if (_version == GeoParquetVersion::V2) {
      return;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot write GeoParquet V1 metadata for column '", name,
              "': GeoParquet V1 only supports PROJJSON CRS definitions"));
  }
  const auto position = _columns.size();
  auto& column = _columns.try_emplace(name).first->second;
  column.position = position;
  column.model = ModelOf(type);
  column.crs = text;
  column.stats.SetEmpty();
}

void GeoParquetMetadataWriter::AddStats(std::string_view name,
                                        const GeometryStatsData& stats) {
  const absl::MutexLock guard{_lock};
  if (auto* column = irs::FindIn(_columns, name)) {
    column->stats.Merge(stats, column->model);
  }
}

std::string GeoParquetMetadataWriter::Write() const {
  const absl::MutexLock guard{_lock};
  std::vector<const decltype(_columns)::value_type*> described;
  described.reserve(_columns.size());
  for (const auto& column : _columns) {
    const auto& types = column.second.stats.types;
    if (_version == GeoParquetVersion::V2 ||
        !(types.Has(VertexType::XYM) || types.Has(VertexType::XYZM))) {
      described.push_back(&column);
    }
  }
  if (described.empty()) {
    return {};
  }
  absl::c_sort(described, [](const auto* left, const auto* right) {
    return left->second.position < right->second.position;
  });

  JSONStringWriter writer;
  writer.StartObject();
  writer.Key("version");
  writer.String(_version == GeoParquetVersion::V2 ? "2.0.0" : "1.0.0");
  writer.Key("primary_column");
  writer.String(described.front()->first);
  writer.Key("columns");
  writer.StartObject();
  for (const auto* entry : described) {
    const auto& [name, column] = *entry;
    writer.Key(name);
    writer.StartObject();
    writer.Key("encoding");
    writer.String("WKB");
    writer.Key("geometry_types");
    writer.StartArray();
    for (const auto& type : column.stats.types.ToString(false)) {
      writer.String(type);
    }
    writer.EndArray();
    if (column.model == GeometryModel::SPHERE) {
      writer.Key("edges");
      writer.String("spherical");
    }
    if (const auto& box = column.stats.extent; box.HasXY()) {
      const bool has_z = box.HasZ();
      const bool has_m = has_z && box.HasM();
      const auto corner = [&](double x, double y, double z, double m) {
        writer.Double(x);
        writer.Double(y);
        if (has_z) {
          writer.Double(z);
        }
        if (has_m) {
          writer.Double(m);
        }
      };
      writer.Key("bbox");
      writer.StartArray();
      corner(box.x_min, box.y_min, box.z_min, box.m_min);
      corner(box.x_max, box.y_max, box.z_max, box.m_max);
      writer.EndArray();
    }
    if (!column.crs) {
      writer.Key("crs");
      writer.Null();
    } else if (!column.crs->empty()) {
      writer.Key("crs");
      writer.Raw(*column.crs);
    }
    writer.EndObject();
  }
  writer.EndObject();
  writer.EndObject();
  return writer.ToString();
}

std::unique_ptr<ColumnReader> GeometryColumnReader::Create(
  ClientContext& context, const ParquetColumnSchema& schema,
  std::unique_ptr<ColumnReader> stored) {
  const auto& type = schema.children[0].type;
  auto cast =
    schema.encoding == GeometryType::INVALID
      ? DefaultCasts::StoredBlobToGeoCast()
      : BoundCastInfo{StoredShapesCast::Cast,
                      std::make_unique<StoredShapesCast>(GeometryShape{
                        schema.encoding, irs::geo::LayoutOf(type).vertex})};
  auto expression = BoundCastExpression::Create(
    std::make_unique<BoundReferenceExpression>(type, 0), schema.type,
    std::move(cast));
  std::vector<std::unique_ptr<ColumnReader>> children;
  children.push_back(std::move(stored));
  return std::make_unique<ExpressionColumnReader>(
    context, std::move(children), std::move(expression), schema);
}

}  // namespace duckdb
