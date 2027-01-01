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

#include "server/formats/arrow/geoarrow.hpp"

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "server/function/spatial/coordinate_systems.hpp"

namespace duckdb {
namespace {

void WriteCRS(JSONStringWriter& writer, const CoordinateReferenceSystem& crs) {
  const auto converted =
    TryConvertCoordinateSystem(crs, CoordinateReferenceSystemType::PROJJSON);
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
    writer.Value(*document->GetRoot().GetNode());
    return;
  }
  const auto type = [&]() -> std::string_view {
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

LogicalType GeoArrowType(std::string_view metadata) {
  if (metadata.empty()) {
    return LogicalType::GEOMETRY();
  }
  JSONParseError error;
  const auto document =
    JSONDocument::TryParse(metadata.data(), metadata.size(), error);
  if (!document) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid JSON in GeoArrow metadata"));
  }
  const auto root = document->GetRoot();
  if (!root.IsObject()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid GeoArrow metadata: not a JSON object"));
  }
  const auto edges = root.GetMember("edges");
  if (edges.IsString() && edges.GetString() != "planar") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Can't import non-planar edges"));
  }
  const auto crs = root.GetMember("crs");
  if (!crs.IsString() && !crs.IsObject()) {
    return LogicalType::GEOMETRY();
  }
  const auto known = TryIdentifyCoordinateSystem(
    crs.IsString() ? std::string{crs.GetString()}
                   : crs.ToString(JSONWriteFlags::NONE));
  return known ? LogicalType::GEOMETRY(*known) : LogicalType::GEOMETRY();
}

std::string GeoArrowMetadata(const LogicalType& type) {
  JSONStringWriter writer(JSONWriteFlags::NONE);
  writer.StartObject();
  if (GeoType::HasCRS(type)) {
    WriteCRS(writer, GeoType::GetCRS(type));
  }
  writer.EndObject();
  return writer.ToString();
}

}  // namespace duckdb
