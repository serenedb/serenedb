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
#include "iresearch/utils/error/exception.hpp"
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
      throw SerializationException(
        "Could not parse PROJJSON CRS for GeoArrow metadata");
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
        throw SerializationException(
          "Could not serialize CRS of type %d for GeoArrow metadata",
          static_cast<int>(written.GetType()));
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
    throw SerializationException("Invalid JSON in GeoArrow metadata");
  }
  const auto root = document->GetRoot();
  if (!root.IsObject()) {
    throw SerializationException(
      "Invalid GeoArrow metadata: not a JSON object");
  }
  const auto edges = root.GetMember("edges");
  if (edges.IsString() && edges.GetString() != "planar") {
    throw NotImplementedException("Can't import non-planar edges");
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
