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

#include "server/function/spatial/coordinate_systems.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <string_view>

#include "server/catalog/builtin.hpp"
#include "server/function/builtin/loader.hpp"

namespace duckdb {
namespace {

struct CoordinateSystem {
  std::string_view name;
  std::string_view authority;
  std::string_view code;
  std::string_view wkt2_2019;
  std::string_view projjson;
};

// clang-format off
constexpr CoordinateSystem kCoordinateSystems[] = {
  {
    "OGC:CRS84",
    "OGC",
    "CRS84",
    R"WKT_LITERAL(GEOGCRS["WGS 84 (CRS84)",ENSEMBLE["World Geodetic System 1984 ensemble",MEMBER["World Geodetic System 1984 (Transit)"],MEMBER["World Geodetic System 1984 (G730)"],MEMBER["World Geodetic System 1984 (G873)"],MEMBER["World Geodetic System 1984 (G1150)"],MEMBER["World Geodetic System 1984 (G1674)"],MEMBER["World Geodetic System 1984 (G1762)"],MEMBER["World Geodetic System 1984 (G2139)"],MEMBER["World Geodetic System 1984 (G2296)"],ELLIPSOID["WGS 84",6378137,298.257223563,LENGTHUNIT["metre",1]],ENSEMBLEACCURACY[2.0]],PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.0174532925199433]],CS[ellipsoidal,2],AXIS["geodetic longitude (Lon)",east,ORDER[1],ANGLEUNIT["degree",0.0174532925199433]],AXIS["geodetic latitude (Lat)",north,ORDER[2],ANGLEUNIT["degree",0.0174532925199433]],USAGE[SCOPE["Not known."],AREA["World."],BBOX[-90,-180,90,180]],ID["OGC","CRS84"]])WKT_LITERAL",
    R"JSON_LITERAL({"$schema":"https://proj.org/schemas/v0.7/projjson.schema.json","type":"GeographicCRS","name":"WGS 84 (CRS84)","datum_ensemble":{"name":"World Geodetic System 1984 ensemble","members":[{"name":"World Geodetic System 1984 (Transit)","id":{"authority":"EPSG","code":1166}},{"name":"World Geodetic System 1984 (G730)","id":{"authority":"EPSG","code":1152}},{"name":"World Geodetic System 1984 (G873)","id":{"authority":"EPSG","code":1153}},{"name":"World Geodetic System 1984 (G1150)","id":{"authority":"EPSG","code":1154}},{"name":"World Geodetic System 1984 (G1674)","id":{"authority":"EPSG","code":1155}},{"name":"World Geodetic System 1984 (G1762)","id":{"authority":"EPSG","code":1156}},{"name":"World Geodetic System 1984 (G2139)","id":{"authority":"EPSG","code":1309}},{"name":"World Geodetic System 1984 (G2296)","id":{"authority":"EPSG","code":1383}}],"ellipsoid":{"name":"WGS 84","semi_major_axis":6378137,"inverse_flattening":298.257223563},"accuracy":"2.0","id":{"authority":"EPSG","code":6326}},"coordinate_system":{"subtype":"ellipsoidal","axis":[{"name":"Geodetic longitude","abbreviation":"Lon","direction":"east","unit":"degree"},{"name":"Geodetic latitude","abbreviation":"Lat","direction":"north","unit":"degree"}]},"scope":"Not known.","area":"World.","bbox":{"south_latitude":-90,"west_longitude":-180,"north_latitude":90,"east_longitude":180},"id":{"authority":"OGC","code":"CRS84"}})JSON_LITERAL",
  },
  {
    "OGC:CRS83",
    "OGC",
    "CRS83",
    R"WKT_LITERAL(GEOGCRS["NAD83 (CRS83)",DATUM["North American Datum 1983",ELLIPSOID["GRS 1980",6378137,298.257222101,LENGTHUNIT["metre",1]]],PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.0174532925199433]],CS[ellipsoidal,2],AXIS["geodetic longitude (Lon)",east,ORDER[1],ANGLEUNIT["degree",0.0174532925199433]],AXIS["geodetic latitude (Lat)",north,ORDER[2],ANGLEUNIT["degree",0.0174532925199433]],USAGE[SCOPE["Not known."],AREA["North America - onshore and offshore: Canada - Alberta; British Columbia; Manitoba; New Brunswick; Newfoundland and Labrador; Northwest Territories; Nova Scotia; Nunavut; Ontario; Prince Edward Island; Quebec; Saskatchewan; Yukon. Puerto Rico. United States (USA) - Alabama; Alaska; Arizona; Arkansas; California; Colorado; Connecticut; Delaware; Florida; Georgia; Hawaii; Idaho; Illinois; Indiana; Iowa; Kansas; Kentucky; Louisiana; Maine; Maryland; Massachusetts; Michigan; Minnesota; Mississippi; Missouri; Montana; Nebraska; Nevada; New Hampshire; New Jersey; New Mexico; New York; North Carolina; North Dakota; Ohio; Oklahoma; Oregon; Pennsylvania; Rhode Island; South Carolina; South Dakota; Tennessee; Texas; Utah; Vermont; Virginia; Washington; West Virginia; Wisconsin; Wyoming. US Virgin Islands. British Virgin Islands."],BBOX[14.92,167.65,86.45,-40.73]],ID["OGC","CRS83"]])WKT_LITERAL",
    R"JSON_LITERAL({"$schema":"https://proj.org/schemas/v0.7/projjson.schema.json","type":"GeographicCRS","name":"NAD83 (CRS83)","datum":{"type":"GeodeticReferenceFrame","name":"North American Datum 1983","ellipsoid":{"name":"GRS 1980","semi_major_axis":6378137,"inverse_flattening":298.257222101}},"coordinate_system":{"subtype":"ellipsoidal","axis":[{"name":"Geodetic longitude","abbreviation":"Lon","direction":"east","unit":"degree"},{"name":"Geodetic latitude","abbreviation":"Lat","direction":"north","unit":"degree"}]},"scope":"Not known.","area":"North America - onshore and offshore: Canada - Alberta; British Columbia; Manitoba; New Brunswick; Newfoundland and Labrador; Northwest Territories; Nova Scotia; Nunavut; Ontario; Prince Edward Island; Quebec; Saskatchewan; Yukon. Puerto Rico. United States (USA) - Alabama; Alaska; Arizona; Arkansas; California; Colorado; Connecticut; Delaware; Florida; Georgia; Hawaii; Idaho; Illinois; Indiana; Iowa; Kansas; Kentucky; Louisiana; Maine; Maryland; Massachusetts; Michigan; Minnesota; Mississippi; Missouri; Montana; Nebraska; Nevada; New Hampshire; New Jersey; New Mexico; New York; North Carolina; North Dakota; Ohio; Oklahoma; Oregon; Pennsylvania; Rhode Island; South Carolina; South Dakota; Tennessee; Texas; Utah; Vermont; Virginia; Washington; West Virginia; Wisconsin; Wyoming. US Virgin Islands. British Virgin Islands.","bbox":{"south_latitude":14.92,"west_longitude":167.65,"north_latitude":86.45,"east_longitude":-40.73},"id":{"authority":"OGC","code":"CRS83"}})JSON_LITERAL",
  },
};
// clang-format on

}  // namespace

void RegisterCoordinateSystems(BuiltinFunctions& builtins) {
  for (const auto& system : kCoordinateSystems) {
    auto definition =
      std::make_shared<sdb::catalog::CoordinateSystemDefinition>();
    definition->authority = system.authority;
    definition->code = system.code;
    definition->projjson = system.projjson;
    definition->wkt2_2019 = system.wkt2_2019;
    builtins.Add(sdb::catalog::Kind::CoordinateSystem, system.name,
                 std::move(definition));
  }
}

std::unique_ptr<CoordinateReferenceSystem> TryConvertCoordinateSystem(
  const CoordinateReferenceSystem& source_crs,
  CoordinateReferenceSystemType target_type) {
  if (source_crs.GetType() == target_type && source_crs.IsComplete()) {
    // No conversion needed
    return std::make_unique<CoordinateReferenceSystem>(source_crs);
  }
  const auto* system = sdb::catalog::Builtins::Get().Find(
    sdb::catalog::Kind::CoordinateSystem,
    absl::AsciiStrToUpper(source_crs.GetIdentifier()));
  if (!system) {
    return nullptr;
  }
  const auto& known = system->As<sdb::catalog::CoordinateSystemDefinition>();
  const auto text = [&] -> std::string {
    switch (target_type) {
      case CoordinateReferenceSystemType::AUTH_CODE:
        return absl::StrCat(known.authority, ":", known.code);
      case CoordinateReferenceSystemType::SRID:
        return system->header.name;
      case CoordinateReferenceSystemType::PROJJSON:
        return known.projjson;
      case CoordinateReferenceSystemType::WKT2_2019:
        return known.wkt2_2019;
      case CoordinateReferenceSystemType::INVALID:
        return {};
    }
    return {};
  }();
  return text.empty() ? nullptr
                      : std::make_unique<CoordinateReferenceSystem>(text);
}

std::unique_ptr<CoordinateReferenceSystem> TryIdentifyCoordinateSystem(
  std::string_view source_crs) {
  CoordinateReferenceSystem source(source_crs);
  if (source.GetType() == CoordinateReferenceSystemType::INVALID) {
    return nullptr;
  }
  if (auto known = TryConvertCoordinateSystem(
        source, CoordinateReferenceSystemType::AUTH_CODE)) {
    return known;
  }
  if (source.IsComplete()) {
    return std::make_unique<CoordinateReferenceSystem>(std::move(source));
  }
  const auto srid = source.GetSrid();
  if (srid == 0) {
    return nullptr;
  }
  const bool is_esri =
    absl::StartsWithIgnoreCase(source.GetIdentifier(), "ESRI:");
  return std::make_unique<CoordinateReferenceSystem>(
    absl::StrCat(is_esri ? "ESRI:" : "EPSG:", srid));
}

}  // namespace duckdb
