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

#include "iresearch/types/geometry_crs.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <array>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/geo/coordinate_system_reader.hpp"
#include "iresearch/utils/geo/wkt_tree.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {
namespace {

CoordinateReferenceSystem::Ellipsoid EllipsoidOf(const irs::geo::Datum& datum) {
  return {datum.radius, datum.flattening == 0 ? 0 : 1 / datum.flattening};
}

std::optional<irs::geo::CoordinateSystem> OgcSystemOf(
  std::string_view identifier) {
  return absl::StartsWithIgnoreCase(identifier, "OGC:")
           ? irs::geo::CoordinateSystem::OfOgc(identifier.substr(4))
           : std::nullopt;
}

}  // namespace

CoordinateReferenceSystem::Ellipsoid CoordinateReferenceSystem::GetEllipsoid()
  const {
  if (IsComplete()) {
    if (const auto system = irs::geo::ReadCoordinateSystem(definition)) {
      return EllipsoidOf(system->datum);
    }
  }
  const auto system = irs::geo::CoordinateSystem::Find(srid);
  return EllipsoidOf(system ? system->GetDatum() : irs::geo::Datum{});
}

const CoordinateReferenceSystem& CoordinateReferenceSystem::Wgs84() {
  static const CoordinateReferenceSystem crs{"OGC:CRS84"};
  return crs;
}

bool CoordinateReferenceSystem::IsProjected() const {
  if (srid != 0 || !IsComplete()) {
    return IsProjected(srid);
  }
  const auto system = irs::geo::ReadCoordinateSystem(definition);
  return system && system->is_projected;
}

CoordinateReferenceSystem::Reference CoordinateReferenceSystem::ParseReference(
  std::string_view name) {
  constexpr std::array<std::string_view, 4> kDefinitions = {
    "urn:ogc:def:crs:", "urn:x-ogc:def:crs:", "http://www.opengis.net/def/crs/",
    "https://www.opengis.net/def/crs/"};
  name = absl::StripAsciiWhitespace(name);
  if (absl::ConsumePrefix(&name, "http://www.opengis.net/gml/srs/epsg.xml#")) {
    return {.srid = irs::geo::CoordinateSystem::SridOf(name)};
  }
  for (const auto prefix : kDefinitions) {
    if (!absl::ConsumePrefix(&name, prefix)) {
      continue;
    }
    const std::vector<std::string_view> parts =
      absl::StrSplit(name, absl::ByAnyChar(":/"));
    if (parts.size() != 3) {
      return {};
    }
    const auto srid =
      irs::geo::CoordinateSystem::SridOf(absl::StrCat(parts[0], ":", parts[2]));
    const auto system = irs::geo::CoordinateSystem::Find(srid);
    return {.srid = srid,
            .north_first = absl::EqualsIgnoreCase(parts[0], "EPSG") &&
                           (!system || system->IsNorthFirst())};
  }
  return {.srid = irs::geo::CoordinateSystem::SridOf(name)};
}

std::string CoordinateReferenceSystem::NameOf(uint32_t srid, NameForm form) {
  const auto system = irs::geo::CoordinateSystem::Find(srid);
  const auto authority = system ? system->Authority() : "EPSG";
  return form == NameForm::Urn
           ? absl::StrCat("urn:ogc:def:crs:", authority, "::", srid)
           : absl::StrCat(authority, ":", srid);
}

bool CoordinateReferenceSystem::IsProjected(uint32_t srid) {
  const auto system = irs::geo::CoordinateSystem::Find(srid);
  return system && !system->IsLonLat();
}

bool CoordinateReferenceSystem::SharesCoordinates(
  const CoordinateReferenceSystem& other) const {
  if (Equals(other) || srid != 0 || other.srid != 0) {
    return srid == other.srid;
  }
  const auto own = irs::geo::ReadCoordinateSystem(definition);
  const auto theirs = irs::geo::ReadCoordinateSystem(other.definition);
  return own && theirs && own->SharesCoordinates(*theirs);
}

std::optional<CoordinateReferenceSystem> CoordinateReferenceSystem::Identify(
  std::string_view text) {
  CoordinateReferenceSystem source{text};
  if (source.type == CoordinateReferenceSystemType::INVALID) {
    return std::nullopt;
  }
  if (const auto system = OgcSystemOf(source.GetIdentifier())) {
    return CoordinateReferenceSystem{absl::StrCat("OGC:", system->OgcCode())};
  }
  if (irs::geo::CoordinateSystem::Find(source.srid)) {
    return CoordinateReferenceSystem{NameOf(source.srid, NameForm::Short)};
  }
  if (source.srid == 0) {
    const auto written = irs::geo::ReadCoordinateSystem(text);
    const bool is_nameless =
      written && (written->identifier.empty() || !source.IsComplete());
    if (const auto known = is_nameless ? written->Identify() : std::nullopt) {
      return CoordinateReferenceSystem{NameOf(known->Srid(), NameForm::Short)};
    }
  }
  if (source.IsComplete()) {
    return source;
  }
  if (source.srid == 0) {
    return std::nullopt;
  }
  const bool is_esri =
    absl::StartsWithIgnoreCase(source.GetIdentifier(), "ESRI:");
  return CoordinateReferenceSystem{
    absl::StrCat(is_esri ? "ESRI:" : "EPSG:", source.srid)};
}

std::optional<CoordinateReferenceSystem> CoordinateReferenceSystem::ConvertTo(
  CoordinateReferenceSystemType target) const {
  using Format = irs::geo::CoordinateSystem::Format;
  if (type == target && IsComplete()) {
    return *this;
  }
  const auto format = [&] -> std::optional<Format> {
    switch (target) {
      case CoordinateReferenceSystemType::PROJJSON:
        return Format::ProjJson;
      case CoordinateReferenceSystemType::WKT2_2019:
        return Format::Wkt2;
      default:
        return std::nullopt;
    }
  }();
  if (!format) {
    return std::nullopt;
  }
  if (const auto system = OgcSystemOf(GetIdentifier())) {
    return CoordinateReferenceSystem{system->OgcText(*format)};
  }
  const auto system = irs::geo::CoordinateSystem::Find(srid);
  return system
           ? std::optional{CoordinateReferenceSystem{system->Text(*format)}}
           : std::nullopt;
}

bool CoordinateReferenceSystem::TryParseWKT2(
  std::string_view text, CoordinateReferenceSystem& result) {
  constexpr std::array<std::string_view, 14> kKeywords = {
    "BOUNDCRS",     "COMPOUNDCRS", "ENGCRS",        "ENGINEERINGCRS", "GEODCRS",
    "GEODETICCRS",  "GEOGCRS",     "GEOGRAPHICCRS", "PARAMETRICCRS",  "PROJCRS",
    "PROJECTEDCRS", "TIMECRS",     "VERTCRS",       "VERTICALCRS",
  };
  const auto start = absl::StripLeadingAsciiWhitespace(text);
  if (start.empty() || !absl::ascii_isalpha(start[0])) {
    return false;
  }
  const auto root = irs::geo::ParseWkt(text);
  if (!root) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(root.error()));
  }
  if (absl::c_none_of(kKeywords, [&](std::string_view keyword) {
        return root->Is(keyword);
      })) {
    return false;
  }
  const auto* named =
    root->Is("BOUNDCRS") ? root->Child("ABRIDGEDTRANSFORMATION") : &*root;
  if (!named || named->TextAt(0).empty()) {
    return false;
  }
  result.type = CoordinateReferenceSystemType::WKT2_2019;
  result.identifier = named->Identifier();
  result.has_code = !result.identifier.empty();
  if (!result.has_code) {
    result.identifier = named->TextAt(0);
  }
  result.definition = absl::StripAsciiWhitespace(text);
  return true;
}

//----------------------------------------------------------------------------------------------------------------------
// PROJJSON Parsing
//----------------------------------------------------------------------------------------------------------------------
bool CoordinateReferenceSystem::TryParsePROJJSON(
  std::string_view text, CoordinateReferenceSystem& result) {
  JSONParseError error;
  auto doc = JSONDocument::TryParse(text.data(), text.size(), error);
  if (!doc) {
    // Not a valid JSON
    return false;
  }

  auto root = doc->GetRoot();
  if (!root.IsObject()) {
    // The root is not an object
    return false;
  }

  // Get the "type" field from the root object
  auto type_val = root.GetMember("type");
  if (!type_val.IsString()) {
    return false;
  }

  // Check that the type is one of the PROJJSON CRS types
  // There are other (derived CRS) types, but they can not be used as root CRS
  // definitions
  const auto type_str = type_val.GetString();
  static const case_insensitive_set_view_t projjson_crs_types{
    "GeographicCRS",  "GeodeticCRS", "ProjectedCRS",
    "CompoundCRS",    "BoundCRS",    "VerticalCRS",
    "EngineeringCRS", "TemporalCRS", "ParametricCRS",
  };

  if (!projjson_crs_types.contains(type_str)) {
    return false;
  }

  // Start out with the root object
  auto target_val = root;

  // Special case for BoundCRS, use the name of the transformation instead
  if (absl::EqualsIgnoreCase(type_str, "BoundCRS")) {
    auto trans_val = root.GetMember("transformation");
    if (!trans_val.IsObject()) {
      return false;
    }

    // Switch to the transformation object
    target_val = trans_val;
  }

  // Try to get the "name" field from the target object
  auto name_val = target_val.GetMember("name");
  if (name_val.IsString()) {
    result.identifier = name_val.GetString();
  }

  // Try to get the "id" field from the target object
  auto id_val = target_val.GetMember("id");
  if (id_val.IsObject()) {
    auto auth_val = id_val.GetMember("authority");
    if (auth_val.IsString()) {
      result.identifier = auth_val.GetString();

      auto code_val = id_val.GetMember("code");
      result.has_code = code_val.IsInteger() || code_val.IsString();
      if (code_val.IsInteger()) {
        absl::StrAppend(&result.identifier, ":", code_val.GetSignedInteger());
      }
      if (code_val.IsString()) {
        absl::StrAppend(&result.identifier, ":", code_val.GetString());
      }
    }
  }

  result.type = CoordinateReferenceSystemType::PROJJSON;

  // Print the PROJJSON back to a string to normalize it
  // TODO: We should actually normalize the PROJJSON here (e.g. sort fields) to
  // ensure consistent equality checks
  result.definition = doc->ToString(JSONWriteFlags::NONE);

  return true;
}

//----------------------------------------------------------------------------------------------------------------------
// AUTH:CODE Parsing
//----------------------------------------------------------------------------------------------------------------------
bool CoordinateReferenceSystem::TryParseAuthCode(
  std::string_view text, CoordinateReferenceSystem& result) {
  auto beg = text.data();
  auto end = beg + text.size();

  // Remove whitespace
  while (beg != end) {
    if (!absl::ascii_isspace(*beg)) {
      break;
    }
    beg++;
  }
  while (end != beg) {
    if (!absl::ascii_isspace(*(end - 1))) {
      break;
    }
    end--;
  }

  for (auto colon_pos = beg; colon_pos != end; colon_pos++) {
    if (*colon_pos == ':') {
      bool auth_valid = true;
      for (auto ptr = beg; ptr != colon_pos; ptr++) {
        if (!absl::ascii_isalpha(*ptr)) {
          auth_valid = false;
          break;
        }
      }

      bool code_valid = true;
      for (auto ptr = colon_pos + 1; ptr != end; ptr++) {
        if (!absl::ascii_isalnum(*ptr)) {
          code_valid = false;
          break;
        }
      }

      if (auth_valid && code_valid) {
        // Valid AUTH:CODE
        result.type = CoordinateReferenceSystemType::AUTH_CODE;
        result.definition.assign(beg, UnsafeNumericCast<size_t>(end - beg));
        return true;
      }
      break;
    }
  }
  return false;
}

//----------------------------------------------------------------------------------------------------------------------
// Coordinate Reference System Parsing
//----------------------------------------------------------------------------------------------------------------------
void CoordinateReferenceSystem::ParseDefinition(
  std::string_view definition, CoordinateReferenceSystem& result) {
  if (definition.empty()) {
    result.type = CoordinateReferenceSystemType::INVALID;
    return;
  }

  // Check if the text is all whitespace
  auto all_space = true;
  for (const auto c : definition) {
    if (!absl::ascii_isspace(c)) {
      all_space = false;
      break;
    }
  }

  if (all_space) {
    result.type = CoordinateReferenceSystemType::INVALID;
    return;
  }

  // TODO: Also strip formatting
  if (!TryParsePROJJSON(definition, result) &&
      !TryParseAuthCode(definition, result) &&
      !TryParseWKT2(definition, result)) {
    // Otherwise, treat this as an opaque identifier, and don't set an explicit
    // id
    result.type = CoordinateReferenceSystemType::SRID;
    result.definition = definition;
  }
  result.srid = ParseReference(result.GetIdentifier()).srid;
}

void CoordinateReferenceSystem::Serialize(Serializer& serializer) const {
  serializer.WritePropertyWithDefault<std::string>(100, "definition",
                                                   definition, std::string());
}

CoordinateReferenceSystem CoordinateReferenceSystem::Deserialize(
  Deserializer& deserializer) {
  std::string definition;
  deserializer.ReadPropertyWithExplicitDefault<std::string>(
    100, "definition", definition, std::string());

  // If this fails for whatever reason, just return an invalid CRS
  CoordinateReferenceSystem result;
  try {
    ParseDefinition(definition, result);
  } catch (...) {
    result.definition = "";
    result.type = CoordinateReferenceSystemType::INVALID;
  }
  return result;
}

}  // namespace duckdb
