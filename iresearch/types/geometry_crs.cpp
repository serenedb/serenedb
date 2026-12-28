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
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <array>
#include <limits>
#include <vector>

#include "fast_float/fast_float.h"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

//----------------------------------------------------------------------------------------------------------------------
// WKT2:2019 Parsing
//----------------------------------------------------------------------------------------------------------------------
namespace {

class WKTKeyword;
class WKTNumber;
class WKTString;

class WKTValue {
 public:
  enum class Type {
    KEYWORD,
    NUMBER,
    STRING,
  } type;
  virtual ~WKTValue() = default;

  template<typename T>
  T& As() {
    D_ASSERT(T::TYPE == type);
    return static_cast<T&>(*this);
  }

  template<typename T>
  const T& As() const {
    D_ASSERT(T::TYPE == type);
    return static_cast<const T&>(*this);
  }

  bool IsKeyword() const { return type == Type::KEYWORD; }
  bool IsNumber() const { return type == Type::NUMBER; }
  bool IsString() const { return type == Type::STRING; }

 protected:
  explicit WKTValue(Type type_p) : type(type_p) {}
};

class WKTKeyword final : public WKTValue {
 public:
  static constexpr auto TYPE = Type::KEYWORD;

  const std::string& GetName() const { return name; }

  const std::vector<std::unique_ptr<WKTValue>>& GetChildren() const {
    return children;
  }

  bool Match(const char* keyword) const {
    return absl::EqualsIgnoreCase(name, keyword);
  }

  explicit WKTKeyword(std::string name,
                      std::vector<std::unique_ptr<WKTValue>> children_p)
    : WKTValue(TYPE), name(std::move(name)), children(std::move(children_p)) {}

 private:
  std::string name;
  std::vector<std::unique_ptr<WKTValue>> children;
};

class WKTNumber final : public WKTValue {
 public:
  static constexpr auto TYPE = Type::NUMBER;

  double GetValue() const { return value; }

  explicit WKTNumber(double value_p) : WKTValue(TYPE), value(value_p) {}

 private:
  double value;
};

class WKTString final : public WKTValue {
 public:
  static constexpr auto TYPE = Type::STRING;

  const std::string& GetValue() const { return value; }

  explicit WKTString(std::string value)
    : WKTValue(TYPE), value(std::move(value)) {}

 private:
  std::string value;
};

class WKTParser {
 public:
  static std::unique_ptr<WKTValue> Parse(std::string_view wkt) {
    WKTParser parser(wkt.data(), wkt.size());

    // Skip initial whitespace
    parser.SkipWhitespace();

    // Parse the root node
    auto node = parser.ParseNode();

    return node;
  }

 private:
  const char* beg;
  const char* end;
  const char* pos;
  uint32_t depth;

 private:
  WKTParser(const char* text, size_t size)
    : beg(text), end(text + size), pos(text), depth(0) {}

  bool TryMatch(char c) {
    if (pos < end && *pos == c) {
      pos++;
      SkipWhitespace();  // remove trailing whitespace
      return true;
    }
    return false;  // not matched
  }

  void Match(char c) {
    if (!TryMatch(c)) {
      if (pos == end) {
        throw InvalidInputException(
          "Expected '%c' but got end of input at position %zu", c, pos - beg);
      }
      throw InvalidInputException("Expected '%c' but got '%c' at position %zu",
                                  c, *pos, pos - beg);
    }
  }

  bool TryMatchText(std::string& result) {
    const auto start = pos;
    // First character must be alphabetic or underscore
    if (pos < end && (absl::ascii_isalpha(*pos) || *pos == '_')) {
      pos++;
      // Subsequent characters can also include digits
      while (pos < end && (absl::ascii_isalnum(*pos) || *pos == '_')) {
        pos++;
      }
    }
    if (pos == start) {
      // Didnt match any text
      return false;
    }
    result.assign(start, UnsafeNumericCast<size_t>(pos - start));

    SkipWhitespace();
    return true;
  }

  std::unique_ptr<WKTValue> ParseStringNode() {
    if (!TryMatch('"')) {
      return nullptr;
    }
    const char* start = pos;
    std::string result;
    while (pos < end) {
      if (*pos == '"') {
        // Check for escaped quote (doubled quote)
        if (pos + 1 < end && *(pos + 1) == '"') {
          // Append everything up to and including one quote
          result.append(start, UnsafeNumericCast<size_t>(pos - start + 1));
          pos += 2;  // Skip both quotes
          start = pos;
        } else {
          // End of string
          break;
        }
      } else {
        pos++;
      }
    }
    if (pos == end) {
      throw InvalidInputException(
        "Unterminated string starting at position %zu", start - beg);
    }
    // Append any remaining content before the closing quote
    result.append(start, UnsafeNumericCast<size_t>(pos - start));

    Match('"');
    SkipWhitespace();

    return std::make_unique<WKTString>(std::move(result));
  }

  std::unique_ptr<WKTValue> ParseKeywordNode() {
    std::string name;
    std::vector<std::unique_ptr<WKTValue>> children;

    if (!TryMatchText(name)) {
      return nullptr;
    }

    if (TryMatch('[')) {
      do {
        auto child = ParseNode();
        if (!child) {
          break;
        }
        children.push_back(std::move(child));
      } while (TryMatch(','));

      Match(']');
      return std::make_unique<WKTKeyword>(std::move(name), std::move(children));
    }

    if (TryMatch('(')) {
      do {
        auto child = ParseNode();
        if (!child) {
          break;
        }
        children.push_back(std::move(child));
      } while (TryMatch(','));
      Match(')');
      return std::make_unique<WKTKeyword>(std::move(name), std::move(children));
    }

    // Nodes don't have to have children
    return std::make_unique<WKTKeyword>(std::move(name), std::move(children));
  }

  std::unique_ptr<WKTValue> ParseNumberNode() {
    if (pos != end) {
      double num;
      const auto res = fast_float::from_chars(pos, end, num);
      if (res.ec != std::errc()) {
        return nullptr;
      }
      pos = res.ptr;     // update position to the end of the parsed number
      SkipWhitespace();  // remove trailing whitespace
      return std::make_unique<WKTNumber>(num);
    }

    return nullptr;
  }

  std::unique_ptr<WKTValue> ParseNode() {
    // Increment depth to avoid stack overflow on malicious input
    if (depth++ > 1000) {
      throw InvalidInputException("WKT input is too deeply nested to parse");
    }

    std::unique_ptr<WKTValue> node = nullptr;

    node = ParseStringNode();
    if (node) {
      return node;
    }

    node = ParseKeywordNode();
    if (node) {
      return node;
    }

    node = ParseNumberNode();
    if (node) {
      return node;
    }

    return nullptr;
  }

  void SkipWhitespace() {
    while (pos < end && absl::ascii_isspace(*pos)) {
      pos++;
    }
  }
};

static std::string TryExtractIDFromWKTNode(const WKTKeyword& keyword) {
  auto& children = keyword.GetChildren();
  for (const auto& child : children) {
    if (!child->IsKeyword()) {
      continue;
    }

    const auto& child_keyword = child->As<WKTKeyword>();
    if (!child_keyword.Match("ID")) {
      continue;
    }

    auto& id_children = child_keyword.GetChildren();
    if (id_children.size() < 2) {
      continue;
    }

    const auto& first = id_children[0];
    const auto& second = id_children[1];

    if (!first->IsString()) {
      continue;
    }

    const auto& code_auth = first->As<WKTString>().GetValue();
    if (second->IsNumber()) {
      const auto number = second->As<WKTNumber>().GetValue();
      if (number < 0 ||
          number > static_cast<double>(std::numeric_limits<idx_t>::max())) {
        continue;
      }
      return absl::StrCat(code_auth, ":", static_cast<idx_t>(number));
    }
    if (second->IsString()) {
      return absl::StrCat(code_auth, ":", second->As<WKTString>().GetValue());
    }
    return std::string();
  }

  return std::string();
}

uint32_t SridOf(std::string_view identifier) {
  constexpr uint32_t kNad83 = 4269;
  if (absl::EqualsIgnoreCase(identifier, "OGC:CRS84") ||
      absl::EqualsIgnoreCase(identifier, "CRS:84")) {
    return CoordinateReferenceSystem::kWgs84;
  }
  if (absl::EqualsIgnoreCase(identifier, "OGC:CRS83")) {
    return kNad83;
  }
  constexpr std::array<std::string_view, 4> kNumbered = {"", "EPSG", "ESRI",
                                                         "SRID"};
  const auto colon = identifier.find(':');
  const auto authority =
    colon == std::string_view::npos ? "" : identifier.substr(0, colon);
  uint32_t srid = 0;
  return absl::c_any_of(kNumbered,
                        [&](std::string_view known) {
                          return absl::EqualsIgnoreCase(authority, known);
                        }) &&
             absl::SimpleAtoi(identifier.substr(colon + 1), &srid)
           ? srid
           : 0;
}

using Ellipsoid = CoordinateReferenceSystem::Ellipsoid;

constexpr Ellipsoid kWgs84Ellipsoid{6378137, 298.257223563};

Ellipsoid EllipsoidOf(uint32_t srid) {
  constexpr Ellipsoid kGrs80{6378137, 298.257222101};
  constexpr Ellipsoid kInternational{6378388, 297};
  constexpr Ellipsoid kBessel{6377397.155, 299.1528128};
  constexpr Ellipsoid kKrassowsky{6378245, 298.3};
  constexpr Ellipsoid kAustralian{6378160, 298.25};
  switch (srid) {
    case 4152:
    case 4167:
    case 4171:
    case 4173:
    case 4258:
    case 4269:
    case 4283:
    case 4490:
    case 4612:
    case 4617:
    case 4619:
    case 4674:
    case 4955:
    case 6668:
    case 7844:
      return kGrs80;
    case 4123:
    case 4181:
    case 4207:
    case 4208:
    case 4218:
    case 4225:
    case 4230:
    case 4231:
    case 4236:
    case 4247:
    case 4248:
    case 4265:
    case 4272:
    case 4274:
    case 4313:
    case 4806:
      return kInternational;
    case 4124:
    case 4149:
    case 4150:
    case 4156:
    case 4211:
    case 4289:
    case 4301:
    case 4312:
    case 4314:
    case 4818:
      return kBessel;
    case 4178:
    case 4179:
    case 4200:
    case 4284:
      return kKrassowsky;
    case 4202:
    case 4203:
    case 4618:
      return kAustralian;
    case 4242:
    case 4267:
      return {6378206.4, 294.978698213898};
    case 4277:
      return {6377563.396, 299.3249646};
    case 4322:
      return {6378135, 298.26};
    case 4740:
      return {6378136, 298.257839303};
    default:
      return kWgs84Ellipsoid;
  }
}

const WKTKeyword* FindEllipsoid(const WKTValue& value) {
  if (!value.IsKeyword()) {
    return nullptr;
  }
  const auto& keyword = value.As<WKTKeyword>();
  if (keyword.Match("ELLIPSOID") || keyword.Match("SPHEROID")) {
    return &keyword;
  }
  for (const auto& child : keyword.GetChildren()) {
    if (const auto* found = FindEllipsoid(*child)) {
      return found;
    }
  }
  return nullptr;
}

JSONValue FindEllipsoid(const JSONValue& crs) {
  for (const std::string_view datum : {"datum", "datum_ensemble"}) {
    if (const auto found = crs.GetMember(datum).GetMember("ellipsoid");
        found.IsObject()) {
      return found;
    }
  }
  const auto base = crs.GetMember("base_crs");
  return base.IsObject() ? FindEllipsoid(base) : JSONValue{};
}

}  // namespace

CoordinateReferenceSystem::Ellipsoid CoordinateReferenceSystem::GetEllipsoid()
  const {
  if (type == CoordinateReferenceSystemType::WKT2_2019) {
    const auto node = WKTParser::Parse(definition);
    const auto* found = node ? FindEllipsoid(*node) : nullptr;
    if (found && found->GetChildren().size() >= 3) {
      const auto& radius = *found->GetChildren()[1];
      const auto& flattening = *found->GetChildren()[2];
      if (radius.IsNumber() && flattening.IsNumber()) {
        return {radius.As<WKTNumber>().GetValue(),
                flattening.As<WKTNumber>().GetValue()};
      }
    }
  } else if (type == CoordinateReferenceSystemType::PROJJSON) {
    JSONParseError error;
    const auto doc =
      JSONDocument::TryParse(definition.data(), definition.size(), error);
    const auto found = doc ? FindEllipsoid(doc->GetRoot()) : JSONValue{};
    if (const auto radius = found.GetMember("semi_major_axis").GetDouble();
        radius > 0) {
      const auto polar = found.GetMember("semi_minor_axis").GetDouble();
      return {radius, polar > 0
                        ? radius / (radius - polar)
                        : found.GetMember("inverse_flattening").GetDouble()};
    }
    if (const auto radius = found.GetMember("radius").GetDouble(); radius > 0) {
      return {radius, 0};
    }
  }
  return EllipsoidOf(srid);
}

const CoordinateReferenceSystem& CoordinateReferenceSystem::Wgs84() {
  static const CoordinateReferenceSystem crs{"OGC:CRS84"};
  return crs;
}

bool CoordinateReferenceSystem::IsProjected() const {
  switch (type) {
    case CoordinateReferenceSystemType::WKT2_2019:
      return absl::StartsWithIgnoreCase(definition, "PROJCRS") ||
             absl::StartsWithIgnoreCase(definition, "PROJECTEDCRS");
    case CoordinateReferenceSystemType::PROJJSON: {
      JSONParseError error;
      const auto doc =
        JSONDocument::TryParse(definition.data(), definition.size(), error);
      return doc &&
             absl::EqualsIgnoreCase(
               doc->GetRoot().GetMember("type").GetString(), "ProjectedCRS");
    }
    default:
      return IsProjected(srid);
  }
}

CoordinateReferenceSystem::Reference CoordinateReferenceSystem::ParseReference(
  std::string_view name) {
  constexpr std::array<std::string_view, 4> kDefinitions = {
    "urn:ogc:def:crs:", "urn:x-ogc:def:crs:", "http://www.opengis.net/def/crs/",
    "https://www.opengis.net/def/crs/"};
  name = absl::StripAsciiWhitespace(name);
  if (absl::ConsumePrefix(&name, "http://www.opengis.net/gml/srs/epsg.xml#")) {
    return {.srid = SridOf(name)};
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
    const auto srid = SridOf(absl::StrCat(parts[0], ":", parts[2]));
    return {.srid = srid,
            .north_first =
              absl::EqualsIgnoreCase(parts[0], "EPSG") && !IsProjected(srid)};
  }
  return {.srid = SridOf(name)};
}

std::string CoordinateReferenceSystem::NameOf(uint32_t srid, NameForm form) {
  constexpr uint32_t kGoogleMercator = 900913;
  constexpr uint32_t kFirstOfEsri = 1 << 15;
  const auto authority =
    srid >= kFirstOfEsri && srid != kGoogleMercator ? "ESRI" : "EPSG";
  return form == NameForm::Urn
           ? absl::StrCat("urn:ogc:def:crs:", authority, "::", srid)
           : absl::StrCat(authority, ":", srid);
}

bool CoordinateReferenceSystem::IsProjected(uint32_t srid) {
  constexpr std::array<uint32_t, 5> kLonLatAmongProjected = {3819, 3821, 3824,
                                                             3889, 3906};
  constexpr std::array<uint32_t, 3> kWebMercator = {102100, 102113, 900913};
  return (srid >= 2000 && srid < 4000 &&
          !absl::c_linear_search(kLonLatAmongProjected, srid)) ||
         (srid >= 20000 && srid < 33000) ||
         absl::c_linear_search(kWebMercator, srid);
}

bool CoordinateReferenceSystem::TryParseWKT2(
  std::string_view text, CoordinateReferenceSystem& result) {
  const auto node = WKTParser::Parse(text);

  if (!node) {
    // Not a valid WKT2 string
    return false;
  }

  if (!node->IsKeyword()) {
    return false;
  }

  const auto& keyword = node->As<WKTKeyword>();

  // Check that this is a valid CRS keyword
  auto found = false;

  const auto crs_keywords = {
    // WKT2019 keywords
    "BOUNDCRS",     "COMPOUNDCRS", "ENGCRS",        "ENGINEERINGCRS", "GEODCRS",
    "GEODETICCRS",  "GEOGCRS",     "GEOGRAPHICCRS", "PARAMETRICCRS",  "PROJCRS",
    "PROJECTEDCRS", "TIMECRS",     "VERTCRS",       "VERTICALCRS"
    // Older WKT1 keywords (we dont support these for now)
    // "COMPDCS",
    // "FITTED_CS",
    // "GEOCCS",
    // "GEOGCS",
    // "LOCAL_CS",
    // "PROJCS",
    // "VERT_CS",
  };

  // Check if we match any of the CRS keywords
  for (auto& kw : crs_keywords) {
    if (keyword.Match(kw)) {
      found = true;
      break;
    }
  }

  if (!found) {
    // Not a valid CRS keyword
    return false;
  }

  auto& children = keyword.GetChildren();
  if (children.empty()) {
    // Needs a name
    return false;
  }

  // Special case for BOUNDCRS, use the name of the transform instead
  if (keyword.Match("BOUNDCRS")) {
    if (children.size() < 3) {
      // Needs at least source CRS, target CRS and transform
      return false;
    }

    const auto& transform_node = children[2];
    if (!transform_node->IsKeyword()) {
      // Transform needs to be a keyword
      return false;
    }

    const auto& transform_keyword = transform_node->As<WKTKeyword>();
    auto& transform_children = transform_keyword.GetChildren();
    if (transform_children.empty()) {
      // Transform needs a name
      return false;
    }

    const auto& first_transform_child = transform_children[0];
    if (!first_transform_child->IsString()) {
      // First child of transform needs to be a string (the name)
      return false;
    }

    // TODO: Parse "ID" subnode to get the code
    auto name = TryExtractIDFromWKTNode(transform_keyword);
    if (name.empty()) {
      // Pick name as fallback instead of code
      name = first_transform_child->As<WKTString>().GetValue();
    }

    result.type = CoordinateReferenceSystemType::WKT2_2019;
    result.identifier = name;
    result.definition = text;

    // Also trim text
    // TODO: Normalize WKT Input
    absl::StripAsciiWhitespace(&result.definition);

    return true;
  }

  // Otherwise, the name is the first child
  const auto& first = children[0];
  if (!first->IsString()) {
    // Pick name as fallback instead of code
    return false;
  }

  auto name = TryExtractIDFromWKTNode(keyword);
  if (name.empty()) {
    // Pick name as fallback
    name = first->As<WKTString>().GetValue();
  }

  result.type = CoordinateReferenceSystemType::WKT2_2019;
  result.identifier = name;
  result.definition = text;

  // Also trim text
  // TODO: Normalize WKT Input
  absl::StripAsciiWhitespace(&result.definition);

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
