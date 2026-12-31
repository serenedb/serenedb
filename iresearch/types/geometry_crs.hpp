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

#pragma once

#include <cmath>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

enum class CoordinateReferenceSystemType : uint8_t {
  //! Not set / invalid
  INVALID = 0,
  //! Opaque identifier
  SRID = 1,
  //! AUTH:CODE format
  AUTH_CODE = 2,
  //! PROJJSON format
  PROJJSON = 3,
  //! WKT2_2019 format
  WKT2_2019 = 4,
};

class CoordinateReferenceSystem {
 public:
  CoordinateReferenceSystem() = default;

  explicit CoordinateReferenceSystem(std::string_view definition) {
    ParseDefinition(definition, *this);
  }

  //! Get the identified type of the coordinate reference system
  CoordinateReferenceSystemType GetType() const { return type; }

  //! Get the full provided definition of the coordinate reference system
  const std::string& GetDefinition() const { return definition; }

  //! Get the "identifier" of the coordinate reference system (e.g. "EPSG:4326")
  //! This is the same as the definition for AUTH:CODE and SRID types
  const std::string& GetIdentifier() const {
    return identifier.empty() ? definition : identifier;
  }

  //! How an error names this system beside another one
  const std::string& GetNameBeside(
    const CoordinateReferenceSystem& other) const {
    return GetIdentifier() == other.GetIdentifier() ? definition
                                                    : GetIdentifier();
  }

  //! Is this a fully-defined coordinate system?
  bool IsComplete() const {
    switch (GetType()) {
      case CoordinateReferenceSystemType::PROJJSON:
      case CoordinateReferenceSystemType::WKT2_2019:
        return true;
      default:
        return false;
    }
  }

  static constexpr uint32_t kWgs84 = 4326;
  static constexpr std::string_view kDefaultInFiles = "OGC:CRS84";
  static constexpr std::string_view kUnknownInFiles = "srid:0";

  static const CoordinateReferenceSystem& Wgs84();

  struct Ellipsoid {
    double equatorial_radius;
    double inverse_flattening;
  };

  struct Reference {
    uint32_t srid = 0;
    bool north_first = false;
  };

  static Reference ParseReference(std::string_view name);

  enum class NameForm : uint8_t {
    Short,
    Urn,
  };

  static std::string NameOf(uint32_t srid, NameForm form);

  static std::optional<CoordinateReferenceSystem> Identify(
    std::string_view text);
  std::optional<CoordinateReferenceSystem> ToProjJson() const;

  uint32_t GetSrid() const { return srid; }
  //! Whether the name says all about the system: an authority defines it
  bool IsRegistered() const;
  Ellipsoid GetEllipsoid() const;
  bool IsProjected() const;
  static bool IsProjected(uint32_t srid);
  bool IsWgs84() const { return srid == kWgs84; }

  //! Two systems are equal when an authority gave them the same code or their
  //! definitions are the same text. A name alone says nothing: every system
  //! somebody made up is called "unknown"
  bool Equals(const CoordinateReferenceSystem& other) const {
    return (has_code && other.has_code && identifier == other.identifier) ||
           (type == other.type && definition == other.definition);
  }

  template<typename H>
  friend H AbslHashValue(H state, const CoordinateReferenceSystem& crs) {
    return H::combine(std::move(state),
                      crs.has_code ? crs.identifier : crs.definition);
  }

  bool SharesCoordinates(const CoordinateReferenceSystem& other) const;

  //! Serialize this CRS to a binary format
  void Serialize(Serializer& serializer) const;

  //! Deserialize a CRS from a binary format
  static CoordinateReferenceSystem Deserialize(Deserializer& deserializer);

 private:
  static void ParseDefinition(std::string_view text,
                              CoordinateReferenceSystem& result);
  static bool TryParseAuthCode(std::string_view text,
                               CoordinateReferenceSystem& result);
  static bool TryParseWKT2(std::string_view text,
                           CoordinateReferenceSystem& result);
  static bool TryParsePROJJSON(std::string_view text,
                               CoordinateReferenceSystem& result);

 private:
  //! The type of the coordinate reference system
  CoordinateReferenceSystemType type = CoordinateReferenceSystemType::INVALID;

  //! The text definition of the coordinate reference system
  //! E.g. "AUTH:CODE", or a PROJJSON or WKT2 string
  std::string definition;

  //! The identifier code of the coordinate reference system
  //! This can usually be derived from the text definition, but is cached here
  //! for convenience
  std::string identifier;

  uint32_t srid = 0;

  //! Is the identifier an authority with its code, and not just a name?
  bool has_code = false;
};

}  // namespace duckdb
