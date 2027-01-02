////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 1995-2003 Gerald Evenden
/// Copyright 2000-2026 Frank Warmerdam, Even Rouault and the authors of PROJ
///
/// Ported from PROJ, licensed under the MIT License, the text of which is in
/// resources/licenses/proj/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/geo/projection_spec.hpp"

namespace irs::geo {

struct WrittenSystem {
  std::optional<CoordinateSystem> Identify() const;
  bool SharesCoordinates(const WrittenSystem& other) const;

  std::string name;
  std::string identifier;
  Datum datum;
  std::string datum_name;
  std::expected<ProjectionSpec, std::string> spec;
  std::optional<CoordinateSystem> known;
  std::optional<uint16_t> datum_row;
  bool is_projected = false;
  bool is_north_first = false;
  bool contradicts_identifier = false;
};

std::expected<WrittenSystem, std::string> ReadCoordinateSystem(
  std::string_view text);

}  // namespace irs::geo
