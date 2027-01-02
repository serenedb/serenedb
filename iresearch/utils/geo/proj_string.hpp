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

#include <expected>
#include <string>
#include <string_view>

#include "iresearch/utils/geo/projection_spec.hpp"

namespace irs::geo {

std::expected<ProjectionSpec, std::string> ParseProjString(
  std::string_view text);

std::string WriteNumber(double value);
std::string WriteProjString(const ProjectionSpec& spec);

}  // namespace irs::geo
