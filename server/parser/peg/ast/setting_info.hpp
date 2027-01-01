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

#include <string>

#include "iresearch/runtime/set_scope.hpp"
#include "iresearch/types/name/identifier.hpp"

namespace duckdb {

struct SettingInfo {
  Identifier name;
  SetScope scope = SetScope::AUTOMATIC;  // Default value is defined here
};

}  // namespace duckdb
