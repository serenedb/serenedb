////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/qualified_name.hpp"

namespace duckdb {

enum class VacuumMaintenance : uint8_t {
  NONE,
  COMPACT,
  FLUSH,
  PACK,
};

enum class VacuumScope : uint8_t {
  TABLE,
  INDEX,
  SCHEMA,
  DATABASE,
  ALL,
};

std::string VacuumMaintenanceOption(VacuumMaintenance maintenance,
                                    VacuumScope scope);

struct VacuumOptions {
  bool vacuum = false;
  bool analyze = false;
  bool only_database_stats = false;
  VacuumMaintenance maintenance = VacuumMaintenance::NONE;
  VacuumScope scope = VacuumScope::TABLE;
};

struct VacuumTarget {
  std::string ToString() const;

  QualifiedName name;
  std::vector<Identifier> columns;
};

struct VacuumInfo {
  std::string ToString() const;

  VacuumOptions options;
  std::vector<VacuumTarget> targets;
};

}  // namespace duckdb
