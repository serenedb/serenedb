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

#include "connector/space_filling_curve.hpp"

namespace duckdb {

class BoostGeometry;
}

namespace sdb::connector {

inline constexpr uint32_t kMaxCartesianCells = 4096;

struct CartesianOptions {
  uint32_t max_level = curve::kMaxLevel;
  uint32_t max_cells = 64;
  bool hilbert = false;
  uint32_t shape_cells = 16;

  bool operator==(const CartesianOptions&) const = default;
};

std::vector<curve::Cell> CoverCartesianGeometry(
  const duckdb::BoostGeometry& geometry, const CartesianOptions& options,
  bool query = true);

std::vector<std::string> CartesianTerms(std::string_view wkb,
                                        CartesianOptions options, bool query);

std::vector<std::string> CartesianTerms(std::span<const curve::Cell> cells,
                                        bool hilbert, bool query);

}  // namespace sdb::connector
