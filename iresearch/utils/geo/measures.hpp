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
#include <span>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

enum class Measure : uint8_t {
  Area,
  Length,
  Perimeter,
  Outline,
};

double SignedRingArea(const Vertices& ring) noexcept;
double RingArea(const Vertices& ring) noexcept;

void MeasureOnPlane(Measure measure, const duckdb::Vector& rows,
                    duckdb::idx_t count, duckdb::Vector& result);

void MeasureInSpace(Measure measure, const duckdb::Vector& rows,
                    duckdb::idx_t count, duckdb::Vector& result);

void MeasureOnGlobe(Measure measure, const Spheroid& spheroid,
                    std::span<const duckdb::Vector> args, duckdb::idx_t count,
                    duckdb::Vector& result);

double LengthOnSpheroid(const GeometryRow& row, const Spheroid& spheroid,
                        bool with_heights);

}  // namespace irs::geo
