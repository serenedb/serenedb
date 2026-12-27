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

#include <iresearch/common/types.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/column_output.hpp"

namespace irs::codecs {

bool HoldRows(const duckdb::BaseStatistics& stats, const ScanColumn& output,
              Answer answer);
bool HoldNonEmptyRows(const duckdb::BaseStatistics& stats,
                      const ScanColumn& output, Answer answer);

const DecompressionFunction& StatisticsRows(const ScanColumn& output,
                                            duckdb::PhysicalType physical,
                                            Answer answer);

const DecompressionFunction& NonEmptyStatisticsRows();

}  // namespace irs::codecs
