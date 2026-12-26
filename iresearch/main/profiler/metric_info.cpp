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

#include "iresearch/main/profiler/metric_info.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/enums/optimizer_type.hpp"
#include "iresearch/main/profiler/metrics.hpp"

namespace duckdb {

std::vector<MetricInfo> AllMetrics() {
  std::vector<MetricInfo> metrics{
#define DUCKDB_METRIC(METRIC)                                        \
  {                                                                  \
    METRIC::Name, METRIC::TypeStr, METRIC::Description, METRIC::Unit \
  }
#include "iresearch/main/profiler/metrics_manager.gen.inc"
#undef DUCKDB_METRIC
  };
  for (const auto type : magic_enum::enum_values<OptimizerType>()) {
    if (type == OptimizerType::INVALID) {
      continue;
    }
    const auto name = absl::AsciiStrToLower(magic_enum::enum_name(type));
    metrics.emplace_back(absl::StrCat("optimizer.", name), "double",
                         absl::StrCat("Time spent in the ", name, " optimizer"),
                         "seconds");
  }
  return metrics;
}

}  // namespace duckdb
