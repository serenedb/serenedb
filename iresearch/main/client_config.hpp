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
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/enums/profiling_coverage.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/progress_bar/progress_bar.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/main/user_settings.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class ClientContext;
class PhysicalOperator;
class PreparedStatementData;

struct ClientConfig {
  static constexpr idx_t kStreamingBufferSize = 10ULL << 20;

  static ClientConfig& GetConfig(ClientContext& context);
  static const ClientConfig& GetConfig(const ClientContext& context);

  bool GetUserVariable(std::string_view name, Value& result) const {
    const auto entry = user_variables.find(name);
    if (entry == user_variables.end()) {
      return false;
    }
    result = entry->second;
    return true;
  }

  bool verify_parallelism = false;
  bool enable_profiler = false;
  ProfilingCoverage profiling_coverage = ProfilingCoverage::SELECT;
  std::string profiler_print_format = "query_tree";
  std::string profiler_save_location;
  std::vector<std::string> tracked_metrics{"*"};
  irs::containers::NodeHashMap<std::string, Value> profiling_renderer_settings;

  bool enable_progress_bar = false;
  bool print_progress_bar = true;
  int32_t wait_time = 2000;
  progress_bar_display_create_func_t display_create_func;
  std::function<void(idx_t rows, idx_t bytes)> sink_progress_callback;

  optional_idx threads;
  optional_idx operator_memory_limit;
  idx_t max_streaming_buffer_size = kStreamingBufferSize;
  std::unique_ptr<PhysicalOperator> (*get_result_collector)(
    ClientContext& context, PreparedStatementData& data) = nullptr;

  LocalUserSettings user_settings;
  irs::containers::FlatHashMap<uint32_t, Value> session_defaults;
  case_insensitive_map_t<Value> custom_settings;
  case_insensitive_map_t<Value> custom_defaults;
  case_insensitive_map_t<Value> user_variables;
};

}  // namespace duckdb
