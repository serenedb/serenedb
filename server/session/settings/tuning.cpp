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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <cmath>
#include <iterator>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/values/postgres_bool.hpp"
#include "server/session/settings/config.hpp"

namespace sdb {
namespace {

using duckdb::LogicalTypeId;

enum class Kind : uint8_t {
  Switch,
  Number,
  Quantity,
  Choice,
  Locale,
};

struct TuningSetting {
  std::string_view name;
  Kind kind;
  LogicalTypeId type;
  double number = 0;
  std::string_view text = {};
  double min = 0;
  double max = 0;
  double step = 0;
  std::span<const SettingUnit> units = {};
  std::span<const std::string_view> values = {};
  std::string_view on = {};
  bool superuser = false;
};

constexpr double kIntMax = std::numeric_limits<int32_t>::max();
constexpr double kNoLimit = std::numeric_limits<double>::max();
constexpr double kBlock = 8;

constexpr SettingUnit kSizeUnits[] = {
  {"B", 1.0 / 1024}, {"kB", 1},          {"MB", 1024},
  {"GB", 1048576},   {"TB", 1073741824},
};

constexpr TuningSetting Switch(std::string_view name, bool on) {
  return {.name = name,
          .kind = Kind::Switch,
          .type = LogicalTypeId::BOOLEAN,
          .number = on ? 1.0 : 0.0};
}

constexpr TuningSetting Count(std::string_view name, double initial, double min,
                              double max) {
  return {.name = name,
          .kind = Kind::Number,
          .type = LogicalTypeId::INTEGER,
          .number = initial,
          .min = min,
          .max = max};
}

constexpr TuningSetting Cost(std::string_view name, double initial, double min,
                             double max) {
  return {.name = name,
          .kind = Kind::Number,
          .type = LogicalTypeId::DOUBLE,
          .number = initial,
          .min = min,
          .max = max};
}

constexpr TuningSetting Size(std::string_view name, double initial, double min,
                             double max, double step = 1) {
  return {.name = name,
          .kind = Kind::Quantity,
          .type = LogicalTypeId::VARCHAR,
          .number = initial * step,
          .min = min * step,
          .max = max * step,
          .step = step,
          .units = kSizeUnits};
}

constexpr TuningSetting Delay(std::string_view name, double initial, double min,
                              double max) {
  return {.name = name,
          .kind = Kind::Quantity,
          .type = LogicalTypeId::VARCHAR,
          .number = initial,
          .min = min,
          .max = max,
          .units = kTimeUnits};
}

constexpr TuningSetting Choice(std::string_view name, std::string_view initial,
                               std::span<const std::string_view> values,
                               std::string_view on = "on") {
  return {.name = name,
          .kind = Kind::Choice,
          .type = LogicalTypeId::VARCHAR,
          .text = initial,
          .values = values,
          .on = on};
}

constexpr TuningSetting Locale(std::string_view name,
                               std::span<const std::string_view> values) {
  return {.name = name,
          .kind = Kind::Locale,
          .type = LogicalTypeId::VARCHAR,
          .text = values.front(),
          .values = values};
}

constexpr TuningSetting Superuser(TuningSetting setting) {
  setting.superuser = true;
  return setting;
}

constexpr std::string_view kConstraintExclusion[] = {"partition", "on", "off"};
constexpr std::string_view kFileCopyMethod[] = {"copy", "clone"};
constexpr std::string_view kPlanCacheMode[] = {"auto", "force_generic_plan",
                                               "force_custom_plan"};
constexpr std::string_view kSynchronousCommit[] = {"local", "remote_write",
                                                   "remote_apply", "on", "off"};
constexpr std::string_view kWalCompression[] = {"pglz", "lz4", "zstd", "on",
                                                "off"};

constexpr std::string_view kLocales[] = {
  "C.UTF-8", "C.utf8", "C", "POSIX", "en_US.UTF-8", "en_US.utf8", "en_US",
};
constexpr auto kLocalesWithoutCurrency = std::span{kLocales}.first<4>();

constexpr TuningSetting kTuningSettings[] = {
  Size("backend_flush_after", 0, 0, 256, kBlock),
  Superuser(Count("commit_delay", 0, 0, 100000)),
  Count("commit_siblings", 5, 0, 1000),
  Choice("constraint_exclusion", "partition", kConstraintExclusion),
  Cost("cpu_index_tuple_cost", 0.005, 0, kNoLimit),
  Cost("cpu_operator_cost", 0.0025, 0, kNoLimit),
  Cost("cpu_tuple_cost", 0.01, 0, kNoLimit),
  Cost("cursor_tuple_fraction", 0.1, 0, 1),
  Count("default_statistics_target", 100, 1, 10000),
  Size("effective_cache_size", 524288, 1, kIntMax, kBlock),
  Count("effective_io_concurrency", 16, 0, 1000),
  Switch("enable_async_append", true),
  Switch("enable_bitmapscan", true),
  Switch("enable_distinct_reordering", true),
  Switch("enable_gathermerge", true),
  Switch("enable_group_by_reordering", true),
  Switch("enable_hashagg", true),
  Switch("enable_hashjoin", true),
  Switch("enable_incremental_sort", true),
  Switch("enable_indexonlyscan", true),
  Switch("enable_indexscan", true),
  Switch("enable_material", true),
  Switch("enable_memoize", true),
  Switch("enable_mergejoin", true),
  Switch("enable_nestloop", true),
  Switch("enable_parallel_append", true),
  Switch("enable_parallel_hash", true),
  Switch("enable_partition_pruning", true),
  Switch("enable_partitionwise_aggregate", false),
  Switch("enable_partitionwise_join", false),
  Switch("enable_presorted_aggregate", true),
  Switch("enable_self_join_elimination", true),
  Switch("enable_seqscan", true),
  Switch("enable_sort", true),
  Switch("enable_tidscan", true),
  Choice("file_copy_method", "copy", kFileCopyMethod),
  Count("from_collapse_limit", 8, 1, kIntMax),
  Switch("geqo", true),
  Count("geqo_effort", 5, 1, 10),
  Count("geqo_generations", 0, 0, kIntMax),
  Count("geqo_pool_size", 0, 0, kIntMax),
  Cost("geqo_seed", 0, 0, 1),
  Cost("geqo_selection_bias", 2, 1.5, 2),
  Count("geqo_threshold", 12, 2, kIntMax),
  Size("gin_pending_list_limit", 4096, 64, kIntMax),
  Cost("hash_mem_multiplier", 2, 1, 1000),
  Size("io_combine_limit", 16, 1, 128, kBlock),
  Switch("jit", true),
  Cost("jit_above_cost", 100000, -1, kNoLimit),
  Cost("jit_inline_above_cost", 500000, -1, kNoLimit),
  Cost("jit_optimize_above_cost", 500000, -1, kNoLimit),
  Count("join_collapse_limit", 8, 1, kIntMax),
  Superuser(Locale("lc_messages", kLocales)),
  Locale("lc_monetary", kLocalesWithoutCurrency),
  Locale("lc_numeric", kLocales),
  Locale("lc_time", kLocales),
  Size("logical_decoding_work_mem", 65536, 64, kIntMax),
  Count("maintenance_io_concurrency", 16, 0, 1000),
  Size("maintenance_work_mem", 65536, 64, kIntMax),
  Count("max_parallel_maintenance_workers", 2, 0, 1024),
  Count("max_parallel_workers", 8, 0, 1024),
  Size("min_parallel_index_scan_size", 64, 0, 715827882, kBlock),
  Size("min_parallel_table_scan_size", 1024, 0, 715827882, kBlock),
  Switch("parallel_leader_participation", true),
  Cost("parallel_setup_cost", 1000, 0, kNoLimit),
  Cost("parallel_tuple_cost", 0.1, 0, kNoLimit),
  Choice("plan_cache_mode", "auto", kPlanCacheMode),
  Cost("random_page_cost", 4, 0, kNoLimit),
  Cost("recursive_worktable_factor", 10, 0.001, 1000000),
  Cost("seq_page_cost", 1, 0, kNoLimit),
  Choice("synchronous_commit", "on", kSynchronousCommit),
  Size("temp_buffers", 1024, 100, 1073741823, kBlock),
  Size("vacuum_buffer_usage_limit", 2048, 0, 16777216),
  Delay("vacuum_cost_delay", 0, 0, 100),
  Count("vacuum_cost_limit", 200, 1, 10000),
  Count("vacuum_cost_page_dirty", 20, 0, 10000),
  Count("vacuum_cost_page_hit", 1, 0, 10000),
  Count("vacuum_cost_page_miss", 2, 0, 10000),
  Count("vacuum_failsafe_age", 1600000000, 0, 2100000000),
  Count("vacuum_freeze_min_age", 50000000, 0, 1000000000),
  Count("vacuum_freeze_table_age", 150000000, 0, 2000000000),
  Cost("vacuum_max_eager_freeze_failure_rate", 0.03, 0, 1),
  Count("vacuum_multixact_failsafe_age", 1600000000, 0, 2100000000),
  Count("vacuum_multixact_freeze_min_age", 5000000, 0, 1000000000),
  Count("vacuum_multixact_freeze_table_age", 150000000, 0, 2000000000),
  Switch("vacuum_truncate", true),
  Superuser(Choice("wal_compression", "off", kWalCompression, "pglz")),
  Superuser(Switch("wal_init_zero", true)),
  Superuser(Switch("wal_recycle", true)),
  Size("wal_skip_threshold", 2048, 0, kIntMax),
  Size("work_mem", 4096, 64, kIntMax),
};

std::string Written(const TuningSetting& setting, double value) {
  const bool whole =
    setting.type == LogicalTypeId::INTEGER || setting.step != 0;
  auto number =
    whole ? absl::StrFormat("%.0f", value) : absl::StrFormat("%g", value);
  return setting.units.empty()
           ? number
           : absl::StrCat(number, " ", setting.units[1].name);
}

void RequireInside(const TuningSetting& setting, double value) {
  if (!(setting.min <= value && value <= setting.max)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(Written(setting, value),
                            " is outside the valid range for parameter \"",
                            setting.name, "\" (", Written(setting, setting.min),
                            " .. ", Written(setting, setting.max), ")"));
  }
}

void TakeQuantity(const TuningSetting& setting, duckdb::Value& value) {
  const bool whole = setting.step != 0;
  auto number = ParseQuantity(setting.name, value.ToString(),
                              whole ? setting.step : 1, setting.units);
  if (whole) {
    number = std::rint(number / setting.step) * setting.step;
  }
  RequireInside(setting, number);
  value = duckdb::Value{FormatQuantity(number, setting.units)};
}

void TakeChoice(const TuningSetting& setting, duckdb::Value& value) {
  const auto text = value.ToString();
  bool on = absl::EqualsIgnoreCase(text, "yes");
  if (absl::c_linear_search(setting.values, "on") &&
      (on || absl::EqualsIgnoreCase(text, "no") ||
       duckdb::ParsePostgresBool(text, on))) {
    value = duckdb::Value{on ? setting.on : "off"};
    return;
  }
  RequireOneOf(setting.name, setting.values, value);
}

void TakeLocale(const TuningSetting& setting, const duckdb::Value& value) {
  const auto text = value.ToString();
  if (!absl::c_linear_search(setting.values, text)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value for parameter \"", setting.name,
                            "\": \"", text, "\""));
  }
}

void TakeTuningSetting(duckdb::SettingCallbackInfo& info,
                       duckdb::Value& value) {
  static const auto kFirst = duckdb::Settings::IndexOf(kTuningSettings[0].name);
  const auto& setting = kTuningSettings[info.option.index - kFirst];
  switch (setting.kind) {
    case Kind::Switch:
      return;
    case Kind::Number:
      return RequireInside(setting, value.GetValue<double>());
    case Kind::Quantity:
      return TakeQuantity(setting, value);
    case Kind::Choice:
      return TakeChoice(setting, value);
    case Kind::Locale:
      return TakeLocale(setting, value);
  }
  SDB_UNREACHABLE();
}

duckdb::Value InitialValue(const TuningSetting& setting) {
  switch (setting.kind) {
    case Kind::Switch:
      return duckdb::Value::BOOLEAN(setting.number != 0);
    case Kind::Number:
      return setting.type == LogicalTypeId::INTEGER
               ? duckdb::Value::INTEGER(static_cast<int32_t>(setting.number))
               : duckdb::Value::DOUBLE(setting.number);
    case Kind::Quantity:
      return duckdb::Value{FormatQuantity(setting.number, setting.units)};
    case Kind::Choice:
    case Kind::Locale:
      return duckdb::Value{setting.text};
  }
  SDB_UNREACHABLE();
}

}  // namespace

std::vector<duckdb::ConfigurationOption> TuningSettings() {
  std::vector<duckdb::ConfigurationOption> settings;
  settings.reserve(std::size(kTuningSettings));
  for (const auto& setting : kTuningSettings) {
    settings.push_back({
      .name = setting.name,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .type = setting.type,
      .scope = duckdb::SettingScopeTarget::LOCAL_DEFAULT,
      .access = {.context = setting.superuser
                              ? duckdb::SettingContext::SUPERUSER
                              : duckdb::SettingContext::USER},
      .refuses_null = true,
      .initial = {.value = InitialValue(setting)},
      .set_callback = TakeTuningSetting,
    });
  }
  return settings;
}

}  // namespace sdb
