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
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <bit>
#include <limits>
#include <system_error>
#include <utility>

#include "catalog/lookup.hpp"
#include "catalog/search_path.hpp"
#include "catalog/session.hpp"
#include "catalog/transaction.hpp"
#include "iresearch/common/enums/optimizer_type.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/heap.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/tree_renderer.hpp"
#include "iresearch/http/client.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "query/config.hpp"
#include "query/login_settings.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kNoProfilerOutput = "no_output";
constexpr std::string_view kSwapOfDisk = "90% of available disk space";

template<typename... Parts>
[[noreturn]] void ThrowInvalid(const Parts&... message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(message...));
}

Value Size(idx_t bytes) {
  return Value{StringUtil::BytesToHumanReadableString(bytes)};
}

idx_t ParseSize(const Value& input) {
  return RuntimeConfig::ParseMemoryLimit(StringValue::Get(input));
}

idx_t ParseSizeOrZero(const Value& input) {
  return StringValue::Get(input) == "0" ? 0 : ParseSize(input);
}

idx_t ParseSizeOrShare(const Value& input, absl::FunctionRef<idx_t()> whole) {
  const auto& text = StringValue::Get(input);
  std::string_view number = text;
  if (!absl::ConsumeSuffix(&number, "%")) {
    return ParseSize(input);
  }
  double percentage = 0;
  const auto* const end = number.data() + number.size();
  const auto parsed = fast_float::from_chars(number.data(), end, percentage);
  if (parsed.ec != std::errc{} || parsed.ptr != end ||
      !(percentage >= 0 && percentage <= 100)) {
    ThrowInvalid("Unable to parse valid percentage (input: ", text, ")");
  }
  const auto bytes = percentage * static_cast<double>(whole()) / 100;
  return bytes >= 0x1p64 ? std::numeric_limits<idx_t>::max()
                         : static_cast<idx_t>(bytes);
}

std::vector<std::string> SplitList(const Value& input) {
  std::vector<std::string> names;
  for (const auto part :
       absl::StrSplit(StringValue::Get(input), ',', absl::SkipWhitespace())) {
    names.emplace_back(absl::StripAsciiWhitespace(part));
  }
  return names;
}

Value TextList(std::span<const std::string> texts) {
  std::vector<Value> values{texts.begin(), texts.end()};
  return Value::LIST(LogicalType::VARCHAR, std::move(values));
}

LogManager& Logs() { return irs::Runtime::Get().Logs(); }

void RequireExternalAccess(const RuntimeConfig& config, std::string_view name) {
  if (!Settings::Get<EnableExternalAccessSetting>(config)) {
    ThrowInvalid("Cannot change ", name,
                 " when enable_external_access is disabled");
  }
}

void CheckProfilerFile(const std::string& location, std::string_view file_type,
                       std::string_view format, std::string_view remedy) {
  if (file_type != format && file_type != "txt") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Profiler file type (", location,
              ") must either have the same file extension as the profiling "
              "output type (",
              format, "), or be a '.txt' file. ", remedy, " first."));
  }
}

irs::containers::FlatHashMap<std::string, Value> RendererSettings(
  const Value& input) {
  irs::containers::FlatHashMap<std::string, Value> settings;
  for (const auto& entry : MapValue::GetChildren(input)) {
    const auto& pair = StructValue::GetChildren(entry);
    auto name = absl::AsciiStrToLower(StringValue::Get(pair[0]));
    if (pair[1].IsNull()) {
      ThrowInvalid("Renderer setting \"", name, "\" must not be NULL");
    }
    settings.insert_or_assign(std::move(name), pair[1]);
  }
  return settings;
}

idx_t PositiveThreads(const Value& input) {
  const auto threads = BigIntValue::Get(input);
  if (threads < 1) {
    ThrowInvalid("Must have at least 1 thread!");
  }
  return static_cast<idx_t>(threads);
}

void SetWorkers(idx_t total, idx_t external) {
  if (auto* runtime = irs::Runtime::Find()) {
    auto& scheduler = runtime->Scheduler();
    scheduler.SetThreads(total, external);
    scheduler.RelaunchThreads();
  }
}

void CheckBlockSize(std::string_view name, const Value& input) {
  const auto bytes = UBigIntValue::Get(input);
  if (bytes == 0) {
    ThrowInvalid("Invalid option for ", name, ": value must be positive");
  }
  if (!std::has_single_bit(bytes)) {
    ThrowInvalid("Invalid option for ", name,
                 ": block size must be a power of two, got ", bytes);
  }
}

void UsePath(ClientContext& context, sdb::catalog::SearchPathPtr path,
             SetScope scope) {
  auto& session = context.Session();
  session.ReturnAfterCommit(scope == SetScope::LOCAL);
  session.Use({.place = session.Place(), .path = std::move(path)});
}

}  // namespace

void AllocatorBackgroundThreadsSetting::OnSet(SettingCallbackInfo&,
                                              Value& input) {
  Heap::SetBackgroundThreads(BooleanValue::Get(input));
}

Value AllocatorBulkDeallocationFlushThresholdSetting::GetGlobal(
  const RuntimeConfig&) {
  return Size(BufferPool::Get().GetAllocatorBulkDeallocationFlushThreshold());
}

void AllocatorBulkDeallocationFlushThresholdSetting::SetGlobal(
  RuntimeConfig& config, const Value& input) {
  const auto bytes = ParseSize(input);
  config.options.allocator_bulk_deallocation_flush_threshold = bytes;
  BufferPool::Get().SetAllocatorBulkDeallocationFlushThreshold(bytes);
}

uint64_t AllocatorFlushThresholdSetting::Number(std::string_view,
                                                const Value& value) {
  return StringUtil::ParseFormattedBytes(StringValue::Get(value));
}

void AllowUnredactedSecretsSetting::OnSet(SettingCallbackInfo&, Value& input) {
  if (irs::Runtime::Find() && BooleanValue::Get(input)) {
    ThrowInvalid(
      "Cannot change allow_unredacted_secrets setting while the server is "
      "running");
  }
}

Value AllowedConfigsSetting::GetGlobal(const RuntimeConfig& config) {
  std::vector<std::string> names;
  names.reserve(config.options.allowed_configs.size());
  for (const auto index : config.options.allowed_configs) {
    names.emplace_back(RuntimeConfig::GetOptions()[index].name);
  }
  absl::c_sort(names);
  return TextList(names);
}

void AllowedConfigsSetting::SetGlobal(RuntimeConfig& config,
                                      const Value& input) {
  irs::containers::FlatHashSet<uint32_t> allowed;
  for (const auto& child : ListValue::GetChildren(input)) {
    const auto name = child.ToString();
    if (name.empty()) {
      ThrowInvalid("Cannot provide an empty string for allowed_configs");
    }
    const auto* option = RuntimeConfig::GetOptionByName(name);
    if (!option) {
      ThrowInvalid("Unknown configuration option \"", name,
                   "\" in allowed_configs");
    }
    if (option->name == Name ||
        option->name == LockConfigurationSetting::Name) {
      ThrowInvalid("Cannot include \"", name, "\" in allowed_configs");
    }
    allowed.insert(option->index);
  }
  config.options.allowed_configs = std::move(allowed);
}

Value AllowedDirectoriesSetting::GetGlobal(const RuntimeConfig& config) {
  return TextList(config.GetAllowedDirectories());
}

void AllowedDirectoriesSetting::SetGlobal(RuntimeConfig& config,
                                          const Value& input) {
  RequireExternalAccess(config, Name);
  config.SetAllowedDirectories(ListValue::GetChildren(input));
}

Value AllowedPathsSetting::GetGlobal(const RuntimeConfig& config) {
  return TextList(config.GetAllowedPaths());
}

void AllowedPathsSetting::SetGlobal(RuntimeConfig& config, const Value& input) {
  RequireExternalAccess(config, Name);
  config.SetAllowedPaths(ListValue::GetChildren(input));
}

void AsyncThreadsSetting::OnSet(SettingCallbackInfo& info, Value& input) {
  const auto threads = BigIntValue::Get(input);
  if (threads < -1) {
    ThrowInvalid(
      "async_threads must be -1 (automatic), 0 or a positive number");
  }
  if (info.scope == SetScope::GLOBAL && irs::Runtime::Find()) {
    irs::http::SetPoolCapacity(info.config.GetHTTPPoolCapacity(threads));
  }
}

Value BlockAllocatorMemorySetting::GetGlobal(const RuntimeConfig&) {
  return Size(BlockAllocator::Get().GetPhysicalMemorySize());
}

void BlockAllocatorMemorySetting::SetGlobal(RuntimeConfig& config,
                                            const Value& input) {
  const bool started = irs::Runtime::Find();
  const auto bytes = ParseSizeOrShare(input, [&] {
    const auto maximum = config.options.maximum_memory;
    return started || maximum == DConstants::INVALID_INDEX
             ? BufferPool::Get().GetMaxMemory()
             : maximum;
  });
  if (started) {
    BlockAllocator::Get().Resize(bytes);
  }
  config.options.block_allocator_size = bytes;
}

Value DebugVerificationModeSetting::GetGlobal(const RuntimeConfig& config) {
  return Value{magic_enum::enum_name(config.options.global_verification_mode)};
}

void DebugVerificationModeSetting::SetGlobal(RuntimeConfig& config,
                                             const Value& input) {
  config.options.global_verification_mode =
    SettingEnum<DebugVerificationMode>(Name, StringValue::Get(input));
}

void DefaultBlockSizeSetting::OnSet(SettingCallbackInfo&, Value& input) {
  Storage::VerifyBlockAllocSize(UBigIntValue::Get(input));
}

void DefaultCollationSetting::OnSet(SettingCallbackInfo& info, Value& input) {
  if (info.context) {
    ExpressionBinder::TestCollation(*info.context, StringValue::Get(input));
  }
}

void DefaultNullOrderSetting::OnSet(SettingCallbackInfo&, Value& input) {
  static constexpr EnumAlias<DefaultOrderByNullType> kSpellings[] = {
    {"nulls first", DefaultOrderByNullType::NULLS_FIRST},
    {"null first", DefaultOrderByNullType::NULLS_FIRST},
    {"first", DefaultOrderByNullType::NULLS_FIRST},
    {"nulls last", DefaultOrderByNullType::NULLS_LAST},
    {"null last", DefaultOrderByNullType::NULLS_LAST},
    {"last", DefaultOrderByNullType::NULLS_LAST},
    {"sqlite", DefaultOrderByNullType::NULLS_FIRST_ON_ASC_LAST_ON_DESC},
    {"mysql", DefaultOrderByNullType::NULLS_FIRST_ON_ASC_LAST_ON_DESC},
    {"postgres", DefaultOrderByNullType::NULLS_LAST_ON_ASC_FIRST_ON_DESC},
  };
  const auto& text = StringValue::Get(input);
  const auto spelled = absl::c_find_if(kSpellings, [&](const auto& spelling) {
    return absl::EqualsIgnoreCase(spelling.name, text);
  });
  const auto order = spelled != std::end(kSpellings)
                       ? spelled->value
                       : magic_enum::enum_cast<DefaultOrderByNullType>(
                           text, magic_enum::case_insensitive);
  if (!order) {
    ThrowInvalid(
      "Unrecognized parameter for option NULL_ORDER \"",
      absl::AsciiStrToLower(text),
      "\", expected either NULLS FIRST, NULLS LAST, SQLite, MySQL or "
      "Postgres");
  }
  input = Value{magic_enum::enum_name(*order)};
}

void DefaultOrderSetting::OnSet(SettingCallbackInfo&, Value& input) {
  const auto& text = StringValue::Get(input);
  const bool ascending = absl::EqualsIgnoreCase(text, "asc") ||
                         absl::EqualsIgnoreCase(text, "ascending");
  if (!ascending && !absl::EqualsIgnoreCase(text, "desc") &&
      !absl::EqualsIgnoreCase(text, "descending")) {
    ThrowInvalid("Unrecognized parameter for option DEFAULT_ORDER \"",
                 absl::AsciiStrToLower(text), "\". Expected ASC or DESC.");
  }
  input = Value{ascending ? "ASC" : "DESC"};
}

void DefaultTransactionIsolationSetting::OnSet(SettingCallbackInfo&,
                                               Value& input) {
  ClientContext::SupportedIsolation(
    SettingEnum<TransactionIsolationLevel>(Name, StringValue::Get(input)));
}

Value DisabledCompressionMethodsSetting::GetGlobal(
  const RuntimeConfig& config) {
  return Value{absl::StrJoin(config.GetDisabledCompressionMethods(), ",",
                             [](std::string* out, CompressionType type) {
                               absl::StrAppend(out,
                                               CompressionTypeToString(type));
                             })};
}

void DisabledCompressionMethodsSetting::SetGlobal(RuntimeConfig& config,
                                                  const Value& input) {
  std::vector<CompressionType> disabled;
  for (const auto& name : SplitList(input)) {
    if (absl::EqualsIgnoreCase(name, "none")) {
      disabled.clear();
      break;
    }
    const auto type = SettingEnum<CompressionType>(Name, name);
    switch (type) {
      case CompressionType::COMPRESSION_AUTO:
      case CompressionType::COMPRESSION_CONSTANT:
      case CompressionType::COMPRESSION_EMPTY:
      case CompressionType::COMPRESSION_UNCOMPRESSED:
      case CompressionType::ENUM_SIZE:
        ThrowInvalid("Compression method ", absl::AsciiStrToLower(name),
                     " cannot be disabled");
      default:
        disabled.push_back(type);
    }
  }
  config.SetDisabledCompressionMethods(std::move(disabled));
}

Value DisabledLogTypes::GetGlobal(const RuntimeConfig&) {
  return Value{absl::StrJoin(Logs().GetConfig().disabled_log_types, ",")};
}

void DisabledLogTypes::SetGlobal(RuntimeConfig&, const Value& input) {
  Logs().SetDisabledLogTypes(SplitList(input));
}

uint64_t DisabledOptimizersSetting::Number(std::string_view,
                                           const Value& value) {
  static_assert(magic_enum::enum_values<OptimizerType>().back() <
                OptimizerType{64});
  uint64_t disabled = 0;
  for (const auto& name : SplitList(value)) {
    const auto type = OptimizerTypeFromString(absl::AsciiStrToLower(name));
    disabled |= uint64_t{1} << std::to_underlying(type);
  }
  return disabled;
}

void DisabledOptimizersSetting::OnSet(SettingCallbackInfo&, Value& input) {
  std::vector<std::string_view> names;
  for (auto disabled = Number(Name, input); disabled != 0;
       disabled &= disabled - 1) {
    names.push_back(OptimizerTypeToString(
      static_cast<OptimizerType>(std::countr_zero(disabled))));
  }
  input = Value{absl::StrJoin(names, ",")};
}

void EnableExternalAccessSetting::OnSet(SettingCallbackInfo& info,
                                        Value& input) {
  if (!irs::Runtime::Find()) {
    return;
  }
  if (BooleanValue::Get(input)) {
    ThrowInvalid("Cannot enable external access while the server is running");
  }
  const auto& options = info.config.options;
  if (options.use_temporary_directory && !options.temporary_directory.empty()) {
    info.config.AddAllowedDirectory(options.temporary_directory);
  }
}

void EnableExternalFileCacheSetting::OnSet(SettingCallbackInfo&, Value& input) {
  if (auto* runtime = irs::Runtime::Find()) {
    runtime->FileCache().SetEnabled(BooleanValue::Get(input));
  }
}

Value EnableLogging::GetGlobal(const RuntimeConfig&) {
  return Value::BOOLEAN(Logs().GetConfig().enabled);
}

void EnableLogging::SetGlobal(RuntimeConfig&, const Value& input) {
  Logs().SetEnableLogging(BooleanValue::Get(input));
}

Value EnableProfilingSetting::GetLocal(const ClientContext& context) {
  return context.config.enable_profiler
           ? Value{context.config.profiler_print_format}
           : Value{LogicalType::VARCHAR};
}

void EnableProfilingSetting::OnSet(SettingCallbackInfo& info, Value& input) {
  if (info.is_reset || input.IsNull()) {
    return;
  }
  auto& context = *info.context;
  auto format = absl::AsciiStrToLower(StringValue::Get(input));
  QueryProfiler::Get(context).CreateProfiler(format);
  const auto& location = context.config.profiler_save_location;
  if (format != kNoProfilerOutput && !location.empty()) {
    CheckProfilerFile(
      location, FileSystem::GetFileSystem(context).ExtractExtension(location),
      format,
      absl::StrCat("Set 'profiling_output' to a '", format,
                   "' file or run \"RESET profiling_output\""));
  }
  input = Value{std::move(format)};
}

void EnableProfilingSetting::SetLocal(ClientContext& context,
                                      const Value& input, SetScope) {
  auto& config = context.config;
  config.enable_profiler = !input.IsNull();
  if (config.enable_profiler) {
    config.profiler_print_format = StringValue::Get(input);
  }
}

void EnableProfilingSetting::ResetLocal(ClientContext& context, SetScope) {
  context.config.enable_profiler = ClientConfig{}.enable_profiler;
  context.config.profiler_print_format = ClientConfig{}.profiler_print_format;
}

Value EnableProgressBarSetting::GetLocal(const ClientContext& context) {
  return Value::BOOLEAN(context.config.enable_progress_bar);
}

void EnableProgressBarSetting::SetLocal(ClientContext& context,
                                        const Value& input, SetScope) {
  context.config.enable_progress_bar = BooleanValue::Get(input);
}

Value EnableProgressBarPrintSetting::GetLocal(const ClientContext& context) {
  return Value::BOOLEAN(context.config.print_progress_bar);
}

void EnableProgressBarPrintSetting::SetLocal(ClientContext& context,
                                             const Value& input, SetScope) {
  context.config.print_progress_bar = BooleanValue::Get(input);
}

Value EnabledLogTypes::GetGlobal(const RuntimeConfig&) {
  return Value{absl::StrJoin(Logs().GetConfig().enabled_log_types, ",")};
}

void EnabledLogTypes::SetGlobal(RuntimeConfig&, const Value& input) {
  Logs().SetEnabledLogTypes(SplitList(input));
}

void ExternalFileCacheLocalMaxBlockSizeSetting::OnSet(SettingCallbackInfo&,
                                                      Value& input) {
  CheckBlockSize(Name, input);
}

void ExternalFileCacheRemoteMaxBlockSizeSetting::OnSet(SettingCallbackInfo&,
                                                       Value& input) {
  CheckBlockSize(Name, input);
}

void ExternalFileCacheRemoteMinBlockSizeSetting::OnSet(SettingCallbackInfo&,
                                                       Value& input) {
  CheckBlockSize(Name, input);
  const auto bytes = UBigIntValue::Get(input);
  if (bytes < ExternalFileCache::MIN_BLOCK_SIZE ||
      bytes > ExternalFileCache::MAX_BLOCK_SIZE) {
    ThrowInvalid("Invalid option for ", Name, ": block size must be between ",
                 ExternalFileCache::MIN_BLOCK_SIZE, " and ",
                 ExternalFileCache::MAX_BLOCK_SIZE, " bytes, got ", bytes);
  }
}

Value ExternalFileCacheMinMemorySetting::GetGlobal(const RuntimeConfig&) {
  return Size(BufferPool::Get().GetExternalFileCacheMinMemory());
}

void ExternalFileCacheMinMemorySetting::SetGlobal(RuntimeConfig& config,
                                                  const Value& input) {
  const auto bytes = ParseSizeOrZero(input);
  config.options.external_file_cache_min_memory = bytes;
  BufferPool::Get().SetExternalFileCacheMinMemory(bytes);
}

void ExternalFileCacheMinMemorySetting::ResetGlobal(RuntimeConfig& config) {
  config.options.external_file_cache_min_memory = DConstants::INVALID_INDEX;
  BufferPool::Get().SetExternalFileCacheMinMemory(DConstants::INVALID_INDEX);
}

Value ExternalFileCacheSpillSizeSetting::GetGlobal(
  const RuntimeConfig& config) {
  if (const auto bytes = config.options.external_file_cache_spill_size;
      bytes != DConstants::INVALID_INDEX) {
    return Size(bytes);
  }
  const auto swap = irs::Runtime::Get().Buffers().GetMaxSwap();
  return swap.IsValid() ? Size(swap.GetIndex())
                        : Value{MaxTempDirectorySizeSetting::Name};
}

void ExternalFileCacheSpillSizeSetting::SetGlobal(RuntimeConfig& config,
                                                  const Value& input) {
  config.options.external_file_cache_spill_size =
    StringValue::Get(input) == MaxTempDirectorySizeSetting::Name
      ? DConstants::INVALID_INDEX
      : ParseSizeOrZero(input);
}

void ExternalThreadsSetting::OnSet(SettingCallbackInfo& info, Value& input) {
  SetWorkers(info.config.options.maximum_threads, UBigIntValue::Get(input));
}

void ForceCompressionSetting::OnSet(SettingCallbackInfo&, Value& input) {
  const auto& text = StringValue::Get(input);
  if (absl::EqualsIgnoreCase(text, "none") ||
      absl::EqualsIgnoreCase(text, "auto")) {
    input = Value{"auto"};
    return;
  }
  const auto type = SettingEnum<CompressionType>(Name, text);
  if (type == CompressionType::COMPRESSION_CONSTANT ||
      type == CompressionType::COMPRESSION_EMPTY) {
    ThrowInvalid("auto / constant cannot be used for force_compression");
  }
}

void HomeDirectorySetting::OnSet(SettingCallbackInfo& info, Value& input) {
  auto& files = info.context ? FileSystem::GetFileSystem(*info.context)
                             : *info.config.file_system;
  if (files.IsRemoteFile(StringValue::Get(input))) {
    ThrowInvalid("Cannot set the home directory to a remote path");
  }
}

Value HTTPClientPoolCapacitySetting::GetGlobal(const RuntimeConfig&) {
  return Value::BIGINT(static_cast<int64_t>(irs::http::PoolCapacity()));
}

void HTTPClientPoolCapacitySetting::SetGlobal(RuntimeConfig& config,
                                              const Value& input) {
  const auto capacity = BigIntValue::Get(input);
  if (capacity <= 0) {
    ThrowInvalid(
      "http_client_pool_capacity must be a positive integer, RESET it to "
      "return to the automatic value");
  }
  config.options.http_client_pool_capacity = static_cast<idx_t>(capacity);
  irs::http::SetPoolCapacity(static_cast<size_t>(capacity));
}

void HTTPClientPoolCapacitySetting::ResetGlobal(RuntimeConfig& config) {
  config.options.http_client_pool_capacity = DConstants::INVALID_INDEX;
  irs::http::SetPoolCapacity(
    config.GetHTTPPoolCapacity(Settings::Get<AsyncThreadsSetting>(config)));
}

Value HTTPProxySetting::GetDefault() {
  return Value{FileSystem::GetEnvVariable("HTTP_PROXY")};
}

Value LoggingLevel::GetGlobal(const RuntimeConfig&) {
  return Value{magic_enum::enum_name(Logs().GetConfig().level)};
}

void LoggingLevel::SetGlobal(RuntimeConfig&, const Value& input) {
  Logs().SetLogLevel(SettingEnum<LogLevel>(Name, StringValue::Get(input)));
}

Value LoggingMode::GetGlobal(const RuntimeConfig&) {
  return Value{magic_enum::enum_name(Logs().GetConfig().mode)};
}

void LoggingMode::SetGlobal(RuntimeConfig&, const Value& input) {
  Logs().SetLogMode(SettingEnum<LogMode>(Name, StringValue::Get(input)));
}

Value LoggingStorage::GetGlobal(const RuntimeConfig&) {
  return Value{Logs().GetConfig().storage};
}

void LoggingStorage::SetGlobal(RuntimeConfig&, const Value& input) {
  Logs().SetLogStorage(StringValue::Get(input));
}

Value MemoryLimitSetting::GetGlobal(const RuntimeConfig&) {
  return Size(BufferPool::Get().GetMaxMemory());
}

void MemoryLimitSetting::SetGlobal(RuntimeConfig& config, const Value& input) {
  const auto bytes =
    ParseSizeOrShare(input, &RuntimeConfig::GetSystemAvailableMemory);
  if (auto* runtime = irs::Runtime::Find()) {
    runtime->Buffers().SetMemoryLimit(bytes);
  }
  config.options.maximum_memory = bytes;
}

Value MemoryLimitSetting::GetLocal(const ClientContext& context) {
  const auto limit = context.memory->budget.Limit();
  return limit == SharedBudget::kUnlimited ? Value{LogicalType::VARCHAR}
                                           : Size(limit);
}

void MemoryLimitSetting::SetLocal(ClientContext& context, const Value& input,
                                  SetScope) {
  constexpr idx_t kMinimum = 64 * 1024;
  const auto bytes =
    ParseSizeOrShare(input, &RuntimeConfig::GetSystemAvailableMemory);
  if (bytes < kMinimum) {
    ThrowInvalid(StringUtil::BytesToHumanReadableString(bytes),
                 " is outside the valid range for parameter \"memory_limit\" "
                 "of a session: it must be at least ",
                 StringUtil::BytesToHumanReadableString(kMinimum));
  }
  context.memory->budget.SetLimit(bytes);
}

void MemoryLimitSetting::ResetLocal(ClientContext& context, SetScope) {
  context.memory->budget.SetLimit(SharedBudget::kUnlimited);
}

Value MaxStreamingBufferSizeSetting::GetLocal(const ClientContext& context) {
  return Size(context.config.max_streaming_buffer_size);
}

void MaxStreamingBufferSizeSetting::SetLocal(ClientContext& context,
                                             const Value& input, SetScope) {
  context.config.max_streaming_buffer_size = ParseSize(input);
}

Value MaxTempDirectorySizeSetting::GetGlobal(const RuntimeConfig& config) {
  if (const auto bytes = config.options.maximum_swap_space;
      bytes != DConstants::INVALID_INDEX) {
    return Size(bytes);
  }
  const auto swap = irs::Runtime::Get().Buffers().GetMaxSwap();
  return swap.IsValid() ? Size(swap.GetIndex()) : Value{kSwapOfDisk};
}

void MaxTempDirectorySizeSetting::SetGlobal(RuntimeConfig& config,
                                            const Value& input) {
  const auto bytes =
    StringValue::Get(input) == kSwapOfDisk
      ? optional_idx{}
      : optional_idx{std::min(ParseSize(input), DConstants::INVALID_INDEX - 1)};
  if (auto* runtime = irs::Runtime::Find()) {
    runtime->Buffers().SetSwapLimit(bytes);
  }
  config.options.maximum_swap_space =
    bytes.IsValid() ? bytes.GetIndex() : DConstants::INVALID_INDEX;
}

Value OperatorMemoryLimitSetting::GetLocal(const ClientContext& context) {
  const auto& limit = context.config.operator_memory_limit;
  return limit.IsValid() ? Size(limit.GetIndex()) : Value{LogicalType::VARCHAR};
}

void OperatorMemoryLimitSetting::SetLocal(ClientContext& context,
                                          const Value& input, SetScope) {
  const auto limit =
    input.IsNull() ? DConstants::INVALID_INDEX : ParseSize(input);
  context.config.operator_memory_limit =
    limit == DConstants::INVALID_INDEX ? optional_idx{} : optional_idx{limit};
}

void OrderedAggregateThresholdSetting::OnSet(SettingCallbackInfo&,
                                             Value& input) {
  if (UBigIntValue::Get(input) == 0) {
    ThrowInvalid(
      "Invalid option for PRAGMA ordered_aggregate_threshold, value must be "
      "positive");
  }
}

void PerfectHtThresholdSetting::OnSet(SettingCallbackInfo&, Value& input) {
  if (UBigIntValue::Get(input) > 32) {
    ThrowInvalid(
      "Perfect HT threshold out of range: should be within range 0 - 32");
  }
}

Value ProfilingCoverageSetting::GetLocal(const ClientContext& context) {
  return Value{magic_enum::enum_name(context.config.profiling_coverage)};
}

void ProfilingCoverageSetting::SetLocal(ClientContext& context,
                                        const Value& input, SetScope) {
  context.config.profiling_coverage =
    SettingEnum<ProfilingCoverage>(Name, StringValue::Get(input));
}

Value ProfilingOutputSetting::GetLocal(const ClientContext& context) {
  return Value{context.config.profiler_save_location};
}

void ProfilingOutputSetting::OnSet(SettingCallbackInfo& info, Value& input) {
  auto& context = *info.context;
  const auto& location = StringValue::Get(input);
  const auto& format = context.config.profiler_print_format;
  if (info.is_reset || location.empty() || format == kNoProfilerOutput) {
    return;
  }
  const auto type =
    FileSystem::GetFileSystem(context).ExtractExtension(location);
  if (type != "txt") {
    try {
      QueryProfiler::Get(context).CreateProfiler(type);
    } catch (const std::exception&) {
      ThrowInvalid("Invalid output file type: ", type);
    }
  }
  CheckProfilerFile(location, type, format,
                    absl::StrCat("Set \"enable_profiling = '", type, "'\""));
}

void ProfilingOutputSetting::SetLocal(ClientContext& context,
                                      const Value& input, SetScope) {
  context.config.profiler_save_location = StringValue::Get(input);
}

Value ProfilingRendererSettingsSetting::GetLocal(const ClientContext& context) {
  const auto& settings = context.config.profiling_renderer_settings;
  std::vector<Value> names;
  names.reserve(settings.size());
  for (const auto& [name, value] : settings) {
    names.emplace_back(name);
  }
  absl::c_sort(names, [](const Value& a, const Value& b) {
    return StringValue::Get(a) < StringValue::Get(b);
  });
  std::vector<Value> values;
  values.reserve(names.size());
  for (const auto& name : names) {
    values.push_back(
      settings.at(StringValue::Get(name)).DefaultCastAs(LogicalType::VARCHAR));
  }
  return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR,
                    std::move(names), std::move(values));
}

void ProfilingRendererSettingsSetting::OnSet(SettingCallbackInfo& info,
                                             Value& input) {
  if (info.is_reset) {
    return;
  }
  const auto settings = RendererSettings(input);
  if (info.only_checks) {
    return;
  }
  if (const auto renderer = QueryProfiler::Get(*info.context).GetRenderer()) {
    renderer->Configure(settings);
  }
}

void ProfilingRendererSettingsSetting::SetLocal(ClientContext& context,
                                                const Value& input, SetScope) {
  context.config.profiling_renderer_settings = RendererSettings(input);
}

Value ProgressBarTimeSetting::GetLocal(const ClientContext& context) {
  return Value::BIGINT(context.config.wait_time);
}

void ProgressBarTimeSetting::OnSet(SettingCallbackInfo& info, Value& input) {
  if (info.is_reset) {
    Settings::Reset(*info.context, EnableProgressBarSetting::Name, info.scope);
    return;
  }
  if (BigIntValue::Get(input) < 0) {
    ThrowInvalid("progress_bar_time must not be negative");
  }
  if (info.only_checks) {
    return;
  }
  Settings::Change(*info.context, EnableProgressBarSetting::Name, info.scope,
                   Value::BOOLEAN(true));
}

void ProgressBarTimeSetting::SetLocal(ClientContext& context,
                                      const Value& input, SetScope) {
  context.config.wait_time = input.GetValue<int32_t>();
}

void ReadAheadDepthSetting::OnSet(SettingCallbackInfo&, Value& input) {
  if (BigIntValue::Get(input) < -1) {
    ThrowInvalid(
      "read_ahead_depth must be -1 (automatic), 0 (disabled) or a positive "
      "number");
  }
}

Value SchemaSetting::GetLocal(const ClientContext& context) {
  const auto schemas =
    sdb::catalog::SessionLookup(const_cast<ClientContext&>(context))
      .SchemasOnPath(false);
  return Value{schemas.empty() ? std::string{} : schemas.front().name};
}

void SchemaSetting::SetLocal(ClientContext& context, const Value& input,
                             SetScope scope) {
  const auto& text = StringValue::Get(input);
  auto path = sdb::catalog::ParseSearchPath(text);
  if (path.entries.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"", Name, "\": \"", text, "\""),
      ERR_DETAIL("One schema is expected."),
      ERR_HINT("search_path takes several."));
  }
  UsePath(context,
          std::make_shared<const sdb::catalog::SearchPath>(std::move(path)),
          scope);
}

void SchemaSetting::ResetLocal(ClientContext& context, SetScope scope) {
  SearchPathSetting::ResetLocal(context, scope);
}

Value SearchPathSetting::GetLocal(const ClientContext& context) {
  return Value{sdb::catalog::ToString(*context.Session().Path())};
}

void SearchPathSetting::SetLocal(ClientContext& context, const Value& input,
                                 SetScope scope) {
  UsePath(context,
          std::make_shared<const sdb::catalog::SearchPath>(
            sdb::catalog::ParseSearchPath(StringValue::Get(input))),
          scope);
}

void SearchPathSetting::ResetLocal(ClientContext& context, SetScope scope) {
  UsePath(context, sdb::PathAt(context, context.Session().Place()), scope);
}

Value StandardVectorSizeSetting::GetDefault() {
  return Value::UBIGINT(STANDARD_VECTOR_SIZE);
}

Value StatementTimeoutSetting::ToStored(const Value& shown) {
  return Value::BIGINT(
    sdb::ParseDurationMillis(Name, StringValue::Get(shown), 1));
}

Value StatementTimeoutSetting::ToShown(const Value& stored) {
  return Value{sdb::FormatDuration(BigIntValue::Get(stored))};
}

Value TempDirectorySetting::GetGlobal(const RuntimeConfig& config) {
  return Value{config.options.temporary_directory};
}

void TempDirectorySetting::SetGlobal(RuntimeConfig& config,
                                     const Value& input) {
  if (!Settings::Get<EnableExternalAccessSetting>(config)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("Modifying the temp_directory has been disabled by "
                            "configuration"));
  }
  auto directory = input.IsNull() ? std::string{} : StringValue::Get(input);
  if (auto* runtime = irs::Runtime::Find()) {
    runtime->Buffers().SetTemporaryDirectory(directory);
  }
  config.options.use_temporary_directory = !directory.empty();
  config.options.temporary_directory = std::move(directory);
}

Value ThreadsSetting::GetGlobal(const RuntimeConfig& config) {
  return Value::BIGINT(static_cast<int64_t>(config.options.maximum_threads));
}

void ThreadsSetting::SetGlobal(RuntimeConfig& config, const Value& input) {
  const auto threads = PositiveThreads(input);
  SetWorkers(threads, Settings::Get<ExternalThreadsSetting>(config));
  config.options.maximum_threads = threads;
}

Value ThreadsSetting::GetLocal(const ClientContext& context) {
  const auto& threads = context.config.threads;
  return threads.IsValid()
           ? Value::BIGINT(static_cast<int64_t>(threads.GetIndex()))
           : Value{LogicalType::BIGINT};
}

void ThreadsSetting::SetLocal(ClientContext& context, const Value& input,
                              SetScope) {
  context.config.threads = PositiveThreads(input);
}

void ThreadsSetting::ResetLocal(ClientContext& context, SetScope) {
  context.config.threads.SetInvalid();
}

Value TrackedMetricsSetting::GetLocal(const ClientContext& context) {
  return TextList(context.config.tracked_metrics);
}

void TrackedMetricsSetting::SetLocal(ClientContext& context, const Value& input,
                                     SetScope) {
  std::vector<std::string> patterns;
  for (const auto& pattern : ListValue::GetChildren(input)) {
    patterns.push_back(pattern.ToString());
  }
  context.config.tracked_metrics = std::move(patterns);
}

Value TransactionDeferrableSetting::GetLocal(const ClientContext& context) {
  return Value::BOOLEAN(
    context.Session().HasTransaction()
      ? context.Transaction().Deferrable()
      : Settings::Get<DefaultTransactionDeferrableSetting>(context));
}

void TransactionDeferrableSetting::SetLocal(ClientContext& context,
                                            const Value& input, SetScope) {
  if (context.Session().InTransactionBlock()) {
    context.SetDeferrable(BooleanValue::Get(input));
  }
}

void TransactionDeferrableSetting::ResetLocal(ClientContext&, SetScope) {
  ThrowInvalid("parameter \"transaction_deferrable\" cannot be reset");
}

Value TransactionIsolationSetting::GetLocal(const ClientContext& context) {
  const auto level = [&] {
    if (!context.Session().HasTransaction()) {
      return Settings::Get<DefaultTransactionIsolationSetting>(context);
    }
    switch (context.Transaction().GetIsolation()) {
      case sdb::catalog::Isolation::ReadUncommitted:
        return TransactionIsolationLevel::READ_UNCOMMITTED;
      case sdb::catalog::Isolation::ReadCommitted:
        return TransactionIsolationLevel::READ_COMMITTED;
      case sdb::catalog::Isolation::RepeatableRead:
        return TransactionIsolationLevel::REPEATABLE_READ;
    }
  }();
  return Value{magic_enum::enum_name(level)};
}

void TransactionIsolationSetting::SetLocal(ClientContext& context,
                                           const Value& input, SetScope) {
  const auto level =
    SettingEnum<TransactionIsolationLevel>(Name, StringValue::Get(input));
  if (context.Session().InTransactionBlock()) {
    context.SetIsolation(ClientContext::SupportedIsolation(level));
  }
}

void TransactionIsolationSetting::ResetLocal(ClientContext&, SetScope) {
  ThrowInvalid("parameter \"transaction_isolation\" cannot be reset");
}

Value TransactionReadOnlySetting::GetLocal(const ClientContext& context) {
  return Value::BOOLEAN(
    context.Session().HasTransaction()
      ? context.Transaction().ReadOnly()
      : Settings::Get<DefaultTransactionReadOnlySetting>(context));
}

void TransactionReadOnlySetting::SetLocal(ClientContext& context,
                                          const Value& input, SetScope) {
  if (context.Session().InTransactionBlock()) {
    context.SetReadOnly(BooleanValue::Get(input));
  }
}

void TransactionReadOnlySetting::ResetLocal(ClientContext&, SetScope) {
  ThrowInvalid("parameter \"transaction_read_only\" cannot be reset");
}

void WarningsAsErrorsSetting::OnSet(SettingCallbackInfo&, Value& input) {
  if (BooleanValue::Get(input) && !Logs().GetConfig().enabled) {
    ThrowInvalid(
      "Can not set 'warnings_as_errors=true'; no logger is available. To "
      "solve, run: 'SET enable_logging=true;'");
  }
}

}  // namespace duckdb
