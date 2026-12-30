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

#include "iresearch/runtime/settings.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_join.h>

#include <bit>

#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/heap.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {
namespace {

void CheckBlockSize(std::string_view name, const Value& input) {
  const auto bytes = UBigIntValue::Get(input);
  if (bytes == 0) {
    Settings::ThrowInvalid("Invalid option for ", name,
                           ": value must be positive");
  }
  if (!std::has_single_bit(bytes)) {
    Settings::ThrowInvalid("Invalid option for ", name,
                           ": block size must be a power of two, got ", bytes);
  }
}

}  // namespace

std::vector<ConfigurationOption> LibrarySettings() {
  return {
#include "iresearch/runtime/config_options.gen.inc"
  };
}

uint32_t Settings::IndexOf(std::string_view name) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  SDB_ASSERT(option, name);
  return option->index;
}

const StoredSetting& Settings::Find(const RuntimeConfig& config,
                                    uint32_t index) {
  return config.user_settings.Get(index);
}

const StoredSetting& Settings::Find(const ClientContext& context,
                                    uint32_t index) {
  if (auto* reads = context.ReadsOfPlan()) {
    reads->NoteSetting(index);
  }
  const auto* own = context.config.user_settings.Find(index);
  return own ? *own : Find(irs::Runtime::Get().Config(), index);
}

void Settings::ThrowInvalidValue(std::string_view name, std::string_view text,
                                 std::string_view hint) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid value for parameter \"", name, "\": \"", text, "\""),
    ERR_HINT(hint));
}

void Settings::ThrowNotOneOf(std::string_view name, std::string_view text,
                             std::span<const std::string_view> values) {
  ThrowInvalidValue(
    name, text,
    absl::StrCat("Available values: ",
                 absl::AsciiStrToLower(absl::StrJoin(values, ", ")), "."));
}

void AllocatorBackgroundThreadsSetting::OnSet(SettingCallbackInfo& info,
                                              Value& input) {
  if (!info.only_checks) {
    Heap::SetBackgroundThreads(BooleanValue::Get(input));
  }
}

uint64_t AllocatorFlushThresholdSetting::Number(std::string_view,
                                                const Value& value) {
  return StringUtil::ParseFormattedBytes(StringValue::Get(value));
}

void AsyncThreadsSetting::OnSet(SettingCallbackInfo&, Value& input) {
  if (BigIntValue::Get(input) < -1) {
    Settings::ThrowInvalid(
      "async_threads must be -1 (automatic), 0 or a positive number");
  }
}

void EnableExternalAccessSetting::OnSet(SettingCallbackInfo& info,
                                        Value& input) {
  if (!irs::Runtime::Find()) {
    return;
  }
  if (BooleanValue::Get(input)) {
    Settings::ThrowInvalid(
      "Cannot enable external access while the server is running");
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
    Settings::ThrowInvalid(
      "Invalid option for ", Name, ": block size must be between ",
      ExternalFileCache::MIN_BLOCK_SIZE, " and ",
      ExternalFileCache::MAX_BLOCK_SIZE, " bytes, got ", bytes);
  }
}

void ExternalThreadsSetting::OnSet(SettingCallbackInfo& info, Value& input) {
  irs::Runtime::SetThreads(info.config.options.maximum_threads,
                           UBigIntValue::Get(input));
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
    Settings::ThrowInvalid(
      "auto / constant cannot be used for force_compression");
  }
}

void WarningsAsErrorsSetting::OnSet(SettingCallbackInfo&, Value& input) {
  if (BooleanValue::Get(input) &&
      !irs::Runtime::Get().Logs().GetConfig().enabled) {
    Settings::ThrowInvalid(
      "Can not set 'warnings_as_errors=true'; no logger is available. To "
      "solve, run: 'SET enable_logging=true;'");
  }
}

}  // namespace duckdb
