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

#include "iresearch/runtime/config.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <optional>
#include <system_error>
#include <utility>

#include "iresearch/io/files/path.hpp"
#include "iresearch/io/files/virtual_file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/remote_parent_folder.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/build_info.hpp"
#include "iresearch/utils/system/cgroup.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"

namespace duckdb {
namespace {

constexpr size_t kLongestName = 64;

std::string AsDirectory(std::string path) {
  if (!path.ends_with('/')) {
    path.push_back('/');
  }
  return path;
}

std::vector<ConfigurationOption> Numbered(
  std::vector<ConfigurationOption> settings) {
  uint32_t index = 0;
  for (auto& setting : settings) {
    SDB_ASSERT(setting.name.size() <= kLongestName);
    setting.index = index++;
    auto& [value, number] = setting.initial;
    if (value.IsNull()) {
      value = Value{setting.type};
      continue;
    }
    value = value.DefaultCastAs(setting.type);
    number = setting.number ? setting.number(setting.name, value) : 0;
    setting.refuses_null |= setting.IsGeneric();
  }
  return settings;
}

irs::containers::FlatHashMap<std::string, const ConfigurationOption*> NamesOf(
  std::span<const ConfigurationOption> settings) {
  irs::containers::FlatHashMap<std::string, const ConfigurationOption*> names;
  names.reserve(settings.size());
  for (const auto& setting : settings) {
    names.try_emplace(absl::AsciiStrToLower(setting.name), &setting);
  }
  return names;
}

idx_t MachineMemory() {
  const auto memory = FileSystem::GetAvailableMemory();
  return memory.IsValid() ? memory.GetIndex() : DConstants::INVALID_INDEX;
}

}  // namespace

RuntimeConfig::RuntimeConfig(std::vector<ConfigurationOption> settings,
                             void (*configure)(RuntimeConfig&))
  : _settings{Numbered(std::move(settings))},
    _setting_names{NamesOf(_settings)},
    file_system{std::make_unique<VirtualFileSystem>(FileSystem::CreateLocal())},
    user_settings{_settings} {
  if (configure) {
    configure(*this);
  }
  if (options.temporary_directory.empty() && options.use_temporary_directory) {
    options.temporary_directory = RuntimeOptions::kTemporaryDirectory;
  }
  if (options.maximum_threads == DConstants::INVALID_INDEX) {
    options.maximum_threads =
      std::min<idx_t>(irs::CountLogicalCores(), TaskScheduler::MAX_WORKERS);
  }
}

RuntimeConfig& RuntimeConfig::GetConfig(const ClientContext&) {
  return irs::Runtime::Get().Config();
}

std::span<const ConfigurationOption> RuntimeConfig::GetOptions() {
  return irs::Runtime::Get().Config()._settings;
}

std::vector<Identifier> RuntimeConfig::GetOptionNames() {
  const auto options = GetOptions();
  std::vector<Identifier> names;
  names.reserve(options.size());
  for (const auto& option : options) {
    names.emplace_back(option.name);
  }
  absl::c_sort(names, CaseInsensitiveStringCompare{});
  return names;
}

const ConfigurationOption* RuntimeConfig::GetOptionByName(
  std::string_view name) {
  std::array<char, kLongestName> folded;
  if (name.size() > folded.size()) {
    return nullptr;
  }
  absl::c_transform(name, folded.begin(),
                    [](unsigned char c) { return absl::ascii_tolower(c); });
  const auto& names = irs::Runtime::Get().Config()._setting_names;
  const auto found = names.find(std::string_view{folded.data(), name.size()});
  return found == names.end() ? nullptr : found->second;
}

void RuntimeConfig::SetOption(const ConfigurationOption& option,
                              const Value& value, ClientContext* context) {
  auto input = value.DefaultCastAs(option.type);
  if (!option.IsGeneric()) {
    absl::MutexLock lock{_set_mutex};
    if (!option.reset_global) {
      const auto [start, is_new] = _start_values.try_emplace(option.index);
      if (is_new) {
        absl::Cleanup erase = [&] ABSL_NO_THREAD_SAFETY_ANALYSIS {
          _start_values.erase(start);
        };
        start->second = CustomStart(option);
        std::move(erase).Cancel();
      }
    }
    option.set_global(*this, input);
    return;
  }
  if (option.set_callback) {
    SettingCallbackInfo info{
      .config = *this,
      .option = option,
      .context = context,
    };
    option.set_callback(info, input);
  }
  user_settings.Set(option.index, std::move(input));
}

void RuntimeConfig::ResetOption(const ConfigurationOption& option,
                                ClientContext* context) {
  std::optional<Value> start;
  {
    absl::ReaderMutexLock lock{_set_mutex};
    if (const auto found = _start_values.find(option.index);
        found != _start_values.end()) {
      start = found->second;
    }
  }
  if (start) {
    SetOption(option, *start, context);
    return;
  }
  if (!option.IsGeneric()) {
    if (option.reset_global) {
      absl::MutexLock lock{_set_mutex};
      option.reset_global(*this);
    }
    return;
  }
  if (option.set_callback) {
    auto value = option.initial.value;
    SettingCallbackInfo info{
      .config = *this,
      .option = option,
      .context = context,
      .is_reset = true,
    };
    option.set_callback(info, value);
  }
  user_settings.Clear(option.index);
}

void RuntimeConfig::SetOptionByName(std::string_view name, const Value& value) {
  const auto* option = GetOptionByName(name);
  SDB_ENSURE(option, "unknown setting ", name);
  {
    absl::MutexLock lock{_set_mutex};
    _start_values.insert_or_assign(option->index,
                                   value.DefaultCastAs(option->type));
  }
  SetOption(*option, value);
}

Value RuntimeConfig::CustomStart(const ConfigurationOption& option) const {
  return option.initial.value.IsNull() ? option.get_global(*this)
                                       : option.initial.value;
}

Value RuntimeConfig::StartValue(const ConfigurationOption& option) const {
  absl::ReaderMutexLock lock{_set_mutex};
  if (const auto start = _start_values.find(option.index);
      start != _start_values.end()) {
    return start->second;
  }
  return option.get_global && !option.reset_global ? CustomStart(option)
                                                   : option.initial.value;
}

SettingLookupResult RuntimeConfig::TryGetCurrentSetting(std::string_view name,
                                                        Value& result) const {
  const auto* option = GetOptionByName(name);
  if (!option || !option->IsGeneric()) {
    return {};
  }
  const auto& value = user_settings.Get(option->index).value;
  if (value.IsNull() && !user_settings.IsSet(option->index)) {
    return {};
  }
  result = value;
  return {SettingScope::GLOBAL};
}

idx_t RuntimeConfig::ParseMemoryLimit(const std::string& text) {
  const auto trimmed = absl::StripAsciiWhitespace(text);
  if (trimmed.starts_with('-') || trimmed == "null" || trimmed == "none") {
    return std::numeric_limits<idx_t>::max();
  }
  idx_t bytes = 0;
  if (const auto error = StringUtil::TryParseFormattedBytes(text, bytes);
      !error.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(error));
  }
  return bytes;
}

optional_idx RuntimeConfig::ParseMemoryLimitSlurm(std::string_view text) {
  if (text.empty()) {
    return {};
  }
  constexpr double kDefaultUnit = 1e6;
  const auto unit = [&] -> double {
    switch (absl::ascii_toupper(text.back())) {
      case 'K':
        return 1e3;
      case 'M':
        return 1e6;
      case 'G':
        return 1e9;
      case 'T':
        return 1e12;
      default:
        return 0;
    }
  }();
  if (unit != 0) {
    text.remove_suffix(1);
  }
  double number = 0;
  const auto* const end = text.data() + text.size();
  const auto parsed = fast_float::from_chars(text.data(), end, number);
  if (parsed.ec != std::errc{} || parsed.ptr != end || std::isnan(number)) {
    return {};
  }
  const auto bytes = number * (unit != 0 ? unit : kDefaultUnit);
  if (bytes < 0 || bytes >= 0x1p64) {
    return static_cast<idx_t>(std::numeric_limits<int64_t>::max());
  }
  return static_cast<idx_t>(bytes);
}

idx_t RuntimeConfig::GetSystemMaxAsyncThreads() {
  return std::min<idx_t>(4 * irs::CountLogicalCores(), 256);
}

idx_t RuntimeConfig::GetSystemAvailableMemory() {
  const auto available = MachineMemory();
#ifdef __linux__
  if (const char* per_node = std::getenv("SLURM_MEM_PER_NODE")) {
    if (const auto limit = ParseMemoryLimitSlurm(per_node); limit.IsValid()) {
      return limit.GetIndex();
    }
  } else if (const char* per_cpu = std::getenv("SLURM_MEM_PER_CPU")) {
    if (const auto limit = ParseMemoryLimitSlurm(per_cpu); limit.IsValid()) {
      return limit.GetIndex() * irs::CountLogicalCores();
    }
  }
  if (const auto limit = irs::CgroupMemoryLimit()) {
    return std::min<idx_t>(limit, available);
  }
#endif
  return available;
}

idx_t RuntimeConfig::DefaultMaxMemory() {
  return DefaultMaxMemory(GetSystemAvailableMemory(), MachineMemory());
}

idx_t RuntimeConfig::DefaultMaxMemory(idx_t available, idx_t machine) {
  constexpr idx_t kServerBesideLimit = idx_t{400} << 20;
  constexpr idx_t kMachineBesideLimit = idx_t{1200} << 20;
  if (available == DConstants::INVALID_INDEX) {
    return available;
  }
  const auto without = [](idx_t memory, idx_t bytes) {
    return memory - std::min(memory, bytes);
  };
  return std::max(
    available / 2,
    std::min({available * 8 / 10, without(available, kServerBesideLimit),
              without(machine, kMachineBesideLimit)}));
}

std::string RuntimeConfig::UserAgent() const {
  return absl::StrCat("serenedb/", irs::build::Version(), "(",
                      irs::build::Platform(), ") ", options.client_name);
}

std::vector<CompressionType> RuntimeConfig::GetDisabledCompressionMethods()
  const {
  absl::MutexLock lock{_mutex};
  return _disabled_compression;
}

void RuntimeConfig::SetDisabledCompressionMethods(
  std::vector<CompressionType> methods) {
  absl::MutexLock lock{_mutex};
  _disabled_compression = std::move(methods);
}

std::string RuntimeConfig::SanitizeAllowedPath(const std::string& path) const {
  return file_system->CanonicalizePath(path);
}

std::string RuntimeConfig::AllowedDirectory(const std::string& path) const {
  auto directory = SanitizeAllowedPath(path);
  if (directory.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot provide an empty string for allowed_directory"));
  }
  return AsDirectory(std::move(directory));
}

void RuntimeConfig::SetAllowedDirectories(std::span<const Value> directories) {
  std::vector<std::string> allowed;
  allowed.reserve(directories.size());
  for (const auto& directory : directories) {
    allowed.push_back(AllowedDirectory(directory.ToString()));
  }
  absl::MutexLock lock{_mutex};
  _allowed_directories = std::move(allowed);
}

void RuntimeConfig::AddAllowedDirectory(const std::string& path) {
  auto directory = AllowedDirectory(path);
  absl::MutexLock lock{_mutex};
  _allowed_directories.push_back(std::move(directory));
}

void RuntimeConfig::SetAllowedPaths(std::span<const Value> paths) {
  irs::containers::FlatHashSet<std::string> allowed;
  allowed.reserve(paths.size());
  for (const auto& path : paths) {
    allowed.insert(SanitizeAllowedPath(path.ToString()));
  }
  absl::MutexLock lock{_mutex};
  _allowed_paths = std::move(allowed);
}

std::vector<std::string> RuntimeConfig::GetAllowedDirectories() const {
  absl::MutexLock lock{_mutex};
  return _allowed_directories;
}

std::vector<std::string> RuntimeConfig::GetAllowedPaths() const {
  absl::MutexLock lock{_mutex};
  return {_allowed_paths.begin(), _allowed_paths.end()};
}

bool HasRemoteParentFolder(std::string_view path) {
  constexpr std::string_view kSchemeEnd = "://";
  const auto scheme = path.find(kSchemeEnd);
  if (scheme == std::string_view::npos || Path::FromString(path).IsLocal()) {
    return false;
  }
  const bool is_http = absl::StartsWithIgnoreCase(path, "http://") ||
                       absl::StartsWithIgnoreCase(path, "https://");
  if (is_http) {
    path = path.substr(0, path.find_first_of("?#"));
  }
  const auto begin = path.find_first_of("/\\", scheme + kSchemeEnd.size());
  if (begin == std::string_view::npos) {
    return false;
  }
  const auto decoded = absl::StrReplaceAll(
    absl::AsciiStrToLower(path.substr(begin)),
    {{"\\", "/"}, {"%2f", "/"}, {"%5c", "/"}, {"%2e", "."}});
  return absl::c_any_of(
    absl::StrSplit(decoded, '/'), [&](std::string_view folder) {
      return (is_http ? folder.substr(0, folder.find(';')) : folder) == "..";
    });
}

bool RuntimeConfig::CanAccessFile(const std::string& path,
                                  FileType type) const {
  if (Settings::Get<EnableExternalAccessSetting>(*this)) {
    return true;
  }
  auto sanitized = SanitizeAllowedPath(path);
  absl::MutexLock lock{_mutex};
  if (_allowed_paths.contains(sanitized)) {
    return true;
  }
  if (HasRemoteParentFolder(path)) {
    return false;
  }
  if (type == FileType::FILE_TYPE_DIR) {
    sanitized = AsDirectory(std::move(sanitized));
  }
  return absl::c_any_of(_allowed_directories, [&](std::string_view directory) {
    return sanitized.starts_with(directory);
  });
}

}  // namespace duckdb
