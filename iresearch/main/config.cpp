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

#include "iresearch/main/config.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <sys/resource.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdlib>
#include <iresearch/utils/assert.hpp>
#include <iterator>
#include <limits>
#include <optional>
#include <system_error>
#include <utility>

#include "iresearch/common/build_info/build_info.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/path.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/virtual_file_system.hpp"
#include "iresearch/http/client.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/cgroup.hpp"
#include "iresearch/utils/number_of_cores.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "query/config.hpp"

namespace duckdb {
namespace {

constexpr size_t kLongestName = 64;

constexpr ConfigurationAlias kAliases[] = {
#include "iresearch/main/config_aliases.gen.inc"
};

std::string AsDirectory(std::string path) {
  if (!path.ends_with('/')) {
    path.push_back('/');
  }
  return path;
}

}  // namespace

RuntimeConfig::RuntimeConfig(void (*configure)(RuntimeConfig&))
  : file_system{
      std::make_unique<VirtualFileSystem>(FileSystem::CreateLocal())} {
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
  irs::http::SetPoolCapacity(
    GetHTTPPoolCapacity(Settings::Get<AsyncThreadsSetting>(*this)));
}

RuntimeConfig& RuntimeConfig::GetConfig(const ClientContext&) {
  return irs::Runtime::Get().Config();
}

std::span<const ConfigurationOption> RuntimeConfig::GetOptions() {
  static const auto kOptions = [] {
    std::vector<ConfigurationOption> options{
#include "iresearch/main/config_options.gen.inc"
    };
    absl::c_move(sdb::ServerSettings(), std::back_inserter(options));
    uint32_t index = 0;
    for (auto& option : options) {
      SDB_ASSERT(option.name.size() <= kLongestName);
      option.index = index++;
      auto& [value, number] = option.initial;
      if (value.IsNull()) {
        value = Value{option.type};
        continue;
      }
      value = value.DefaultCastAs(option.type);
      number = option.number ? option.number(value) : 0;
      option.refuses_null |= option.IsGeneric();
    }
    return options;
  }();
  return kOptions;
}

std::span<const ConfigurationAlias> RuntimeConfig::GetAliases() {
  return kAliases;
}

std::vector<Identifier> RuntimeConfig::GetOptionNames() {
  std::vector<Identifier> names;
  names.reserve(GetOptions().size() + std::size(kAliases));
  for (const auto& option : GetOptions()) {
    names.emplace_back(option.name);
  }
  for (const auto& alias : kAliases) {
    names.emplace_back(alias.alias);
  }
  absl::c_sort(names, CaseInsensitiveStringCompare{});
  return names;
}

const ConfigurationOption* RuntimeConfig::GetOptionByName(
  std::string_view name) {
  static const auto kByName = [] {
    irs::containers::FlatHashMap<std::string, const ConfigurationOption*>
      result;
    result.reserve(GetOptions().size() + std::size(kAliases));
    for (const auto& option : GetOptions()) {
      result.try_emplace(absl::AsciiStrToLower(option.name), &option);
    }
    for (const auto& [alias, setting] : kAliases) {
      const auto* option = result.at(setting);
      result.try_emplace(alias, option);
    }
    return result;
  }();
  std::array<char, kLongestName> folded;
  if (name.size() > folded.size()) {
    return nullptr;
  }
  absl::c_transform(name, folded.begin(),
                    [](unsigned char c) { return absl::ascii_tolower(c); });
  const auto found = kByName.find(std::string_view{folded.data(), name.size()});
  return found == kByName.end() ? nullptr : found->second;
}

void RuntimeConfig::SetOption(const ConfigurationOption& option,
                              const Value& value, ClientContext* context) {
  auto input = value.DefaultCastAs(option.type);
  if (!option.IsGeneric()) {
    absl::MutexLock lock{_set_mutex};
    if (!option.reset_global && !_start_values.contains(option.index)) {
      _start_values.emplace(option.index, CustomStart(option));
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

LogicalType RuntimeConfig::ParseLogicalType(std::string_view type) {
  type = absl::StripAsciiWhitespace(type);
  if (absl::ConsumeSuffix(&type, "[]")) {
    return LogicalType::LIST(ParseLogicalType(type));
  }
  if (type.ends_with(']')) {
    const auto open = type.rfind('[');
    idx_t size = 0;
    SDB_ENSURE(open != std::string_view::npos &&
                 absl::SimpleAtoi(type.substr(open + 1, type.size() - open - 2),
                                  &size) &&
                 size != 0 && size <= ArrayType::MAX_ARRAY_SIZE,
               "invalid array type ", type);
    return LogicalType::ARRAY(ParseLogicalType(type.substr(0, open)), size);
  }
  if (type == "STRUCT") {
    return LogicalType::STRUCT({});
  }
  if (const auto open = type.find('(');
      open != std::string_view::npos && type.ends_with(')')) {
    const auto kind = type.substr(0, open);
    const auto parts = StringUtil::SplitWithParentheses(
      type.substr(open + 1, type.size() - open - 2));
    if (kind == "MAP" && parts.size() == 2) {
      return LogicalType::MAP(ParseLogicalType(parts[0]),
                              ParseLogicalType(parts[1]));
    }
    if (kind == "STRUCT") {
      child_list_t<LogicalType> members;
      members.reserve(parts.size());
      for (const auto& part : parts) {
        const auto member = absl::StripAsciiWhitespace(part);
        const auto space = member.find(' ');
        SDB_ENSURE(space != std::string_view::npos, "invalid struct type ",
                   type);
        members.emplace_back(member.substr(0, space),
                             ParseLogicalType(member.substr(space)));
      }
      return LogicalType::STRUCT(std::move(members));
    }
  }
  const auto id = absl::EqualsIgnoreCase(type, "ANY")
                    ? LogicalTypeId::ANY
                    : TransformStringToLogicalTypeId(type);
  SDB_ENSURE(id != LogicalTypeId::UNBOUND, "unknown type ", type);
  return id;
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
  const auto memory = FileSystem::GetAvailableMemory();
  const auto available =
    memory.IsValid() ? memory.GetIndex() : DConstants::INVALID_INDEX;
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
  const auto memory = GetSystemAvailableMemory();
  return memory == DConstants::INVALID_INDEX ? memory : memory * 8 / 10;
}

idx_t RuntimeConfig::GetHTTPPoolCapacity(int64_t async_threads) const {
  if (options.http_client_pool_capacity != DConstants::INVALID_INDEX) {
    return options.http_client_pool_capacity;
  }
  const auto requests = async_threads < 0 ? GetSystemMaxAsyncThreads()
                                          : static_cast<idx_t>(async_threads);
  const auto capacity = std::max(
    std::clamp<idx_t>(2 * irs::CountLogicalCores(), 16, 256), requests);
  struct rlimit limit;
  if (getrlimit(RLIMIT_NOFILE, &limit) != 0 ||
      limit.rlim_cur == RLIM_INFINITY) {
    return capacity;
  }
  return std::min<idx_t>(capacity, std::max<idx_t>(limit.rlim_cur / 8, 1));
}

OrderType RuntimeConfig::ResolveOrder(const ClientContext& context,
                                      OrderType order) {
  return order == OrderType::ORDER_DEFAULT
           ? Settings::Get<DefaultOrderSetting>(context)
           : order;
}

OrderByNullType RuntimeConfig::ResolveNullOrder(const ClientContext& context,
                                                OrderType order,
                                                OrderByNullType nulls) {
  if (nulls != OrderByNullType::ORDER_DEFAULT) {
    return nulls;
  }
  const bool ascending = order == OrderType::ASCENDING;
  const auto first = [&] {
    switch (Settings::Get<DefaultNullOrderSetting>(context)) {
      case DefaultOrderByNullType::NULLS_FIRST:
        return true;
      case DefaultOrderByNullType::NULLS_LAST:
        return false;
      case DefaultOrderByNullType::NULLS_FIRST_ON_ASC_LAST_ON_DESC:
        return ascending;
      case DefaultOrderByNullType::NULLS_LAST_ON_ASC_FIRST_ON_DESC:
        return !ascending;
      default:
        SDB_UNREACHABLE();
    }
  }();
  return first ? OrderByNullType::NULLS_FIRST : OrderByNullType::NULLS_LAST;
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

static bool HasRemoteParentFolder(std::string_view path) {
  constexpr std::string_view kSchemeEnd = "://";
  const auto scheme = path.find(kSchemeEnd);
  if (scheme == std::string_view::npos || Path::FromString(path).IsLocal()) {
    return false;
  }
  if (absl::StartsWithIgnoreCase(path, "http://") ||
      absl::StartsWithIgnoreCase(path, "https://")) {
    path = path.substr(0, path.find_first_of("?#"));
  }
  const auto begin = path.find_first_of("/\\", scheme + kSchemeEnd.size());
  if (begin == std::string_view::npos) {
    return false;
  }
  const auto decoded = absl::StrReplaceAll(
    absl::AsciiStrToLower(path.substr(begin)),
    {{"\\", "/"}, {"%2f", "/"}, {"%5c", "/"}, {"%2e", "."}});
  return absl::c_linear_search(absl::StrSplit(decoded, '/'), "..");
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
