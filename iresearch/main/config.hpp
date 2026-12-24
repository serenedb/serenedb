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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/common/enums/debug_verification_mode.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/storage_compatibility.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/main/user_settings.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

class ClientContext;

struct DBConfigOptions {
  static constexpr idx_t kBulkDeallocationFlushThreshold = 512ULL << 20;
  static constexpr std::string_view kTemporaryDirectory = ".tmp";

  bool use_temporary_directory = true;
  std::string temporary_directory;
  std::string client_name;
  idx_t maximum_memory = DConstants::INVALID_INDEX;
  idx_t maximum_swap_space = DConstants::INVALID_INDEX;
  idx_t maximum_threads = DConstants::INVALID_INDEX;
  idx_t block_allocator_size = 0;
  idx_t external_file_cache_spill_size = DConstants::INVALID_INDEX;
  idx_t external_file_cache_min_memory = DConstants::INVALID_INDEX;
  idx_t http_client_pool_capacity = DConstants::INVALID_INDEX;
  idx_t allocator_bulk_deallocation_flush_threshold =
    kBulkDeallocationFlushThreshold;
  StorageCompatibility storage_compatibility =
    StorageCompatibility::SereneDBLatest();
  irs::containers::FlatHashSet<uint32_t> allowed_configs;

  inline static bool debug_print_bindings = false;
  inline static DebugVerificationMode global_verification_mode =
    DebugVerificationMode::NONE;
};

struct DBConfig {
 public:
  explicit DBConfig(void (*configure)(DBConfig&) = nullptr);

  static DBConfig& GetConfig(const ClientContext& context);

  static std::span<const ConfigurationOption> GetOptions();
  static std::span<const ConfigurationAlias> GetAliases();
  static std::vector<Identifier> GetOptionNames();
  static const ConfigurationOption* GetOptionByName(std::string_view name);

  void SetOption(const ConfigurationOption& option, const Value& value,
                 ClientContext* context = nullptr);
  void ResetOption(const ConfigurationOption& option,
                   ClientContext* context = nullptr);
  void SetOptionByName(std::string_view name, const Value& value);
  Value StartValue(const ConfigurationOption& option) const;
  SettingLookupResult TryGetCurrentSetting(std::string_view name,
                                           Value& result) const;

  static LogicalType ParseLogicalType(std::string_view type);
  static idx_t ParseMemoryLimit(const std::string& text);
  static optional_idx ParseMemoryLimitSlurm(std::string_view text);

  static idx_t GetSystemMaxThreads(FileSystem& files);
  static idx_t GetSystemMaxAsyncThreads(FileSystem& files);
  static idx_t GetSystemAvailableMemory(FileSystem& files);
  static idx_t DefaultMaxMemory(FileSystem& files);
  idx_t GetHTTPPoolCapacity(int64_t async_threads) const;

  static OrderType ResolveOrder(const ClientContext& context, OrderType order);
  static OrderByNullType ResolveNullOrder(const ClientContext& context,
                                          OrderType order,
                                          OrderByNullType nulls);
  std::string UserAgent() const;

  std::vector<CompressionType> GetDisabledCompressionMethods() const;
  void SetDisabledCompressionMethods(std::vector<CompressionType> methods);

  bool CanAccessFile(const std::string& path, FileType type) const;
  std::string SanitizeAllowedPath(const std::string& path) const;
  void SetAllowedDirectories(std::span<const Value> directories);
  void AddAllowedDirectory(const std::string& path);
  void SetAllowedPaths(std::span<const Value> paths);
  std::vector<std::string> GetAllowedDirectories() const;
  std::vector<std::string> GetAllowedPaths() const;

  std::unique_ptr<FileSystem> file_system;
  DBConfigOptions options;
  GlobalUserSettings user_settings;

 private:
  Value CustomStart(const ConfigurationOption& option) const;
  std::string AllowedDirectory(const std::string& path) const;

  mutable absl::Mutex _set_mutex;
  irs::containers::FlatHashMap<uint32_t, Value> _start_values
    ABSL_GUARDED_BY(_set_mutex);
  mutable absl::Mutex _mutex;
  std::vector<CompressionType> _disabled_compression ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashSet<std::string> _allowed_paths
    ABSL_GUARDED_BY(_mutex);
  std::vector<std::string> _allowed_directories ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
