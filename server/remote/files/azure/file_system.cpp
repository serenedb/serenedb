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

#include "server/remote/files/azure/file_system.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cstdlib>
#include <initializer_list>

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/remote/files/glob.hpp"
#include "server/remote/files/http_exception.hpp"
#include "server/remote/files/settings.hpp"
#include "server/remote/files/upload.hpp"
#include "server/session/settings/settings.hpp"

namespace irs::httpfs::azure {
namespace {

constexpr uint64_t kDeletesInFlight = 64;

bool Missing(const std::exception& ex) {
  return duckdb::HTTPException::StatusOf(duckdb::ErrorData{ex}) == 404;
}

std::string DirectoryKey(std::string_view path) {
  while (!path.empty() && path.back() == '/') {
    path.remove_suffix(1);
  }
  return std::string{path};
}

void DeleteOne(AzureStore& store, const std::string& key) {
  try {
    store.Delete(key);
  } catch (const std::exception& ex) {
    if (!Missing(ex)) {
      throw;
    }
  }
}

class DeleteTask final : public duckdb::BaseExecutorTask {
 public:
  DeleteTask(duckdb::TaskExecutor& executor, AzureStore& store, std::string key)
    : BaseExecutorTask{executor}, _store{store}, _key{std::move(key)} {}

  void ExecuteTask() final { DeleteOne(_store, _key); }

 private:
  AzureStore& _store;
  std::string _key;
};

void DeleteAll(AzureStore& store, std::vector<std::string> keys) {
  if (keys.size() <= 1) {
    for (const auto& key : keys) {
      DeleteOne(store, key);
    }
    return;
  }
  duckdb::TaskExecutor executor{Runtime::Get().Scheduler(),
                                duckdb::TaskSchedulerType::ASYNC};
  for (auto& key : keys) {
    executor.ScheduleTask(
      std::make_unique<DeleteTask>(executor, store, std::move(key)),
      kDeletesInFlight);
  }
  executor.WorkOnTasks();
}

std::unique_ptr<duckdb::KeyValueSecret> CreateSecret(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  auto scope = input.scope;
  if (scope.empty()) {
    scope = {"azure://", "az://", "abfss://", "abfs://"};
  }
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    std::move(scope), input.type, input.provider, input.name);
  for (const auto& [name, value] : input.options) {
    secret->secret_map.emplace(name, value);
  }
  secret->redact_keys = {"proxy_password", "connection_string", "client_secret",
                         "client_certificate_path", "access_token"};
  return secret;
}

void RegisterSecretType(duckdb::BuiltinFunctions& loader) {
  auto type = std::make_shared<sdb::catalog::SecretTypeDefinition>();
  type->module = "azure";
  const auto add = [&](const char* name,
                       std::initializer_list<const char*> own_parameters) {
    duckdb::named_parameter_type_map_t parameters;
    for (const auto* parameter : {"account_name", "endpoint", "http_proxy",
                                  "proxy_user_name", "proxy_password"}) {
      parameters.emplace(parameter, duckdb::LogicalType::VARCHAR);
    }
    for (const auto* parameter : own_parameters) {
      parameters.emplace(parameter, duckdb::LogicalType::VARCHAR);
    }
    type->providers.emplace_back(name, &CreateSecret, std::move(parameters));
  };
  add("config", {"connection_string"});
  add("credential_chain", {"chain"});
  add("managed_identity", {"client_id", "object_id", "resource_id"});
  add("service_principal",
      {"tenant_id", "client_id", "client_secret", "client_certificate_path"});
  add("access_token", {"access_token"});
  loader.Add(sdb::catalog::Kind::SecretType, "azure", std::move(type));
}

}  // namespace

std::string AzureFileSystem::GetName() const {
  return _service == Service::Blob ? "AzureBlobStorageFileSystem"
                                   : "AzureDfsStorageFileSystem";
}

bool AzureFileSystem::CanHandleFile(const std::string& path) {
  if (_service == Service::Blob) {
    return absl::StartsWith(path, "azure://") ||
           absl::StartsWith(path, "az://");
  }
  return absl::StartsWith(path, "abfss://") ||
         absl::StartsWith(path, "abfs://");
}

http::Stats* AzureFileSystem::StatsOf(
  QueryState& query, duckdb::optional_ptr<duckdb::FileOpener> opener) {
  if (!Setting(opener, "azure_http_stats", false)) {
    return nullptr;
  }
  query.azure_used.store(true, std::memory_order_relaxed);
  return &query.azure;
}

std::shared_ptr<AzureStore> AzureFileSystem::Open(
  const std::string& path, duckdb::optional_ptr<duckdb::FileOpener> opener) {
  auto url = Url::Parse(path);
  auto config = Resolve(opener, path, url, _service);
  auto block = Setting<uint64_t>(opener, "azure_write_block_size", kBlockSize);
  if (block > kMaxBlockSize) {
    throw duckdb::InvalidInputException(
      "azure_write_block_size must be at most 4000 MiB");
  }
  const Layout layout{
    .block_size = block == 0 ? kBlockSize : block,
    .commit_every = static_cast<uint32_t>(
      Setting<uint64_t>(opener, "azure_write_staged_blocks_per_commit", 0)),
  };
  return std::make_shared<AzureStore>(std::move(config), _service,
                                      std::move(url), opener, path, layout);
}

std::unique_ptr<RemoteHandle> AzureFileSystem::CreateHandle(
  const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  const std::string_view kind = _service == Service::Blob ? "blob" : "file";
  if (flags.OpenForReading() &&
      (flags.OpenForWriting() || flags.OpenForAppending())) {
    throw duckdb::NotImplementedException(
      "Unsupported: cannot open an Azure %s in read+write mode",
      std::string{kind});
  }
  if (flags.OpenForAppending()) {
    throw duckdb::NotImplementedException(
      "Unsupported: cannot open an Azure %s in append mode", std::string{kind});
  }
  auto store = Open(file.path, opener);
  auto key = store->Location().path;
  if (_service == Service::Dfs && key.size() > 1 && key.back() == '/') {
    key.pop_back();
  }
  auto handle =
    std::make_unique<RemoteHandle>(*this, file, flags, store, std::move(key));
  handle->read_buffer_size =
    Setting<uint64_t>(opener, "azure_read_buffer_size", kBlockSize);
  handle->fallback = false;
  if (flags.OpenForWriting()) {
    const auto policy = store->Policy();
    auto config = UploadConfig::Create(
      policy, policy.min_part * policy.max_parts, policy.max_parts);
    config.parts_in_flight = static_cast<uint32_t>(std::max<uint64_t>(
      Setting<uint64_t>(opener, "azure_write_blocks_in_flight", kPartsInFlight),
      1));
    config.exclusive = flags.ExclusiveCreate();
    handle->upload = std::make_unique<Upload>(store, handle->key, _buffers,
                                              config, QueryState::Get(opener));
  }
  return handle;
}

void AzureFileSystem::RemoveFile(
  const std::string& path, duckdb::optional_ptr<duckdb::FileOpener> opener) {
  Forget(path);
  auto store = Open(path, opener);
  store->Delete(store->Location().path);
}

bool AzureFileSystem::TryRemoveFile(
  const std::string& path, duckdb::optional_ptr<duckdb::FileOpener> opener) {
  Forget(path);
  auto store = Open(path, opener);
  try {
    store->Delete(store->Location().path);
    return true;
  } catch (const std::exception& ex) {
    if (Missing(ex)) {
      return false;
    }
    throw;
  }
}

void AzureFileSystem::RemoveFiles(
  std::span<const std::string> paths,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  struct Batch {
    std::shared_ptr<AzureStore> store;
    std::vector<std::string> keys;
  };
  containers::FlatHashMap<std::string, size_t> index;
  std::vector<Batch> batches;
  for (const auto& path : paths) {
    Forget(path);
    auto store = Open(path, opener);
    const auto config = store->Settings();
    const auto& proxy = config->options.proxy;
    auto key = absl::StrCat(
      config->base, "\n", store->Location().container, "\n",
      static_cast<int>(config->auth), "\n", config->key, "\n", config->sas,
      "\n", config->bearer, "\n",
      reinterpret_cast<uintptr_t>(config->tokens.get()), "\n", proxy.host, ":",
      proxy.port, "\n", proxy.username, "\n", proxy.password);
    auto [it, inserted] = index.try_emplace(std::move(key), batches.size());
    if (inserted) {
      batches.push_back({store, {}});
    }
    batches[it->second].keys.push_back(store->Location().path);
  }
  for (auto& batch : batches) {
    DeleteAll(*batch.store, std::move(batch.keys));
  }
}

void AzureFileSystem::CreateDirectory(
  const std::string& directory,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  CreateDirectoryExtended(directory, {duckdb::CreateDirectoryMode::SINGLE},
                          opener);
}

bool AzureFileSystem::CreateDirectoryExtended(
  const std::string& directory, const duckdb::CreateDirectoryOptions&,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  auto path = DirectoryKey(directory);
  if (_service == Service::Blob) {
    path += '/';
  }
  auto store = Open(path, opener);
  const auto& key = store->Location().path;
  if (key.empty() || key == "/") {
    return false;
  }
  return store->MakeDirectory(key);
}

void AzureFileSystem::RemoveDirectory(
  const std::string& directory,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  const auto path = DirectoryKey(directory) + "/";
  auto store = Open(path, opener);
  const auto& prefix = store->Location().path;
  if (_service == Service::Dfs) {
    store->DeleteTree(DirectoryKey(prefix));
    return;
  }
  std::vector<std::string> keys;
  ListPage page;
  std::string token;
  do {
    store->List(prefix, false, token, 0, page);
    irs::containers::ReserveMore(keys, page.objects.size());
    for (auto& object : page.objects) {
      keys.push_back(std::move(object.key));
    }
    token = std::move(page.token);
  } while (!token.empty());
  DeleteAll(*store, std::move(keys));
}

duckdb::FileExistence AzureFileSystem::TryDirectoryExists(
  const std::string& directory, duckdb::optional_ptr<duckdb::FileOpener> opener,
  duckdb::optional_ptr<duckdb::ErrorData> error) {
  try {
    const auto path = DirectoryKey(directory) + "/";
    auto store = Open(path, opener);
    const auto& prefix = store->Location().path;
    if (prefix.empty() || prefix == "/") {
      return duckdb::FileExistence::EXISTS;
    }
    if (_service == Service::Blob) {
      duckdb::OpenFileInfo marker{path};
      auto handle =
        CreateHandle(marker,
                     duckdb::FileFlags::FILE_FLAGS_READ |
                       duckdb::FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS,
                     opener);
      handle->metadata_only = true;
      Initialize(*handle, opener);
      if (!handle->not_found) {
        return duckdb::FileExistence::EXISTS;
      }
      ListPage page;
      store->List(prefix, false, {}, 1, page);
      return page.objects.empty() && page.prefixes.empty()
               ? duckdb::FileExistence::MISSING
               : duckdb::FileExistence::EXISTS;
    }
    duckdb::OpenFileInfo file{DirectoryKey(directory)};
    auto handle =
      CreateHandle(file,
                   duckdb::FileFlags::FILE_FLAGS_READ |
                     duckdb::FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS,
                   opener);
    handle->metadata_only = true;
    Initialize(*handle, opener);
    return !handle->not_found && handle->meta.directory
             ? duckdb::FileExistence::EXISTS
             : duckdb::FileExistence::MISSING;
  } catch (std::exception& ex) {
    return ClassifyExistenceFailure(ex, error);
  }
}

bool AzureFileSystem::ListFilesExtended(
  const std::string& directory,
  const std::function<void(duckdb::OpenFileInfo& info)>& callback,
  duckdb::optional_ptr<duckdb::FileOpener> opener,
  const duckdb::ListFilesOptions& options) {
  if (directory.find('*') != std::string::npos) {
    throw duckdb::InvalidInputException("ListFiles does not support globs");
  }
  const auto path = DirectoryKey(directory) + "/";
  auto store = Open(path, opener);
  return ListDirectory(*store, store->Location().path, options.recursive, false,
                       opener, callback);
}

std::unique_ptr<duckdb::MultiFileList> AzureFileSystem::GlobFilesExtended(
  const std::string& path, const duckdb::FileGlobInput&,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  if (!opener) {
    throw duckdb::InternalException(
      "Cannot do Azure storage Glob without FileOpener");
  }
  auto url = Url::Parse(path);
  if (url.path.find_first_of("*[\\") == std::string::npos) {
    std::vector<duckdb::OpenFileInfo> files;
    if (FileExists(path, opener)) {
      files.emplace_back(path);
    }
    return std::make_unique<duckdb::SimpleMultiFileList>(std::move(files));
  }
  auto store = Open(path, opener);
  ListTarget target{.store = store, .base = url.Root()};
  return std::make_unique<ListingGlob>(std::move(target), url.path, opener);
}

}  // namespace irs::httpfs::azure
namespace duckdb {

void RegisterAzure(BuiltinFunctions& loader) {
  irs::httpfs::azure::RegisterSecretType(loader);
}

void SetupAzure() {
  auto& runtime = irs::Runtime::Get();
  for (const auto service :
       {irs::httpfs::azure::Service::Blob, irs::httpfs::azure::Service::Dfs}) {
    runtime.Files().RegisterSubSystem(
      std::make_unique<irs::httpfs::azure::AzureFileSystem>(runtime.Buffers(),
                                                            service));
  }
}

Value AzureReadBufferSizeSetting::GetDefault() {
  return Value::UBIGINT(irs::httpfs::azure::kBlockSize);
}

Value AzureWriteBlockSizeSetting::GetDefault() {
  return Value::UBIGINT(irs::httpfs::azure::kBlockSize);
}

Value AzureWriteStagedBlocksPerCommitSetting::GetDefault() {
  return Value::UBIGINT(0);
}

Value AzureWriteBlocksInFlightSetting::GetDefault() {
  return Value::UBIGINT(irs::httpfs::kPartsInFlight);
}

Value AzureHttpProxySetting::GetDefault() {
  const char* proxy = std::getenv("HTTP_PROXY");
  return proxy ? Value{proxy} : Value{};
}

}  // namespace duckdb
