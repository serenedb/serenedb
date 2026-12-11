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

#include "iresearch/httpfs/azure/file_system.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cstdlib>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/httpfs/glob.hpp>
#include <iresearch/httpfs/settings.hpp>
#include <iresearch/httpfs/upload.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/main/secret/secret.hpp>
#include <iresearch/parallel/task_executor.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>

namespace irs::httpfs::azure {
namespace {

constexpr uint64_t kDeletesInFlight = 64;

bool Missing(const std::exception& ex) {
  duckdb::ErrorData error{ex};
  auto status = error.ExtraInfo().find("status_code");
  return status != error.ExtraInfo().end() && status->second == "404";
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

void DeleteAll(duckdb::DatabaseInstance& db, AzureStore& store,
               std::vector<std::string> keys) {
  if (keys.size() <= 1) {
    for (const auto& key : keys) {
      DeleteOne(store, key);
    }
    return;
  }
  duckdb::TaskExecutor executor{duckdb::TaskScheduler::GetScheduler(db),
                                duckdb::TaskSchedulerType::ASYNC};
  for (auto& key : keys) {
    executor.ScheduleTask(
      duckdb::make_uniq<DeleteTask>(executor, store, std::move(key)),
      kDeletesInFlight);
  }
  executor.WorkOnTasks();
}

void CopyOption(const duckdb::CreateSecretInput& input,
                duckdb::KeyValueSecret& secret, const char* key) {
  auto value = input.options.find(key);
  if (value != input.options.end()) {
    secret.secret_map[duckdb::Identifier{key}] = value->second;
  }
}

template<const char* const... Keys>
duckdb::unique_ptr<duckdb::BaseSecret> CreateSecret(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  auto scope = input.scope;
  if (scope.empty()) {
    scope = {"azure://", "az://", "abfss://", "abfs://"};
  }
  auto secret = duckdb::make_uniq<duckdb::KeyValueSecret>(
    std::move(scope), input.type, input.provider, input.name);
  for (const auto* key : {"http_proxy", "proxy_user_name", "proxy_password",
                          "account_name", "endpoint", Keys...}) {
    CopyOption(input, *secret, key);
  }
  secret->redact_keys = {"proxy_password", "connection_string", "client_secret",
                         "client_certificate_path", "access_token"};
  return secret;
}

constexpr char kConnectionString[] = "connection_string";
constexpr char kChain[] = "chain";
constexpr char kClientId[] = "client_id";
constexpr char kObjectId[] = "object_id";
constexpr char kResourceId[] = "resource_id";
constexpr char kTenantId[] = "tenant_id";
constexpr char kClientSecret[] = "client_secret";
constexpr char kCertificate[] = "client_certificate_path";
constexpr char kAccessToken[] = "access_token";

void RegisterProvider(duckdb::ExtensionLoader& loader, const char* provider,
                      duckdb::create_secret_function_t create,
                      std::initializer_list<const char*> parameters) {
  duckdb::CreateSecretFunction function{"azure", provider, create, {}};
  for (const auto* name : parameters) {
    function.named_parameters[name] = duckdb::LogicalType::VARCHAR;
  }
  for (const auto* name : {"account_name", "endpoint", "http_proxy",
                           "proxy_user_name", "proxy_password"}) {
    function.named_parameters[name] = duckdb::LogicalType::VARCHAR;
  }
  loader.RegisterFunction(function);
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

duckdb::unique_ptr<RemoteHandle> AzureFileSystem::CreateHandle(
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
    duckdb::make_uniq<RemoteHandle>(*this, file, flags, store, std::move(key));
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
    handle->upload =
      std::make_unique<Upload>(store, handle->key, _buffers, config);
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
  const duckdb::vector<std::string>& paths,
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
    auto key =
      absl::StrCat(config->base, "\n", store->Location().container, "\n",
                   static_cast<int>(config->auth), "\n", config->key, "\n",
                   config->sas, "\n", config->bearer, "\n",
                   reinterpret_cast<uintptr_t>(config->tokens.get()));
    auto [it, inserted] = index.try_emplace(std::move(key), batches.size());
    if (inserted) {
      batches.push_back({store, {}});
    }
    batches[it->second].keys.push_back(store->Location().path);
  }
  for (auto& batch : batches) {
    DeleteAll(_buffers.GetDatabase(), *batch.store, std::move(batch.keys));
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
    for (auto& object : page.objects) {
      keys.push_back(std::move(object.key));
    }
    token = std::move(page.token);
  } while (!token.empty());
  DeleteAll(_buffers.GetDatabase(), *store, std::move(keys));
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

duckdb::unique_ptr<duckdb::MultiFileList> AzureFileSystem::GlobFilesExtended(
  const std::string& path, const duckdb::FileGlobInput&,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  if (!opener) {
    throw duckdb::InternalException(
      "Cannot do Azure storage Glob without FileOpener");
  }
  auto url = Url::Parse(path);
  if (url.path.find_first_of("*[\\") == std::string::npos) {
    duckdb::vector<duckdb::OpenFileInfo> files;
    if (TryFileExists(path, opener, nullptr) == duckdb::FileExistence::EXISTS) {
      files.emplace_back(path);
    }
    return duckdb::make_uniq<duckdb::SimpleMultiFileList>(std::move(files));
  }
  auto store = Open(path, opener);
  ListTarget target{.store = store, .base = url.Root()};
  return duckdb::make_uniq<ListingGlob>(std::move(target), url.path, opener);
}

void Register(duckdb::ExtensionLoader& loader) {
  auto& instance = loader.GetDatabaseInstance();
  auto& buffers = duckdb::BufferManager::GetBufferManager(instance);
  auto& fs = instance.GetFileSystem();
  fs.RegisterSubSystem(
    duckdb::make_uniq<AzureFileSystem>(buffers, Service::Blob));
  fs.RegisterSubSystem(
    duckdb::make_uniq<AzureFileSystem>(buffers, Service::Dfs));

  duckdb::SecretType type;
  type.name = duckdb::Identifier{"azure"};
  type.deserializer =
    duckdb::KeyValueSecret::Deserialize<duckdb::KeyValueSecret>;
  type.default_provider = "config";
  loader.RegisterSecretType(type);
  RegisterProvider(loader, "config", CreateSecret<kConnectionString>,
                   {"connection_string"});
  RegisterProvider(loader, "credential_chain", CreateSecret<kChain>, {"chain"});
  RegisterProvider(loader, "managed_identity",
                   CreateSecret<kClientId, kObjectId, kResourceId>,
                   {"client_id", "object_id", "resource_id"});
  RegisterProvider(
    loader, "service_principal",
    CreateSecret<kTenantId, kClientId, kClientSecret, kCertificate>,
    {"tenant_id", "client_id", "client_secret", "client_certificate_path"});
  RegisterProvider(loader, "access_token", CreateSecret<kAccessToken>,
                   {"access_token"});

  using duckdb::LogicalType;
  using duckdb::Value;
  auto& config = duckdb::DBConfig::GetConfig(instance);
  config.AddExtensionOption("azure_storage_connection_string",
                            "Azure connection string, used for authenticating "
                            "and configuring azure requests",
                            LogicalType::VARCHAR);
  config.AddExtensionOption(
    "azure_account_name",
    "Azure account name, when set, the extension will attempt to "
    "automatically detect credentials",
    LogicalType::VARCHAR);
  config.AddExtensionOption(
    "azure_credential_chain",
    "Ordered list of Azure credential providers, in string format separated "
    "by ';'. E.g. 'cli;workload_identity;managed_identity;env'",
    LogicalType::VARCHAR, Value{});
  config.AddExtensionOption("azure_endpoint",
                            "Override the azure endpoint for when the Azure "
                            "credential providers are used.",
                            LogicalType::VARCHAR,
                            Value{"blob.core.windows.net"});
  config.AddExtensionOption(
    "azure_http_stats",
    "Include http info from the Azure Storage in the explain analyze "
    "statement.",
    LogicalType::BOOLEAN, Value::BOOLEAN(false));
  config.AddExtensionOption("azure_context_caching", "Has no effect.",
                            LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption("azure_read_buffer_size",
                            "Size of the read buffer.", LogicalType::UBIGINT,
                            Value::UBIGINT(kBlockSize));
  config.AddExtensionOption(
    "azure_write_block_size",
    "Size in bytes of each block for Blob/DFS writes. 0 restores the default "
    "(8 MiB). Max 4000 MiB (Azure per-request limit). Azure hard-limits a "
    "blob to 50,000 blocks; increase this to write files larger than 50,000 x "
    "azure_write_block_size bytes.",
    LogicalType::UBIGINT, Value::UBIGINT(kBlockSize));
  config.AddExtensionOption(
    "azure_write_staged_blocks_per_commit",
    "Number of blocks staged before an intermediate CommitBlockList. 0 "
    "(default) disables intermediate commits; the full block list is "
    "committed on close. Non-zero values make partial writes visible sooner "
    "at the cost of extra commit RPCs. Does not affect the 50,000-block blob "
    "limit; increase azure_write_block_size for that.",
    LogicalType::UBIGINT, Value::UBIGINT(0));
  config.AddExtensionOption(
    "azure_write_blocks_in_flight",
    "Blocks of one blob write staged at the same time, on the async threads; "
    "1 stages each block from the write that fills it.",
    LogicalType::UBIGINT, Value::UBIGINT(kPartsInFlight));
  const char* proxy = std::getenv("HTTP_PROXY");
  config.AddExtensionOption(
    "azure_http_proxy",
    "Proxy to use when login & performing request to azure. By default it "
    "will use the HTTP_PROXY environment variable if set.",
    LogicalType::VARCHAR, proxy ? Value{proxy} : Value{});
  config.AddExtensionOption("azure_proxy_user_name",
                            "Http proxy user name if needed.",
                            LogicalType::VARCHAR, Value{});
  config.AddExtensionOption("azure_proxy_password",
                            "Http proxy password if needed.",
                            LogicalType::VARCHAR, Value{});
}

}  // namespace irs::httpfs::azure
namespace duckdb {

void RegisterAzureExtension(ExtensionLoader& loader) {
  irs::httpfs::azure::Register(loader);
}

}  // namespace duckdb
