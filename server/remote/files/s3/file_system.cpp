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

#include "server/remote/files/s3/file_system.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/io/cache/validation.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/files/glob.hpp"
#include "server/remote/files/settings.hpp"
#include "server/remote/files/upload.hpp"

namespace irs::httpfs::s3 {
namespace {

std::string_view VersionName(VersionKind kind) {
  return kind == VersionKind::GcsGeneration ? "gcs_generation"
                                            : "s3_version_id";
}

void ReadOnly(const Version& version) {
  if (version.IsSet()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(VersionName(version.kind), " is only supported for reading"));
  }
}

std::string DirectoryPath(std::string_view directory) {
  while (!directory.empty() && directory.back() == '/') {
    directory.remove_suffix(1);
  }
  return absl::StrCat(directory, "/");
}

std::string Fingerprint(const S3Store& store) {
  const auto settings = store.Settings();
  const auto& config = *settings;
  const auto& options = store.Options();
  std::string result;
  auto add = [&](std::string_view value) {
    absl::StrAppend(&result, value.size(), ":", value);
  };
  add(store.Bucket());
  add(config.route.prefix);
  add(config.endpoint.Canonical());
  add(config.region);
  add(config.credentials.access_key_id);
  add(config.credentials.secret_access_key);
  add(config.credentials.session_token);
  add(config.bearer);
  absl::StrAppend(&result, reinterpret_cast<uintptr_t>(config.secret.get()),
                  ":", reinterpret_cast<uintptr_t>(config.provider.get()), ":",
                  reinterpret_cast<uintptr_t>(config.tokens.get()), ":",
                  static_cast<int>(config.style), ":",
                  static_cast<int>(config.profile), ":", config.requester_pays,
                  ":", config.refresh, ":", options.verify, ":",
                  options.proxy.port, ":");
  add(config.kms_key_id);
  add(config.sse ? config.sse->key : std::string_view{});
  add(config.user_project);
  add(options.proxy.host);
  add(options.proxy.username);
  add(options.proxy.password);
  add(options.bearer_token);
  add(options.ca_file);
  for (const auto& [name, value] : store.ExtraHeaders()) {
    add(name);
    add(value);
  }
  return result;
}

}  // namespace

S3FileSystem::Target S3FileSystem::Open(
  const std::string& path, duckdb::optional_ptr<duckdb::FileOpener> opener) {
  return Open(path, opener, Resolve(opener, path));
}

S3FileSystem::Target S3FileSystem::Open(
  const std::string& path, duckdb::optional_ptr<duckdb::FileOpener> opener,
  Config config) {
  auto object = ParseObject(path, config);
  auto options = RequestOptions(opener, path);
  auto bucket = object.bucket;
  auto store = std::make_shared<S3Store>(std::move(config), std::move(bucket),
                                         std::move(options), opener, path);
  return {std::move(object), std::move(store)};
}

bool S3FileSystem::CanHandleFile(const std::string& path) {
  if (MatchBuiltin(path)) {
    return true;
  }
  const auto scheme = path.find("://");
  if (scheme == std::string::npos ||
      ReservedScheme(std::string_view{path}.substr(0, scheme))) {
    return false;
  }
  return Match(path, AliasPrefixes(Runtime::Get().Config())).has_value();
}

std::unique_ptr<RemoteHandle> S3FileSystem::CreateHandle(
  const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  auto [object, store] = Open(file.path, opener);
  if (flags.OpenForWriting()) {
    ReadOnly(object.version);
  }
  if (flags.OpenForReading() && flags.OpenForWriting()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Cannot open an HTTP file for both reading and writing"));
  }
  if (flags.OpenForAppending()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot open an HTTP file for appending"));
  }
  if (file.extended_info) {
    const auto& options = file.extended_info->options;
    if (auto region = options.find("s3_region"); region != options.end()) {
      store->SetRegion(region->second.ToString());
    }
  }
  auto handle = std::make_unique<RemoteHandle>(*this, file, flags, store,
                                               std::move(object.key));
  handle->requested = std::move(object.version);
  handle->pin_versions = true;
  handle->fallback = false;
  if (file.extended_info) {
    const auto& options = file.extended_info->options;
    for (const auto kind :
         {VersionKind::S3VersionId, VersionKind::GcsGeneration}) {
      auto entry = options.find(std::string{VersionName(kind)});
      if (entry == options.end()) {
        continue;
      }
      if (kind == VersionKind::GcsGeneration &&
          store->Settings()->route.kind != Kind::Gcs) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("gcs_generation is only supported for GCS URLs"));
      }
      if (handle->meta.version.IsSet()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("gcs_generation and s3_version_id cannot be combined"));
      }
      handle->meta.version = ParseVersion(kind, entry->second.ToString());
    }
  }
  constexpr auto kGenerationTag = duckdb::CacheValidation::GCS_GENERATION_TAG;
  if (!handle->meta.version.IsSet() &&
      store->Settings()->route.kind == Kind::Gcs &&
      handle->meta.etag.starts_with(kGenerationTag)) {
    handle->meta.version =
      ParseVersion(VersionKind::GcsGeneration,
                   handle->meta.etag.substr(kGenerationTag.size()));
    handle->meta.etag.clear();
  }
  if (flags.OpenForWriting()) {
    auto config = UploadConfig::Create(
      store->Policy(),
      duckdb::RuntimeConfig::ParseMemoryLimit(
        Setting<std::string>(opener, "s3_uploader_max_filesize", "80GB")),
      Setting<uint64_t>(opener, "s3_uploader_max_parts_per_file", 10000));
    config.parts_in_flight = static_cast<uint32_t>(
      Setting<uint64_t>(opener, "s3_uploader_parts_in_flight", kPartsInFlight));
    config.checksum =
      config.checksum && Setting(opener, "s3_upload_checksum", true);
    config.exclusive = flags.ExclusiveCreate();
    handle->upload =
      std::make_unique<Upload>(store, handle->key, _buffers, config);
  }
  return handle;
}

void S3FileSystem::RemoveFile(const std::string& path,
                              duckdb::optional_ptr<duckdb::FileOpener> opener) {
  Forget(path);
  auto [object, store] = Open(path, opener);
  ReadOnly(object.version);
  store->Delete(object.key);
}

void S3FileSystem::RemoveFiles(
  std::span<const std::string> paths,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  struct Batch {
    std::shared_ptr<S3Store> store;
    std::vector<std::string> keys;
  };
  containers::FlatHashMap<std::string, size_t> index;
  std::vector<Batch> batches;
  for (const auto& path : paths) {
    auto [object, store] = Open(path, opener);
    ReadOnly(object.version);
    Forget(path);
    auto [it, inserted] =
      index.try_emplace(Fingerprint(*store), batches.size());
    if (inserted) {
      batches.push_back({std::move(store), {}});
    }
    batches[it->second].keys.push_back(std::move(object.key));
  }
  for (auto& batch : batches) {
    batch.store->DeleteMany(batch.keys);
  }
}

void S3FileSystem::CopyFile(const std::string& source,
                            const std::string& target,
                            duckdb::optional_ptr<duckdb::FileOpener> opener) {
  if (!CanHandleFile(target)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(GetName(), ": CopyFile copies \"", source,
                            "\" only to an object of the same store, not to \"",
                            target, "\""));
  }
  Forget(target);
  auto [object, store] = Open(target, opener);
  ReadOnly(object.version);
  const auto from = ParseObject(source, *store->Settings());
  store->Copy(absl::StrCat(from.bucket, "/", from.key), object.key);
}

void S3FileSystem::MoveFile(const std::string& source,
                            const std::string& target,
                            duckdb::optional_ptr<duckdb::FileOpener> opener) {
  CopyFile(source, target, opener);
  RemoveFile(source, opener);
}

void S3FileSystem::CreateDirectory(
  const std::string& directory,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  CreateDirectoryExtended(directory, {duckdb::CreateDirectoryMode::SINGLE},
                          opener);
}

bool S3FileSystem::CreateDirectoryExtended(
  const std::string& directory, const duckdb::CreateDirectoryOptions&,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  const auto path = DirectoryPath(directory);
  auto [object, store] = Open(path, opener);
  if (object.key.empty()) {
    return false;
  }
  return store->MakeDirectory(object.key);
}

bool S3FileSystem::List(
  const std::string& directory, bool recursive, bool markers,
  duckdb::optional_ptr<duckdb::FileOpener> opener,
  const std::function<void(duckdb::OpenFileInfo&)>& callback) {
  const auto path = DirectoryPath(directory);
  auto [object, store] = Open(path, opener);
  return ListDirectory(*store, object.key, recursive, markers, opener,
                       callback);
}

void S3FileSystem::RemoveDirectory(
  const std::string& directory,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  const auto path = DirectoryPath(directory);
  std::vector<std::string> paths;
  List(path, true, true, opener,
       [&](duckdb::OpenFileInfo& file) { paths.push_back(path + file.path); });
  RemoveFiles(paths, opener);
}

duckdb::FileExistence S3FileSystem::TryDirectoryExists(
  const std::string& directory, duckdb::optional_ptr<duckdb::FileOpener> opener,
  duckdb::optional_ptr<irs::pg::SqlErrorData> error) {
  try {
    const auto path = DirectoryPath(directory);
    auto [object, store] = Open(path, opener);
    if (object.key.empty()) {
      return duckdb::FileExistence::EXISTS;
    }
    auto marker = TryFileExists(path, opener, error);
    if (marker != duckdb::FileExistence::MISSING) {
      return marker;
    }
    ListPage page;
    store->List(object.key, false, {}, 1, page);
    return page.objects.empty() ? duckdb::FileExistence::MISSING
                                : duckdb::FileExistence::EXISTS;
  } catch (const SqlError& ex) {
    return ClassifyExistenceFailure(ex, error);
  }
}

bool S3FileSystem::ListFilesExtended(
  const std::string& directory,
  const std::function<void(duckdb::OpenFileInfo& info)>& callback,
  duckdb::optional_ptr<duckdb::FileOpener> opener,
  const duckdb::ListFilesOptions& options) {
  return List(directory, options.recursive, false, opener, callback);
}

std::unique_ptr<duckdb::MultiFileList> S3FileSystem::GlobFilesExtended(
  const std::string& path, const duckdb::FileGlobInput&,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  if (!opener) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot S3 Glob without FileOpener"));
  }
  auto config = Resolve(opener, path);
  if (config.compatibility ||
      Display(path, config).find_first_of("*[\\") == std::string::npos) {
    return std::make_unique<duckdb::SimpleMultiFileList>(
      std::vector<duckdb::OpenFileInfo>{duckdb::OpenFileInfo{path}});
  }
  const auto prefix = config.route.prefix;
  auto [object, store] = Open(path, opener, std::move(config));
  if (object.version.IsSet()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("The ", VersionName(object.version.kind),
                            " parameter cannot be used with glob patterns"));
  }
  ListTarget target{
    .store = store,
    .base = absl::StrCat(prefix, object.bucket, "/"),
    .suffix =
      object.query.empty() ? std::string{} : absl::StrCat("?", object.query),
  };
  return std::make_unique<ListingGlob>(std::move(target), std::move(object.key),
                                       opener);
}

}  // namespace irs::httpfs::s3
