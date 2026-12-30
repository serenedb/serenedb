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

#include "server/remote/files/file_system.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cstring>
#include <exception>

#include "iresearch/io/cache/external_file_cache_util.hpp"
#include "iresearch/io/files/logger.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/remote/files/settings.hpp"
#include "server/remote/files/upload.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace irs::httpfs {
namespace {

constexpr uint64_t kMinBandwidthSample = 1 << 16;

duckdb::timestamp_t Now() { return duckdb::Timestamp::GetCurrentTimestamp(); }

bool SameTag(std::string_view recorded, std::string_view current) {
  return duckdb::CacheValidation::CompareTags(recorded, current) ==
         duckdb::FileVersionMatch::SAME;
}

std::string VersionTag(const ObjectMeta& meta) {
  return meta.version.kind == VersionKind::GcsGeneration
           ? absl::StrCat(duckdb::CacheValidation::GCS_GENERATION_TAG,
                          meta.version.value)
           : meta.etag;
}

bool ChangedSinceIndexed(const RemoteHandle& handle, const ObjectMeta& meta) {
  if (!handle.indexed) {
    return false;
  }
  duckdb::CacheValidationInfo current;
  current.version_tag = VersionTag(meta);
  current.last_modified = meta.last_modified;
  current.file_size = meta.size;
  return duckdb::ExternalFileCacheUtil::ChangedSinceIndexed(*handle.indexed,
                                                            current);
}

ReadOptions Conditions(const RemoteHandle& handle) {
  const auto& read = handle.read;
  if (handle.trust.load(std::memory_order_acquire) == Trust::Dropped) {
    return {.version = &read.version};
  }
  return {.condition = read.condition,
          .condition_value = read.condition_value,
          .version = &read.version};
}

bool DropCondition(RemoteHandle& handle) {
  auto trust = Trust::Recorded;
  return handle.trust.compare_exchange_strong(trust, Trust::Dropped) ||
         trust == Trust::Dropped;
}

void Confirm(RemoteHandle& handle) {
  auto trust = Trust::Recorded;
  handle.trust.compare_exchange_strong(trust, Trust::Confirmed);
}

bool StrongETag(std::string_view etag) {
  etag = absl::StripAsciiWhitespace(etag);
  if (etag.size() < 2 || etag.front() != '"' || etag.back() != '"') {
    return false;
  }
  for (size_t i = 1; i + 1 < etag.size(); ++i) {
    const auto c = static_cast<uint8_t>(etag[i]);
    if (c <= 0x20 || c == 0x22 || c == 0x7F) {
      return false;
    }
  }
  return true;
}

class Targets {
 public:
  Targets(std::span<const duckdb::FileReadTarget> targets,
          duckdb::FileReadProgress* progress)
    : _targets{targets}, _progress{progress} {
    for (const auto& target : targets) {
      _capacity += target.size;
    }
  }

  uint64_t Capacity() const noexcept { return _capacity; }
  uint64_t Written() const noexcept { return _written; }
  bool Full() const noexcept { return _written == _capacity; }

  void Reset() noexcept {
    _index = 0;
    _offset = 0;
    _written = 0;
    _publishing = false;
  }

  void Publish() noexcept { _publishing = _progress != nullptr; }

  std::span<char> Next(uint64_t size) {
    while (_index < _targets.size() && _targets[_index].size == 0) {
      Advance();
    }
    if (_index == _targets.size()) {
      return _scratch;
    }
    const auto& target = _targets[_index];
    const auto left = std::min<uint64_t>(target.size - _offset, size);
    if (target.data && _index >= _told) {
      return {reinterpret_cast<char*>(target.data) + _offset,
              static_cast<size_t>(left)};
    }
    return {_scratch,
            static_cast<size_t>(std::min<uint64_t>(left, sizeof(_scratch)))};
  }

  void Commit(size_t size) {
    if (_index == _targets.size()) {
      if (size != 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                        ERR_MSG("Server sent back more data than expected, "
                                "`SET force_download=true` might help in this "
                                "case"));
      }
      return;
    }
    _written += size;
    _offset += size;
    if (_offset == _targets[_index].size) {
      Advance();
    }
  }

 private:
  void Advance() {
    ++_index;
    _offset = 0;
    if (_publishing && _index > _told && _index != _targets.size()) {
      _told = _index;
      _progress->Filled(_index);
    }
  }

  std::span<const duckdb::FileReadTarget> _targets;
  duckdb::FileReadProgress* _progress;
  uint64_t _capacity = 0;
  uint64_t _written = 0;
  size_t _index = 0;
  uint64_t _offset = 0;
  size_t _told = 0;
  bool _publishing = false;
  char _scratch[16 * 1024];
};

}  // namespace

std::shared_ptr<const Download::Data> Download::Find() const {
  absl::MutexLock lock{&mutex};
  return data;
}

void Download::Invalidate() {
  absl::MutexLock lock{&mutex};
  data.reset();
}

Ranges FileState::Probe() {
  if (const auto support = _support.load(std::memory_order_acquire);
      support != Ranges::Unknown) {
    return support;
  }
  absl::MutexLock lock{&_mutex};
  if (_probing) {
    duckdb::TaskScheduler::BlockingScope blocking;
    auto ready = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) { return !_probing; };
    _mutex.Await(absl::Condition{&ready});
  }
  const auto support = _support.load(std::memory_order_relaxed);
  _probing = support == Ranges::Unknown;
  return support;
}

void FileState::Resolve(Ranges result) {
  absl::MutexLock lock{&_mutex};
  _support.store(result, std::memory_order_release);
  _probing = false;
}

void FileState::Abandon() {
  absl::MutexLock lock{&_mutex};
  _probing = false;
}

std::shared_ptr<QueryState> QueryState::Get(
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  auto context = duckdb::FileOpener::TryGetClientContext(opener);
  const auto make = [] { return std::make_shared<QueryState>(); };
  return context ? sdb::ConnectionContext::Get(*context).http_state.Get(make)
                 : make();
}

std::shared_ptr<FileState> QueryState::File(const std::string& path) {
  absl::MutexLock lock{&_mutex};
  auto& state = _files[path];
  if (!state) {
    state = std::make_shared<FileState>();
  }
  return state;
}

void QueryState::Forget(const std::string& path) {
  absl::MutexLock lock{&_mutex};
  _files.erase(path);
}

void QueryState::QueryEnd() {
  for (auto* counters : {&stats, &azure}) {
    for (auto& requests : counters->requests) {
      requests.store(0, std::memory_order_relaxed);
    }
    counters->bytes_sent.store(0, std::memory_order_relaxed);
    counters->bytes_received.store(0, std::memory_order_relaxed);
  }
  stats_used.store(false, std::memory_order_relaxed);
  azure_used.store(false, std::memory_order_relaxed);
  metadata.Clear();
  absl::MutexLock lock{&_mutex};
  _files.clear();
}

void QueryState::WriteProfilingInformation(std::string* out) const {
  constexpr duckdb::idx_t kWidth = 35;
  auto line = [&](std::string_view text) {
    absl::StrAppend(out, "││", duckdb::QueryProfiler::DrawPadded(text, kWidth),
                    "││\n");
  };
  auto box = [&](std::string_view title, const http::Stats& counters,
                 size_t methods) {
    auto count = [&](http::Method method) {
      return counters.requests[static_cast<size_t>(method)].load(
        std::memory_order_relaxed);
    };
    absl::StrAppend(out, "┌─────────────────────────────────────┐\n",
                    "│┌───────────────────────────────────┐│\n");
    line(title);
    absl::StrAppend(out, "││                                   ││\n");
    line(absl::StrCat(
      "in: ", duckdb::StringUtil::BytesToHumanReadableString(
                counters.bytes_received.load(std::memory_order_relaxed))));
    line(absl::StrCat("out: ",
                      duckdb::StringUtil::BytesToHumanReadableString(
                        counters.bytes_sent.load(std::memory_order_relaxed))));
    constexpr std::pair<std::string_view, http::Method> kRows[] = {
      {"#HEAD: ", http::Method::Head},
      {"#GET: ", http::Method::Get},
      {"#PUT: ", http::Method::Put},
      {"#POST: ", http::Method::Post},
      {"#DELETE: ", http::Method::Delete},
      {"#OPTIONS: ", http::Method::Options},
      {"#PATCH: ", http::Method::Patch},
    };
    for (size_t i = 0; i != methods; ++i) {
      line(absl::StrCat(kRows[i].first, count(kRows[i].second)));
    }
    absl::StrAppend(out, "│└───────────────────────────────────┘│\n",
                    "└─────────────────────────────────────┘\n");
  };
  if (stats_used.load(std::memory_order_relaxed)) {
    box("HTTPFS HTTP Stats", stats, 7);
  }
  if (azure_used.load(std::memory_order_relaxed)) {
    box("Azure HTTP Stats", azure, 4);
  }
}

bool MetadataCache::Find(const std::string& path, ObjectMeta& meta) {
  absl::MutexLock lock{&_mutex};
  auto it = _entries.find(path);
  if (it == _entries.end()) {
    return false;
  }
  if (!_global && it->second.valid_until && Now() >= *it->second.valid_until) {
    _entries.erase(it);
    return false;
  }
  meta = it->second;
  return true;
}

void MetadataCache::Insert(const std::string& path, const ObjectMeta& meta) {
  absl::MutexLock lock{&_mutex};
  _entries[path] = meta;
}

void MetadataCache::Erase(std::string_view path) {
  absl::MutexLock lock{&_mutex};
  _entries.erase(path);
}

void MetadataCache::Clear() {
  absl::MutexLock lock{&_mutex};
  _entries.clear();
}

RemoteHandle::RemoteHandle(RemoteFileSystem& fs,
                           const duckdb::OpenFileInfo& file,
                           duckdb::FileOpenFlags flags,
                           std::shared_ptr<Store> store, std::string key)
  : duckdb::FileHandle{fs, file.path, flags},
    store{std::move(store)},
    extended{file.extended_info},
    indexed{file.Indexed()},
    key{std::move(key)} {
  if (!file.extended_info) {
    return;
  }
  const auto& listed = *file.extended_info;
  if (listed.last_modified) {
    meta.last_modified = *listed.last_modified;
  }
  if (listed.etag) {
    meta.etag = *listed.etag;
  }
  if (listed.file_size.IsValid()) {
    meta.size = listed.file_size.GetIndex();
  }
  const auto& info = listed.options;
  auto full = info.find("force_full_download");
  if (full != info.end()) {
    full_download = full->second.GetValue<bool>();
  }
  auto recorded = info.find("recorded_version");
  if (recorded != info.end() && recorded->second.GetValue<bool>()) {
    trust.store(Trust::Recorded, std::memory_order_relaxed);
  }
  initialized = listed.last_modified && listed.etag &&
                listed.file_size.IsValid() &&
                (this->path.empty() || this->path.back() != '/');
}

RemoteHandle::~RemoteHandle() {
  if (upload) {
    if (std::uncaught_exceptions() == 0) {
      try {
        upload->Finalize();
      } catch (...) {
      }
    }
    try {
      upload->Abort();
    } catch (...) {
    }
  }
  try {
    LogClose();
  } catch (...) {
  }
}

void RemoteHandle::Close() {
  if (upload) {
    auto etag = upload->Finalize();
    if (!etag.empty()) {
      meta.etag = std::move(etag);
    }
  }
  LogClose();
}

void RemoteHandle::LogClose() {
  DUCKDB_LOG_FILE_SYSTEM_CLOSE(*this);
  logger.reset();
}

RemoteFileSystem& RemoteHandle::Fs() const noexcept {
  return static_cast<RemoteFileSystem&>(file_system);
}

void RemoteHandle::Fresh(std::optional<duckdb::timestamp_t> until) {
  if (ignore_freshness || !until) {
    return;
  }
  absl::MutexLock lock{&_mutex};
  if (!_valid_until || *until < *_valid_until) {
    _valid_until = until;
  }
}

std::optional<duckdb::timestamp_t> RemoteHandle::ValidUntil() const {
  absl::MutexLock lock{&_mutex};
  return _valid_until;
}

bool RemoteHandle::Reusable() const {
  absl::MutexLock lock{&_mutex};
  return !_valid_until || Now() < *_valid_until;
}

void RemoteHandle::Sample(double seconds, uint64_t bytes, double first_byte) {
  if (!(seconds > 0)) {
    return;
  }
  absl::MutexLock lock{&_mutex};
  const auto n = _samples + 1;
  const auto alpha = std::max(0.2, 1.0 / static_cast<double>(n));
  if (first_byte > 0) {
    _latency =
      _latency <= 0 ? first_byte : alpha * first_byte + (1 - alpha) * _latency;
  }
  const auto transfer = first_byte > 0 ? seconds - first_byte : seconds;
  if (bytes >= kMinBandwidthSample && transfer > 0) {
    const auto bandwidth = static_cast<double>(bytes) / transfer;
    _bandwidth = _bandwidth <= 0 ? bandwidth
                                 : alpha * bandwidth + (1 - alpha) * _bandwidth;
  }
  _samples = n;
}

bool RemoteHandle::Estimate(duckdb::NetworkThroughputEstimate& result) const {
  absl::MutexLock lock{&_mutex};
  if (_samples == 0 || _latency <= 0 || _bandwidth <= 0) {
    return false;
  }
  result.latency_seconds = _latency;
  result.bandwidth_bytes_per_s = _bandwidth;
  return true;
}

std::shared_ptr<MetadataCache> RemoteFileSystem::GlobalCache() {
  absl::MutexLock lock{&_cache_mutex};
  if (!_global) {
    _global = std::make_shared<MetadataCache>(true);
  }
  return _global;
}

void RemoteFileSystem::Forget(std::string_view path) {
  absl::MutexLock lock{&_cache_mutex};
  if (_global) {
    _global->Erase(path);
  }
}

http::Stats* RemoteFileSystem::StatsOf(
  QueryState& query, duckdb::optional_ptr<duckdb::FileOpener>) {
  query.stats_used.store(true, std::memory_order_relaxed);
  return &query.stats;
}

bool RemoteFileSystem::ProbeWithRange(const Failure& failure) const {
  return failure.status != 404 && failure.status != 301;
}

std::unique_ptr<duckdb::FileHandle> RemoteFileSystem::OpenFileExtended(
  const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  auto handle = OpenRemote(file, flags, opener);
  if (!handle) {
    return nullptr;
  }
  handle->logger = duckdb::Logger::Of(opener);
  DUCKDB_LOG_FILE_SYSTEM_OPEN(*handle);
  return handle;
}

std::unique_ptr<RemoteHandle> RemoteFileSystem::OpenRemote(
  const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  SDB_ASSERT(flags.Compression() == duckdb::FileCompressionType::UNCOMPRESSED);
  auto handle = CreateHandle(file, flags, opener);
  if (flags.OpenForWriting() && !flags.OpenForAppending() &&
      !flags.OpenForReading()) {
    handle->overwrite = true;
  }
  Initialize(*handle, opener);
  if (handle->not_found) {
    return nullptr;
  }
  if (ChangedSinceIndexed(*handle, handle->meta)) {
    ForgetChanged(*handle);
  }
  return handle;
}

void RemoteFileSystem::Configure(
  RemoteHandle& handle, duckdb::optional_ptr<duckdb::FileOpener> opener) {
  auto context = duckdb::FileOpener::TryGetClientContext(opener);
  handle.allocator = context ? &duckdb::BufferAllocator::Get(*context)
                             : &duckdb::BufferAllocator::Get();
  handle.force_download = Setting(opener, "force_download", false);
  handle.download_threshold =
    Setting<uint64_t>(opener, "force_download_threshold", 0);
  handle.fallback_setting =
    Setting(opener, "auto_fallback_to_full_download", true);
  handle.validate_etag = !Setting(opener, "unsafe_disable_etag_checks", false);
  handle.pin_versions =
    handle.pin_versions && Setting(opener, "s3_version_id_pinning", false);
  handle.ignore_freshness =
    context &&
    duckdb::RuntimeConfig::GetConfig(*context).user_settings.IsSet(
      duckdb::EnableExternalFileCacheSetting::SettingIndex) &&
    duckdb::Settings::Get<duckdb::EnableExternalFileCacheSetting>(*context);
  if (opener) {
    duckdb::OpenFileInfo info{handle.path};
    info.extended_info = handle.extended;
    handle.ignore_freshness =
      handle.ignore_freshness ||
      duckdb::ExternalFileCacheUtil::GetCacheValidationMode(info, context) ==
        duckdb::CacheValidationMode::NO_VALIDATION;
  }
  handle.query = QueryState::Get(opener);
  handle.state = handle.query->File(handle.path);
  handle.store->MutableOptions().stats = StatsOf(*handle.query, opener);
}

void RemoteFileSystem::Adopt(RemoteHandle& handle, const ObjectMeta& meta) {
  handle.meta = meta;
  if (handle.ignore_freshness) {
    handle.meta.valid_until.reset();
  }
  handle.Fresh(handle.meta.valid_until);
  handle.initialized = true;
}

void RemoteFileSystem::Finalize(RemoteHandle& handle) {
  auto& read = handle.read;
  read = {};
  read.etag = handle.meta.etag;
  read.validate_etag = handle.validate_etag;
  read.fallback = handle.fallback && handle.fallback_setting;
  if (handle.requested.IsSet()) {
    read.version = handle.requested;
  } else if (handle.meta.version.kind == VersionKind::GcsGeneration) {
    if (read.validate_etag) {
      read.condition = Condition::Generation;
      read.condition_value = handle.meta.version.value;
      read.validate_etag = false;
    }
  } else if (handle.pin_versions) {
    read.version = handle.meta.version;
  } else if (read.validate_etag && StrongETag(read.etag)) {
    read.condition = Condition::ETag;
    read.condition_value = absl::StripAsciiWhitespace(read.etag);
  }
  if (read.version.IsSet()) {
    read.condition = Condition::None;
    read.condition_value.clear();
    if (read.version.kind == VersionKind::GcsGeneration) {
      read.validate_etag = false;
    }
  }
}

void RemoteFileSystem::Initialize(
  RemoteHandle& handle, duckdb::optional_ptr<duckdb::FileOpener> opener) {
  Configure(handle, opener);
  std::shared_ptr<MetadataCache> cache;
  if (!(handle.indexed && handle.initialized) && opener) {
    if (Setting(opener, "enable_http_metadata_cache", false)) {
      cache = GlobalCache();
    } else if (duckdb::FileOpener::TryGetClientContext(opener)) {
      cache = {handle.query, &handle.query->metadata};
    }
  }
  const bool reading = handle.flags.OpenForReading();
  bool write_cache = false;
  if (reading) {
    if ((handle.force_download || handle.full_download) &&
        !handle.metadata_only) {
      Finalize(handle);
      if (auto data = FullDownload(handle)) {
        handle.meta.size = data->meta.size;
      }
      return;
    }
    if (cache) {
      ObjectMeta meta;
      if (cache->Find(handle.path, meta) &&
          !ChangedSinceIndexed(handle, meta)) {
        Adopt(handle, meta);
        Finalize(handle);
        return;
      }
      write_cache = true;
    }
  }
  LoadMeta(handle);
  if (handle.not_found) {
    return;
  }
  Finalize(handle);
  if (reading && !handle.metadata_only && !handle.meta.directory) {
    const auto size = handle.meta.size;
    if (size == 0 || (size < handle.download_threshold) ||
        handle.full_download) {
      if (!handle.indexed) {
        handle.read.etag.clear();
        if (handle.read.condition == Condition::ETag) {
          handle.read.condition = Condition::None;
          handle.read.condition_value.clear();
        }
      }
      if (auto data = FullDownload(handle)) {
        handle.meta.size = data->meta.size;
      }
    }
  }
  if (reading && write_cache && (!handle.metadata_only || handle.meta.size) &&
      (cache->Global() || handle.Reusable())) {
    auto meta = handle.meta;
    meta.valid_until = handle.ValidUntil();
    cache->Insert(handle.path, meta);
  }
  if (cache && handle.flags.OpenForWriting()) {
    cache->Erase(handle.path);
  }
}

void RemoteFileSystem::LoadMeta(RemoteHandle& handle) {
  if (auto data = handle.state->download.Find()) {
    if (!handle.initialized) {
      Adopt(handle, data->meta);
    }
    return;
  }
  if (handle.initialized || handle.full_download) {
    return;
  }
  if (handle.overwrite) {
    handle.meta.size = 0;
    handle.initialized = true;
    return;
  }
  struct Sink {
    RemoteHandle& handle;
    ObjectMeta meta;
    duckdb::timestamp_t requested;
    char scratch[256];

    bool OnHead(const http::Head& head) {
      ReadMeta(head, meta);
      meta.version = handle.store->VersionOf(head.headers);
      meta.directory = handle.store->Directory(handle.key, head.headers);
      meta.valid_until =
        FreshUntil(head.headers, requested, handle.store->Options());
      return true;
    }
    std::span<char> Body(uint64_t) { return scratch; }
    void Commit(size_t) {}
  } sink{handle, {}, Now()};
  Call call{.method = http::Method::Head, .op = Op::Head, .key = handle.key};
  if (handle.requested.IsSet()) {
    handle.store->Select(call, {.version = &handle.requested});
  }
  Failure failure;
  if (handle.store->Execute(call, sink, failure)) {
    if (!handle.pin_versions &&
        sink.meta.version.kind == VersionKind::S3VersionId) {
      sink.meta.version = {};
    }
    if (sink.meta.ranges) {
      handle.state->Resolve(Ranges::Supported);
    }
    Adopt(handle, sink.meta);
    return;
  }
  const auto& flags = handle.flags;
  if (failure.status == 404 && flags.ReturnNullIfNotExists()) {
    handle.not_found = true;
    return;
  }
  if (failure.status == 404 && flags.OpenForWriting()) {
    if (!flags.CreateFileIfNotExists() && !flags.OverwriteExistingFile()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_FILE),
        ERR_MSG(
          "Unable to open URL \"", handle.path,
          "\" for writing: file does not exist and CREATE flag is not set"));
    }
    handle.meta.size = 0;
    handle.initialized = true;
    return;
  }
  if (flags.OpenForReading() && failure.Received() && ProbeWithRange(failure)) {
    Probe(handle);
    return;
  }
  handle.store->Throw(call, failure);
}

void RemoteFileSystem::Probe(RemoteHandle& handle) {
  struct Sink {
    RemoteHandle& handle;
    ObjectMeta meta;
    duckdb::timestamp_t requested;
    bool unsupported = false;
    char scratch[16];

    bool OnHead(const http::Head& head) {
      ReadMeta(head, meta);
      meta.version = handle.store->VersionOf(head.headers);
      meta.valid_until =
        FreshUntil(head.headers, requested, handle.store->Options());
      if (head.status == 200 && head.content_length &&
          *head.content_length != 2 && handle.fallback &&
          handle.fallback_setting) {
        unsupported = true;
        return false;
      }
      return true;
    }
    std::span<char> Body(uint64_t) { return scratch; }
    void Commit(size_t) {}
  } sink{handle, {}, Now()};
  Call call{.method = http::Method::Get,
            .op = Op::Get,
            .key = handle.key,
            .expected_bytes = 2};
  call.headers.Set("Range", "bytes=0-1");
  Failure failure;
  const bool ok = handle.store->Execute(call, sink, failure);
  if (sink.unsupported) {
    handle.full_download = true;
    handle.state->Resolve(Ranges::Unsupported);
    return;
  }
  if (ok) {
    Adopt(handle, sink.meta);
    return;
  }
  if (failure.status == 404 && handle.flags.ReturnNullIfNotExists()) {
    handle.not_found = true;
    return;
  }
  handle.store->Throw(call, failure);
}

void RemoteFileSystem::ForgetChanged(const RemoteHandle& handle) {
  Forget(handle.path);
  if (handle.indexed) {
    duckdb::ExternalFileCacheUtil::ThrowChangedSinceIndexed(
      handle.path, handle.indexed->indexed_by);
  }
}

void RemoteFileSystem::Check(RemoteHandle& handle, const http::Head& head) {
  const auto& read = handle.read;
  const std::string* expected = nullptr;
  if (read.version.kind == VersionKind::GcsGeneration) {
    expected = &read.version.value;
  } else if (read.condition == Condition::Generation) {
    expected = &read.condition_value;
  }
  if (expected) {
    Version actual;
    try {
      actual = handle.store->VersionOf(head.headers);
    } catch (...) {
      Forget(handle.path);
      throw;
    }
    if (actual.IsSet() && (actual.kind != VersionKind::GcsGeneration ||
                           actual.value != *expected)) {
      ForgetChanged(handle);
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                      ERR_MSG("GCS generation on reading file \"", handle.path,
                              "\" was initially ", *expected,
                              " and now it returned ", actual.value));
    }
    return;
  }
  if (handle.indexed && read.etag.empty()) {
    duckdb::CacheValidationInfo current;
    if (auto modified = head.headers.Find("Last-Modified")) {
      ParseHttpDate(*modified, current.last_modified);
    }
    if (duckdb::ExternalFileCacheUtil::ChangedSinceIndexed(*handle.indexed,
                                                           current)) {
      ForgetChanged(handle);
    }
  }
  if (!read.validate_etag || read.etag.empty() ||
      handle.trust.load(std::memory_order_acquire) == Trust::Dropped) {
    return;
  }
  auto etag = head.headers.Find("ETag");
  if (!etag || etag->empty()) {
    return;
  }
  if (SameTag(read.etag, *etag)) {
    Confirm(handle);
    return;
  }
  if (DropCondition(handle)) {
    return;
  }
  ForgetChanged(handle);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
    ERR_MSG("ETag on reading file \"", handle.path, "\" was initially ",
            read.etag, " and now it returned ", *etag,
            ", this likely means the remote file has changed.\nFor parquet or "
            "similar single table sources, consider retrying the query, for "
            "persistent FileHandles such as databases consider `DETACH` and "
            "re-`ATTACH` \nYou can disable checking etags via `SET "
            "unsafe_disable_etag_checks = true;`"));
}

void RemoteFileSystem::CheckCached(RemoteHandle& handle,
                                   const Download::Data& data) {
  const auto& read = handle.read;
  const auto& actual = data.meta.version;
  bool version = true;
  if (read.version.kind == VersionKind::GcsGeneration && actual.IsSet()) {
    version = actual == read.version;
  } else if (read.condition == Condition::Generation) {
    version = actual.kind == VersionKind::GcsGeneration &&
              actual.value == read.condition_value;
  }
  const bool etag = !read.validate_etag || read.etag.empty() ||
                    data.meta.etag.empty() ||
                    SameTag(read.etag, data.meta.etag) || DropCondition(handle);
  if (!version || !etag) {
    ForgetChanged(handle);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
      ERR_MSG("Cached contents of file \"", handle.path,
              "\" do not match the version captured when it was opened"));
  }
}

void RemoteFileSystem::ConditionFailed(RemoteHandle& handle) {
  ForgetChanged(handle);
  const auto& read = handle.read;
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
    ERR_MSG(read.condition == Condition::ETag ? "ETag" : "Object version",
            " on reading file \"", handle.path,
            "\" changed after it was opened: the server rejected ",
            read.condition_value));
}

std::shared_ptr<const Download::Data> RemoteFileSystem::FullDownload(
  RemoteHandle& handle) {
  auto& download = handle.state->download;
  while (true) {
    std::shared_ptr<const Download::Data> ready;
    {
      absl::MutexLock lock{&download.mutex};
      auto idle = [&]() ABSL_SHARED_LOCKS_REQUIRED(download.mutex) {
        return !download.running;
      };
      if (!idle()) {
        duckdb::TaskScheduler::BlockingScope blocking;
        download.mutex.Await(absl::Condition{&idle});
      }
      ready = download.data;
      if (!ready) {
        download.running = true;
      }
    }
    if (ready) {
      CheckCached(handle, *ready);
      if (!handle.initialized) {
        Adopt(handle, ready->meta);
      }
      return ready;
    }
    absl::Cleanup done = [&] {
      absl::MutexLock lock{&download.mutex};
      download.running = false;
    };
    struct Sink {
      RemoteFileSystem& fs;
      RemoteHandle& handle;
      duckdb::AllocatedData bytes;
      uint64_t capacity = 0;
      uint64_t size = 0;
      ObjectMeta meta;
      duckdb::timestamp_t requested;

      bool OnHead(const http::Head& head) {
        fs.Check(handle, head);
        ReadMeta(head, meta);
        meta.version = handle.store->VersionOf(head.headers);
        meta.valid_until =
          FreshUntil(head.headers, requested, handle.store->Options());
        handle.Fresh(meta.valid_until);
        size = 0;
        capacity = 0;
        bytes.Reset();
        if (head.content_length && *head.content_length != 0) {
          Grow(*head.content_length);
        }
        return true;
      }
      void Grow(uint64_t wanted) {
        auto grown = handle.allocator->Allocate(wanted);
        if (size != 0) {
          std::memcpy(grown.get(), bytes.get(), size);
        }
        bytes = std::move(grown);
        capacity = wanted;
      }
      std::span<char> Body(uint64_t left) {
        if (size == capacity) {
          Grow(left == http::kUnknownSize
                 ? std::max<uint64_t>(capacity * 2, 1 << 20)
                 : size + left);
        }
        return {reinterpret_cast<char*>(bytes.get()) + size,
                static_cast<size_t>(capacity - size)};
      }
      void Commit(size_t n) { size += n; }
    } sink{*this, handle, {}, 0, 0, {}, Now()};
    Call call{.method = http::Method::Get,
              .op = Op::Get,
              .key = handle.key,
              .expected_bytes = handle.meta.size};
    const auto conditions = Conditions(handle);
    handle.store->Select(call, conditions);
    Failure failure;
    if (!handle.store->Execute(call, sink, failure)) {
      if (failure.status == 412 && conditions.condition != Condition::None) {
        if (DropCondition(handle)) {
          continue;
        }
        ConditionFailed(handle);
      }
      if (!handle.initialized && handle.flags.ReturnNullIfNotExists() &&
          failure.status == 404) {
        handle.not_found = true;
        return nullptr;
      }
      if (failure.status == 404) {
        Forget(handle.path);
      }
      handle.store->Throw(call, failure);
    }
    if (conditions.condition != Condition::None) {
      Confirm(handle);
    }
    auto& meta = sink.meta;
    meta.size = sink.size;
    if (!meta.version.IsSet()) {
      if (handle.read.version.IsSet()) {
        meta.version = handle.read.version;
      } else if (handle.read.condition == Condition::Generation) {
        meta.version = {VersionKind::GcsGeneration,
                        handle.read.condition_value};
      }
    }
    if (meta.etag.empty() && handle.read.condition == Condition::ETag) {
      meta.etag = handle.read.condition_value;
    }
    if (!handle.initialized) {
      Adopt(handle, meta);
    }
    auto data = std::make_shared<const Download::Data>(
      Download::Data{std::move(sink.bytes), std::move(meta)});
    absl::MutexLock lock{&download.mutex};
    download.data = data;
    return data;
  }
}

bool RemoteFileSystem::TryRange(RemoteHandle& handle,
                                std::span<const duckdb::FileReadTarget> targets,
                                uint64_t location,
                                duckdb::FileReadProgress* progress) {
  auto& state = *handle.state;
  const bool coordinate = handle.read.fallback;
  const auto support = coordinate ? state.Probe() : Ranges::Supported;
  if (support == Ranges::Unsupported) {
    return false;
  }
  bool prober = support == Ranges::Unknown;
  absl::Cleanup abandon = [&] {
    if (prober) {
      state.Abandon();
    }
  };
  struct Sink {
    RemoteFileSystem& fs;
    RemoteHandle& handle;
    Targets targets;
    duckdb::timestamp_t requested;
    http::Clock::time_point started;
    http::Clock::time_point first_byte;
    bool unsupported = false;
    bool coordinate;

    bool OnHead(const http::Head& head) {
      first_byte = http::Clock::now();
      targets.Reset();
      fs.Check(handle, head);
      handle.Fresh(
        FreshUntil(head.headers, requested, handle.store->Options()));
      if (head.content_length && *head.content_length != targets.Capacity()) {
        unsupported = true;
        if (coordinate) {
          handle.state->Resolve(Ranges::Unsupported);
        }
        return false;
      }
      if (head.status == 206) {
        targets.Publish();
      }
      return true;
    }
    std::span<char> Body(uint64_t size) { return targets.Next(size); }
    void Commit(size_t size) { targets.Commit(size); }
  } sink{
    *this, handle,    Targets{targets, progress}, Now(), http::Clock::now(), {},
    false, coordinate};
  const auto capacity = sink.targets.Capacity();
  Call call;
  const auto prepare = [&] {
    call = {.method = http::Method::Get,
            .op = Op::Get,
            .key = handle.key,
            .expected_bytes = capacity};
    call.headers.Set(
      "Range", absl::StrCat("bytes=", location, "-", location + capacity - 1));
    const auto conditions = Conditions(handle);
    handle.store->Select(call, conditions);
    return conditions.condition;
  };
  auto condition = prepare();
  Failure failure;
  bool ok = handle.store->Execute(call, sink, failure);
  if (!ok && !sink.unsupported && failure.status == 412 &&
      condition != Condition::None && DropCondition(handle)) {
    condition = prepare();
    ok = handle.store->Execute(call, sink, failure);
  }
  if (sink.unsupported) {
    if (handle.read.fallback) {
      prober = false;
      return false;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_ERROR),
      ERR_MSG("Content-Length from server mismatches requested range, server "
              "may not support range requests. You can try to resolve this by "
              "enabling `SET force_download=true`"));
  }
  if (!ok) {
    if (failure.status == 412 && condition != Condition::None) {
      ConditionFailed(handle);
    }
    if (failure.status == 404) {
      Forget(handle.path);
    }
    handle.store->Throw(call, failure);
  }
  if (condition != Condition::None) {
    Confirm(handle);
  }
  if (!sink.targets.Full()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
      ERR_MSG("Short read for HTTP GET to '", handle.store->Display(handle.key),
              "': requested range bytes=", location, "-",
              location + capacity - 1, " (", capacity, " bytes), but received ",
              sink.targets.Written(), " bytes"));
  }
  if (prober) {
    state.Resolve(Ranges::Supported);
    prober = false;
  }
  const auto now = http::Clock::now();
  const auto seconds =
    std::chrono::duration<double>(now - sink.started).count();
  const auto first =
    std::chrono::duration<double>(sink.first_byte - sink.started).count();
  handle.Sample(seconds, capacity, first);
  return true;
}

void RemoteFileSystem::ReadAt(RemoteHandle& handle,
                              std::span<const duckdb::FileReadTarget> targets,
                              uint64_t location,
                              duckdb::FileReadProgress* progress) {
  uint64_t size = 0;
  for (const auto& target : targets) {
    size += target.size;
  }
  if (size == 0) {
    return;
  }
  if (size > std::numeric_limits<uint64_t>::max() - location) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("HTTP read range overflow for file \"", handle.path, "\""));
  }
  auto from_cache = [&](const Download::Data& data) {
    CheckCached(handle, data);
    if (data.meta.size < location + size) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("Cached file length can't satisfy the requested Read. You can "
                "try to resolve this by enabling `SET force_download=true`"));
    }
    duckdb::FileReadTargetWriter writer{targets, progress};
    writer.Publish();
    writer.Write(data.bytes.get() + location, size);
  };
  if (auto data = handle.state->download.Find()) {
    from_cache(*data);
  } else if (!TryRange(handle, targets, location, progress)) {
    if (handle.logger) {
      DUCKDB_LOG_WARNING(
        handle.logger,
        "Falling back to full file download for file '%s': the server does "
        "not support HTTP range requests. Performance and memory usage are "
        "potentially degraded.",
        handle.path);
    }
    const auto reported = handle.meta.size;
    auto data = FullDownload(handle);
    if (data->meta.size != reported) {
      handle.state->download.Invalidate();
      handle.query->Forget(handle.path);
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FDW_ERROR),
        ERR_MSG("The size reported by HEAD for '", handle.path, "' was ",
                reported, " bytes, but the full GET downloaded ",
                data->meta.size,
                " bytes. You can try to resolve this by enabling `SET "
                "force_download=true`"));
    }
    from_cache(*data);
  }
  DUCKDB_LOG_FILE_SYSTEM_READ(handle, static_cast<int64_t>(size), location);
}

void RemoteFileSystem::Read(duckdb::FileHandle& handle, void* buffer,
                            int64_t nr_bytes, duckdb::idx_t location) {
  auto& remote = irs::utils::downCast<RemoteHandle>(handle);
  if (remote.read_buffer_size != 0 && nr_bytes > 0 &&
      !remote.flags.RequireParallelAccess() && !remote.flags.DirectIO()) {
    ReadBuffered(remote, static_cast<char*>(buffer),
                 static_cast<uint64_t>(nr_bytes), location);
    return;
  }
  const duckdb::FileReadTarget target{static_cast<duckdb::data_ptr_t>(buffer),
                                      static_cast<duckdb::idx_t>(nr_bytes)};
  ReadAt(remote, {&target, 1}, location, nullptr);
}

void RemoteFileSystem::ReadBuffered(RemoteHandle& handle, char* out,
                                    uint64_t size, uint64_t location) {
  absl::MutexLock lock{&handle.buffer_mutex};
  for (uint64_t done = 0; done < size;) {
    const auto position = location + done;
    if (position >= handle.buffer_start && position < handle.buffer_end) {
      const auto count = std::min(handle.buffer_end - position, size - done);
      std::memcpy(out + done,
                  handle.read_buffer.get() + (position - handle.buffer_start),
                  count);
      done += count;
      continue;
    }
    const auto length = handle.meta.size;
    const auto fill = position < length
                        ? std::min(handle.read_buffer_size, length - position)
                        : 0;
    if (size - done >= fill) {
      const duckdb::FileReadTarget target{
        reinterpret_cast<duckdb::data_ptr_t>(out + done), size - done};
      ReadAt(handle, {&target, 1}, position, nullptr);
      return;
    }
    if (!handle.read_buffer) {
      handle.read_buffer =
        std::make_unique_for_overwrite<char[]>(handle.read_buffer_size);
    }
    const duckdb::FileReadTarget target{
      reinterpret_cast<duckdb::data_ptr_t>(handle.read_buffer.get()), fill};
    ReadAt(handle, {&target, 1}, position, nullptr);
    handle.buffer_start = position;
    handle.buffer_end = position + fill;
  }
}

void RemoteFileSystem::ReadScattered(
  duckdb::FileHandle& handle, std::span<const duckdb::FileReadTarget> targets,
  duckdb::idx_t location) {
  ReadAt(irs::utils::downCast<RemoteHandle>(handle), targets, location,
         nullptr);
}

void RemoteFileSystem::ReadStreamed(
  duckdb::FileHandle& handle, std::span<const duckdb::FileReadTarget> targets,
  duckdb::idx_t location, duckdb::FileReadProgress& progress) {
  ReadAt(irs::utils::downCast<RemoteHandle>(handle), targets, location,
         &progress);
}

int64_t RemoteFileSystem::Read(duckdb::FileHandle& handle, void* buffer,
                               int64_t nr_bytes) {
  auto& remote = irs::utils::downCast<RemoteHandle>(handle);
  absl::MutexLock lock{&remote.cursor_mutex};
  const auto length = remote.meta.size;
  if (nr_bytes <= 0 || remote.cursor >= length) {
    return 0;
  }
  const auto size =
    std::min<uint64_t>(length - remote.cursor, static_cast<uint64_t>(nr_bytes));
  Read(handle, buffer, static_cast<int64_t>(size), remote.cursor);
  remote.cursor += size;
  return static_cast<int64_t>(size);
}

void RemoteFileSystem::Write(duckdb::FileHandle& handle, void* buffer,
                             int64_t nr_bytes, duckdb::idx_t location) {
  if (nr_bytes < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Write size cannot be negative"));
  }
  WriteAt(irs::utils::downCast<RemoteHandle>(handle),
          static_cast<duckdb::const_data_ptr_t>(buffer),
          static_cast<uint64_t>(nr_bytes), location, 0, nullptr);
}

int64_t RemoteFileSystem::Write(duckdb::FileHandle& handle, void* buffer,
                                int64_t nr_bytes) {
  auto& remote = irs::utils::downCast<RemoteHandle>(handle);
  uint64_t location = 0;
  {
    absl::MutexLock lock{&remote.cursor_mutex};
    location = remote.cursor;
  }
  Write(handle, buffer, nr_bytes, location);
  return nr_bytes;
}

void RemoteFileSystem::WriteHeld(duckdb::FileHandle& handle,
                                 duckdb::data_ptr_t buffer,
                                 duckdb::idx_t nr_bytes, duckdb::idx_t location,
                                 uint32_t crc32c,
                                 std::unique_ptr<duckdb::FileWriteHold> hold) {
  WriteAt(irs::utils::downCast<RemoteHandle>(handle), buffer, nr_bytes,
          location, crc32c, std::move(hold));
}

void RemoteFileSystem::WriteAt(RemoteHandle& handle,
                               duckdb::const_data_ptr_t data, uint64_t size,
                               uint64_t location, uint32_t crc32c,
                               std::unique_ptr<duckdb::FileWriteHold> hold) {
  if (!handle.flags.OpenForWriting() || !handle.upload) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Writing to '", handle.path, "' is not supported"));
  }
  auto claim = handle.upload->Write(data, size, location,
                                    absl::crc32c_t{crc32c}, std::move(hold));
  {
    absl::MutexLock lock{&handle.cursor_mutex};
    handle.cursor = std::max(handle.cursor, location + size);
    handle.meta.size = std::max(handle.meta.size, location + size);
  }
  claim.Finish();
  DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, size, location);
}

void RemoteFileSystem::FileSync(duckdb::FileHandle& handle) {
  auto& remote = irs::utils::downCast<RemoteHandle>(handle);
  if (!remote.upload) {
    return;
  }
  auto etag = remote.upload->Commit();
  if (!etag.empty()) {
    remote.meta.etag = std::move(etag);
  }
}

void RemoteFileSystem::AbortFileWrite(duckdb::FileHandle& handle) {
  auto& remote = irs::utils::downCast<RemoteHandle>(handle);
  if (remote.upload) {
    remote.upload->Abort();
  }
  remote.LogClose();
}

duckdb::FileWriteMode RemoteFileSystem::GetWriteMode(
  duckdb::FileHandle& handle) {
  return irs::utils::downCast<RemoteHandle>(handle).upload
           ? duckdb::FileWriteMode::CONCURRENT_SEQUENTIAL
           : duckdb::FileSystem::GetWriteMode(handle);
}

int64_t RemoteFileSystem::GetFileSize(duckdb::FileHandle& handle) {
  return static_cast<int64_t>(
    irs::utils::downCast<RemoteHandle>(handle).meta.size);
}

duckdb::timestamp_t RemoteFileSystem::GetLastModifiedTime(
  duckdb::FileHandle& handle) {
  return irs::utils::downCast<RemoteHandle>(handle).meta.last_modified;
}

std::string RemoteFileSystem::GetVersionTag(duckdb::FileHandle& handle) {
  return VersionTag(irs::utils::downCast<RemoteHandle>(handle).meta);
}

std::optional<duckdb::timestamp_t> RemoteFileSystem::GetCacheValidUntil(
  duckdb::FileHandle& handle) {
  auto until = irs::utils::downCast<RemoteHandle>(handle).ValidUntil();
  return until ? std::optional<duckdb::timestamp_t>{*until}
               : std::optional<duckdb::timestamp_t>{};
}

duckdb::FileType RemoteFileSystem::GetFileType(duckdb::FileHandle& handle) {
  return irs::utils::downCast<RemoteHandle>(handle).meta.directory
           ? duckdb::FileType::FILE_TYPE_DIR
           : duckdb::FileType::FILE_TYPE_REGULAR;
}

duckdb::FileMetadata RemoteFileSystem::Stats(duckdb::FileHandle& handle) {
  auto& remote = irs::utils::downCast<RemoteHandle>(handle);
  duckdb::FileMetadata metadata;
  metadata.file_size = static_cast<int64_t>(remote.meta.size);
  metadata.last_modification_time = remote.meta.last_modified;
  metadata.file_type = GetFileType(handle);
  metadata.cache_valid_until = GetCacheValidUntil(handle);
  metadata.version_tag = GetVersionTag(handle);
  return metadata;
}

void RemoteFileSystem::Seek(duckdb::FileHandle& handle,
                            duckdb::idx_t location) {
  auto& remote = irs::utils::downCast<RemoteHandle>(handle);
  absl::MutexLock lock{&remote.cursor_mutex};
  remote.cursor = location;
}

duckdb::idx_t RemoteFileSystem::SeekPosition(duckdb::FileHandle& handle) {
  auto& remote = irs::utils::downCast<RemoteHandle>(handle);
  absl::MutexLock lock{&remote.cursor_mutex};
  return remote.cursor;
}

bool RemoteFileSystem::TryGetNetworkThroughput(
  duckdb::FileHandle& handle, duckdb::NetworkThroughputEstimate& result) {
  return irs::utils::downCast<RemoteHandle>(handle).Estimate(result);
}

duckdb::FileExistence RemoteFileSystem::TryFileExists(
  const std::string& path, duckdb::optional_ptr<duckdb::FileOpener> opener,
  duckdb::optional_ptr<irs::pg::SqlErrorData> error) {
  try {
    duckdb::OpenFileInfo file{path};
    auto handle =
      CreateHandle(file,
                   duckdb::FileFlags::FILE_FLAGS_READ |
                     duckdb::FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS,
                   opener);
    handle->metadata_only = true;
    Initialize(*handle, opener);
    return handle->not_found || handle->meta.directory
             ? duckdb::FileExistence::MISSING
             : duckdb::FileExistence::EXISTS;
  } catch (const SqlError& ex) {
    return ClassifyExistenceFailure(ex, error);
  }
}

}  // namespace irs::httpfs
