////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/storage/external_file_cache/caching_file_system.hpp"

#include <chrono>

#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/file_name_extensions.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/memory_mapped_file.hpp"
#include "iresearch/formats/row_input.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache_util.hpp"

namespace duckdb {
namespace {

FileBufferHandleGroup OnePin(FilePin pin) {
  std::vector<FilePin> pins;
  pins.push_back(std::move(pin));
  return FileBufferHandleGroup(std::move(pins));
}

}  // namespace

//===----------------------------------------------------------------------===//
// CachingFileSystem
//===----------------------------------------------------------------------===//

CachingFileSystem::CachingFileSystem(FileSystem& file_system_p)
  : file_system(file_system_p) {}

CachingFileSystem::~CachingFileSystem() = default;

CachingFileSystem CachingFileSystem::Get(ClientContext& context) {
  return CachingFileSystem(FileSystem::GetFileSystem(context));
}

std::unique_ptr<CachingFileHandle> CachingFileSystem::OpenFile(
  const OpenFileInfo& path, const FileOpenFlags& flags,
  optional_ptr<FileOpener> opener) {
  return std::make_unique<CachingFileHandle>(QueryContext(), *this, path, flags,
                                             opener);
}

std::unique_ptr<CachingFileHandle> CachingFileSystem::OpenFile(
  QueryContext context, const OpenFileInfo& path, const FileOpenFlags& flags,
  optional_ptr<FileOpener> opener) {
  return std::make_unique<CachingFileHandle>(context, *this, path, flags,
                                             opener);
}

bool CachingFileSystem::ShouldCacheFile(const std::string& path) {
  if (FileSystem::IsRemoteFile(path)) {
    return true;
  }
  // Local files are not cached: the OS page cache already serves repeated reads
  return Settings::Get<CacheLocalFilesSetting>(irs::Runtime::Get().Config());
}

//===----------------------------------------------------------------------===//
// CachingFileHandle
//===----------------------------------------------------------------------===//

CachingFileHandle::CachingFileHandle(QueryContext context,
                                     CachingFileSystem& caching_file_system_p,
                                     const OpenFileInfo& path_p,
                                     FileOpenFlags flags_p,
                                     optional_ptr<FileOpener> opener_p)
  : context(context),
    file_system(caching_file_system_p.file_system),
    path(path_p),
    flags(std::move(flags_p)),
    opener(opener_p),
    validate(ExternalFileCacheUtil::GetCacheValidationMode(
      path_p, context.Valid() ? context.GetClientContext()
                              : FileOpener::TryGetClientContext(opener_p))),
    position(0) {
  // If caching is disabled, or if we must validate cache entries, we always
  // have to open the file
  const auto& mode = ReadCompression(path, flags);
  const auto name_length =
    mode.IsAutoDetect()
      ? optional_idx(FileNameForRead(path.path, context).size())
      : optional_idx();
  bool known =
    !mode.IsCompressed() && CacheAllowed() && !Validate() &&
    irs::Runtime::Get().FileCache().TryGetFile(path.path, info) &&
    (!mode.IsAutoDetect() || info.auto_detected_name_length == name_length);
  const auto indexed = path.Indexed();
  if (known && indexed &&
      ExternalFileCacheUtil::ChangedSinceIndexed(*indexed, info.validation)) {
    validate = CacheValidationMode::VALIDATE_ALL;
    info = {};
    known = false;
  }
  if (!known) {
    const auto observed_at = Timestamp::GetCurrentTimestamp();
    auto handle = GetFileHandle();
    anonymous_input = handle->IsAnonymousInput();
    cache_raw_bytes =
      handle->GetFileCompressionType().IsUncompressed() && !anonymous_input;
    info.auto_detected_name_length = name_length;
    // Snapshot the metadata with a single Stats call, avoiding repeated
    // metadata lookups (e.g., fstat)
    info.validation = ExternalFileCacheUtil::GetValidationInfo(handle->Stats());
    info.validation.observed_at = observed_at;
    info.can_seek = handle->CanSeek();
    info.on_disk = handle->OnDiskFile();
  }
  {
    absl::MutexLock guard(file_handle_mutex);
    cache_valid_until = info.validation.cache_valid_until;
  }
  if (StripForceFullDownloadIfPresent()) {
    Read(GetFileSize(), 0);
  }
}

CachingFileHandle::~CachingFileHandle() = default;

bool CachingFileHandle::StripForceFullDownloadIfPresent() {
  auto& extended_info_p = path.extended_info;
  if (!extended_info_p) {
    return false;
  }

  auto& extended_info = *extended_info_p;
  bool force_full_download;
  if (!extended_info.TryGetOption("force_full_download", force_full_download)) {
    return false;
  }

  //! We do have 'force_full_download' - strip it
  auto new_extended_info = std::make_shared<ExtendedOpenFileInfo>();
  *new_extended_info = extended_info;
  new_extended_info->options.erase("force_full_download");
  if (!new_extended_info->file_size.IsValid()) {
    new_extended_info->file_size = GetFileSize();
  }
  path.extended_info = new_extended_info;
  return force_full_download;
}

bool CachingFileHandle::CacheAllowed() const {
  return cache_raw_bytes && info.can_seek &&
         CachingFileSystem::ShouldCacheFile(path.path) &&
         irs::Runtime::Get().FileCache().IsEnabled();
}

std::shared_ptr<FileHandle> CachingFileHandle::GetFileHandle() {
  absl::MutexLock guard(file_handle_mutex);
  if (file_handle) {
    return file_handle;
  }

  // The cache reads blocks in parallel through one FileHandle. Request parallel
  // access on it to avoid races in implementations that require explicit opt-in
  // for concurrent pread-style access (e.g., HTTPFS).
  auto internal_flags = flags | FileFlags::FILE_FLAGS_PARALLEL_ACCESS;
  internal_flags.SetCachingMode(CachingMode::NO_CACHING);
  file_handle = file_system.OpenFile(path, internal_flags, opener);
  return file_handle;
}

std::shared_ptr<InputFile> CachingFileHandle::GetInputFile() {
  if (!CacheAllowed()) {
    return nullptr;
  }
  std::shared_ptr<InputFile> file;
  std::optional<timestamp_t> deadline;
  {
    absl::MutexLock guard(file_handle_mutex);
    file = cached_file;
    deadline = cache_valid_until;
  }
  if (!file) {
    auto current = info;
    current.validation.cache_valid_until = deadline;
    auto& cache = irs::Runtime::Get().FileCache();
    if (current.validation.IsCacheReuseProhibited() ||
        (Validate() && !deadline &&
         !CacheValidation::HasValidationMetadata(current.validation))) {
      cache.ForgetFile(path.path);
      return nullptr;
    }
    std::shared_ptr<FileHandle> source;
    {
      absl::MutexLock guard(file_handle_mutex);
      source = file_handle;
    }
    file = cache.OpenFile(path.path, current, Validate(), std::move(source));
    absl::MutexLock guard(file_handle_mutex);
    if (!cached_file) {
      cached_file = file;
    }
    file = cached_file;
  }
  const auto& cached = file->Info().validation;
  if (cached.IsExpired() || file->Blocks().Expired()) {
    return nullptr;
  }
  return file;
}

FileBufferHandleGroup CachingFileHandle::ReadUncached(idx_t nr_bytes,
                                                      idx_t location) {
  auto buf = ExternalFileCache::AllocateUncached(nr_bytes);
  auto handle = GetFileHandle();
  const auto read_start = std::chrono::steady_clock::now();
  handle->Read(context, buf.GetDataMutable(), nr_bytes, location);
  if (auto valid_until = handle->file_system.GetCacheValidUntil(*handle)) {
    const absl::MutexLock guard(file_handle_mutex);
    CacheValidation::TightenDeadline(cache_valid_until, valid_until);
  }
  RecordReadThroughput(
    std::chrono::duration<double>(std::chrono::steady_clock::now() - read_start)
      .count(),
    nr_bytes);
  return OnePin(std::move(buf));
}

void CachingFileHandle::Map() {
  auto client = context.GetClientContext();
  if (!client || CacheAllowed() || !OnDiskFile()) {
    return;
  }
  auto mapping = MapForReading(*client, path.path, true, GetFileSize(), 0);
  if (mapping) {
    rows = std::make_shared<MappedRowSource>(
      std::shared_ptr<MemoryMappedFile>(std::move(mapping)), *client, nullptr);
  }
}

FileBufferHandleGroup CachingFileHandle::PinMapped(idx_t nr_bytes,
                                                   idx_t location) {
  const auto& mapping = rows->Mapping();
  const auto data = mapping->GetData(location, nr_bytes);
  GetFileHandle()->ReadInPlace(context, nr_bytes, location);
  std::vector<FilePin> pins;
  pins.emplace_back(
    std::make_shared<MappedRange>(mapping, location, location + nr_bytes), data,
    nr_bytes);
  return FileBufferHandleGroup(std::move(pins));
}

int64_t CachingFileHandle::ReadSequential(void* buffer, idx_t nr_bytes) {
  auto count = GetFileHandle()->Read(context, buffer, nr_bytes);
  position += NumericCast<idx_t>(count);
  return count;
}

FileBufferHandleGroup CachingFileHandle::ReadMapped(idx_t nr_bytes,
                                                    idx_t location) {
  const auto& mapping = rows->Mapping();
  if (!mapping->IsCached(location, nr_bytes)) {
    mapping->Populate(location, nr_bytes);
  }
  return PinMapped(nr_bytes, location);
}

std::optional<FileBufferHandleGroup> CachingFileHandle::TryReadResident(
  idx_t nr_bytes, idx_t location) {
  mapped.Call([this] { Map(); });
  if (rows) {
    if (!rows->Mapping()->IsCached(location, nr_bytes)) {
      return std::nullopt;
    }
    return PinMapped(nr_bytes, location);
  }
  if (CacheAllowed()) {
    return std::nullopt;
  }
  auto buf = ExternalFileCache::AllocateUncached(nr_bytes);
  if (!GetFileHandle()->TryReadWithoutWaiting(context, buf.GetDataMutable(),
                                              nr_bytes, location)) {
    return std::nullopt;
  }
  return OnePin(std::move(buf));
}

FileBufferHandleGroup CachingFileHandle::Read(const idx_t nr_bytes,
                                              const idx_t location) {
  if (!CanSeek()) {
    throw IOException("Positional read requires a seekable file: %s",
                      path.path);
  }
  if (nr_bytes == 0) {
    return FileBufferHandleGroup();
  }
  mapped.Call([this] { Map(); });
  if (rows) {
    return ReadMapped(nr_bytes, location);
  }
  auto file = GetInputFile();
  if (!file) {
    return ReadUncached(nr_bytes, location);
  }
  if (location >= file->GetSize()) {
    return FileBufferHandleGroup();
  }
  auto& cache = irs::Runtime::Get().FileCache();
  std::vector<FilePin> pins;
  if (!file->HasSource()) {
    pins = cache.TryPinRange(*file, location, nr_bytes);
    if (pins.empty()) {
      file->SetSource(GetFileHandle());
    }
  }
  if (pins.empty()) {
    pins = cache.PinRangeOfWhole(*file, location, nr_bytes);
  }
  if (file->ReuseForbidden()) {
    cache.ForbidReuse(*file);
    absl::MutexLock guard(file_handle_mutex);
    cached_file.reset();
    cache_valid_until = timestamp_t::ninfinity();
  }
  return FileBufferHandleGroup(std::move(pins));
}

bool CachingFileHandle::ReadAhead(const idx_t nr_bytes, const idx_t location) {
  auto file = GetInputFile();
  if (!file || file->IsUnbacked()) {
    return false;
  }
  const auto size = file->GetSize();
  if (location >= size || nr_bytes == 0) {
    return true;
  }
  const auto count = std::min(nr_bytes, size - location);
  if (!file->HasSource()) {
    if (file->GetCache().IsHeld(*file, location, count)) {
      return true;
    }
    file->SetSource(GetFileHandle());
  }
  file->ReadAhead(location, count, 0);
  return true;
}

std::string CachingFileHandle::GetPath() const { return path.path; }

idx_t CachingFileHandle::GetFileSize() {
  return info.validation.file_size.GetIndex();
}

timestamp_t CachingFileHandle::GetLastModifiedTime() {
  return info.validation.last_modified;
}

std::string CachingFileHandle::GetVersionTag() {
  return info.validation.version_tag;
}

const CacheValidationInfo& CachingFileHandle::GetValidationInfo() const {
  return info.validation;
}

bool CachingFileHandle::Validate() const {
  if (!CachingFileSystem::ShouldCacheFile(path.path)) {
    // uncached files have no stale state to serve, so their metadata must
    // always be read fresh
    return true;
  }
  switch (validate) {
    case CacheValidationMode::VALIDATE_ALL:
      return true;
    case CacheValidationMode::VALIDATE_REMOTE:
      return FileSystem::IsRemoteFile(path.path);
    case CacheValidationMode::NO_VALIDATION:
      return false;
    default:
      return true;
  }
}

bool CachingFileHandle::CanSeek() { return info.can_seek; }

bool CachingFileHandle::IsRemoteFile() const {
  return FileSystem::IsRemoteFile(path.path);
}

bool CachingFileHandle::OnDiskFile() { return info.on_disk; }

void ReadThroughputEstimator::AddSample(double seconds, idx_t bytes) {
  const double b = static_cast<double>(bytes);
  absl::MutexLock guard(lock);
  sample_count++;
  sum_bytes += b;
  sum_seconds += seconds;
  sum_bytes_sq += b * b;
  sum_bytes_seconds += b * seconds;
}

bool ReadThroughputEstimator::TryEstimate(
  NetworkThroughputEstimate& result) const {
  absl::MutexLock guard(lock);
  if (sample_count < 2) {
    return false;
  }
  const double n = static_cast<double>(sample_count);
  const double variance = sum_bytes_sq - sum_bytes * sum_bytes / n;
  if (!(variance > 0)) {
    // every read was the same size, so we cant really get the latency
    return false;
  }
  // least squares estimate of the line "total_time = intercept + slope *
  // bytes".
  const double slope =
    (sum_bytes_seconds - sum_bytes * sum_seconds / n) / variance;
  const double intercept = (sum_seconds - slope * sum_bytes) / n;
  if (!(slope > 0) || !(intercept > 0)) {
    return false;
  }
  // intercept is the fixed start-up cost of a read, slope is seconds per byte
  // so bandwidth is 1 / slope
  result.latency_seconds = intercept;
  result.bandwidth_bytes_per_s = 1.0 / slope;
  return true;
}

bool CachingFileHandle::TryGetNetworkThroughput(
  NetworkThroughputEstimate& result) {
  // Remote files measure throughput in their own file system; local files fit
  // it from this handle's own reads.
  if (GetFileHandle()->TryGetNetworkThroughput(result)) {
    return true;
  }
  return throughput_estimator.TryEstimate(result);
}

void CachingFileHandle::RecordReadThroughput(double total_seconds,
                                             idx_t bytes) {
  if (IsRemoteFile() || !(total_seconds > 0)) {
    return;
  }
  throughput_estimator.AddSample(total_seconds, bytes);
}

idx_t CachingFileHandle::SeekPosition() { return position; }

void CachingFileHandle::Seek(idx_t location) {
  if (!CanSeek()) {
    throw IOException("Cannot seek in file: %s", path.path);
  }
  position = location;
  std::shared_ptr<FileHandle> handle;
  {
    const absl::MutexLock guard(file_handle_mutex);
    handle = file_handle;
  }
  if (handle) {
    handle->Seek(location);
  }
}

}  // namespace duckdb
