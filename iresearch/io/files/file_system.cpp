////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/io/files/file_system.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>

#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/cache/external_file_cache_util.hpp"
#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/handle_file_writer.hpp"
#include "iresearch/io/files/logger.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/hash/checksum.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "iresearch/utils/system/windows.hpp"
#include "iresearch/utils/system/windows_util.hpp"

#ifndef _WIN32
#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/types.h>
#include <unistd.h>

#ifdef __MVS__
#include <sys/resource.h>
#endif

#else
#include <sysinfoapi.h>

#include <string>

#ifdef __MINGW32__
// need to manually define this for mingw
extern "C" WINBASEAPI BOOL WINAPI
  GetPhysicallyInstalledSystemMemory(PULONGLONG);
#endif

#undef FILE_CREATE  // woo mingw
#endif

namespace duckdb {

const FileOpenFlags FileFlags::FILE_FLAGS_READ =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_READ);
const FileOpenFlags FileFlags::FILE_FLAGS_WRITE =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_WRITE);
const FileOpenFlags FileFlags::FILE_FLAGS_DIRECT_IO =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_DIRECT_IO);
const FileOpenFlags FileFlags::FILE_FLAGS_FILE_CREATE =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_FILE_CREATE);
const FileOpenFlags FileFlags::FILE_FLAGS_FILE_CREATE_NEW =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
const FileOpenFlags FileFlags::FILE_FLAGS_APPEND =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_APPEND);
const FileOpenFlags FileFlags::FILE_FLAGS_PRIVATE =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_PRIVATE);
const FileOpenFlags FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
const FileOpenFlags FileFlags::FILE_FLAGS_PARALLEL_ACCESS =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_PARALLEL_ACCESS);
const FileOpenFlags FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
const FileOpenFlags FileFlags::FILE_FLAGS_NULL_IF_EXISTS =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_NULL_IF_EXISTS);
const FileOpenFlags FileFlags::FILE_FLAGS_MULTI_CLIENT_ACCESS =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_MULTI_CLIENT_ACCESS);
const FileOpenFlags FileFlags::FILE_FLAGS_DISABLE_LOGGING =
  FileOpenFlags(FileOpenFlags::FILE_FLAGS_DISABLE_LOGGING);

void FileOpenFlags::Verify() {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  bool is_read = flags & FileOpenFlags::FILE_FLAGS_READ;
  bool is_write = flags & FileOpenFlags::FILE_FLAGS_WRITE;
  bool is_create = (flags & FileOpenFlags::FILE_FLAGS_FILE_CREATE) ||
                   (flags & FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
  bool is_private = (flags & FileOpenFlags::FILE_FLAGS_PRIVATE);
  bool null_if_not_exists =
    flags & FileOpenFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS;
  bool exclusive_create = flags & FileOpenFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
  bool null_if_exists = flags & FileOpenFlags::FILE_FLAGS_NULL_IF_EXISTS;

  // require either READ or WRITE (or both)
  D_ASSERT(is_read || is_write);
  // CREATE/Append flags require writing
  D_ASSERT(is_write || !(flags & FileOpenFlags::FILE_FLAGS_APPEND));
  D_ASSERT(is_write || !(flags & FileOpenFlags::FILE_FLAGS_FILE_CREATE));
  D_ASSERT(is_write || !(flags & FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW));
  // cannot combine CREATE and CREATE_NEW flags
  D_ASSERT(!(flags & FileOpenFlags::FILE_FLAGS_FILE_CREATE &&
             flags & FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW));

  // For is_private can only be set along with a create flag
  D_ASSERT(!is_private || is_create);
  // FILE_FLAGS_NULL_IF_NOT_EXISTS cannot be combined with CREATE/CREATE_NEW
  D_ASSERT(!(null_if_not_exists && is_create));
  // FILE_FLAGS_EXCLUSIVE_CREATE only can be combined with CREATE/CREATE_NEW
  D_ASSERT(!exclusive_create || is_create);
  // FILE_FLAGS_NULL_IF_EXISTS only can be set with EXCLUSIVE_CREATE
  D_ASSERT(!null_if_exists || exclusive_create);
#endif
}

FileSystem::~FileSystem() = default;

FileSystem& FileSystem::GetFileSystem(ClientContext& context) {
  return context.file_system;
}

bool PathMatched(const std::string& path, const std::string& sub_path) {
  return path.starts_with(sub_path);
}

#ifndef _WIN32

std::string FileSystem::GetEnvVariable(const std::string& name) {
  const char* env = getenv(name.c_str());
  if (!env) {
    return std::string();
  }
  return env;
}

bool FileSystem::IsPathAbsolute(const std::string& path) {
  auto path_separator = PathSeparator(path);
  return PathMatched(path, path_separator) || absl::StartsWith(path, "file:/");
}

std::string FileSystem::PathSeparator(const std::string& path) { return "/"; }

optional_idx FileSystem::GetAvailableMemory() {
  errno = 0;

#ifdef __MVS__
  struct rlimit limit;
  int rlim_rc = getrlimit(RLIMIT_AS, &limit);
  idx_t max_memory = std::min<idx_t>(limit.rlim_max, UINTPTR_MAX);
#else
  idx_t max_memory = std::min<idx_t>(
    (idx_t)sysconf(_SC_PHYS_PAGES) * (idx_t)sysconf(_SC_PAGESIZE), UINTPTR_MAX);
#endif
  if (errno != 0) {
    return optional_idx();
  }
  return max_memory;
}

optional_idx FileSystem::GetAvailableDiskSpace(const std::string& path) {
  struct statvfs vfs;

  auto ret = statvfs(path.c_str(), &vfs);
  if (ret == -1) {
    return optional_idx();
  }
  auto block_size = vfs.f_frsize;
  // These are the blocks available for creating new files or extending existing
  // ones
  auto available_blocks = vfs.f_bfree;
  idx_t available_disk_space = DConstants::INVALID_INDEX;
  if (!TryMultiplyOperator::Operation(static_cast<idx_t>(block_size),
                                      static_cast<idx_t>(available_blocks),
                                      available_disk_space)) {
    return optional_idx();
  }
  return available_disk_space;
}

std::string FileSystem::GetWorkingDirectory() {
  auto buffer = std::make_unique_for_overwrite<char[]>(PATH_MAX);
  char* ret = getcwd(buffer.get(), PATH_MAX);
  if (!ret) {
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Could not get working directory!"));
  }
  return std::string(buffer.get());
}

#else

std::string FileSystem::GetEnvVariable(const std::string& env) {
  // first convert the environment variable name to the correct encoding
  auto env_w = WindowsUtil::UTF8ToUnicode(env.c_str());
  // use _wgetenv to get the value
  auto res_w = _wgetenv(env_w.c_str());
  if (!res_w) {
    // no environment variable of this name found
    return std::string();
  }
  return WindowsUtil::UnicodeToUTF8(res_w);
}

static bool StartsWithSingleBackslash(const std::string& path) {
  if (path.empty()) {
    return false;
  }
  if (path[0] != '/' && path[0] != '\\') {
    return false;
  }
  if (path.size() == 1) {
    return true;
  }
  if (path[1] == '/' || path[1] == '\\') {
    return false;
  }
  return true;
}

bool FileSystem::IsPathAbsolute(const std::string& path) {
  // 1) A single backslash or forward-slash
  if (StartsWithSingleBackslash(path)) {
    return true;
  }
  // 2) special "long paths" on windows
  if (PathMatched(path, "\\\\?\\")) {
    return true;
  }
  // 3) a network path
  if (PathMatched(path, "\\\\")) {
    return true;
  }
  // 4) A disk designator with a backslash (e.g., C:\ or C:/)
  auto path_aux = path;
  path_aux.erase(0, 1);
  if (PathMatched(path_aux, ":\\") || PathMatched(path_aux, ":/")) {
    return true;
  }
  return false;
}

std::string FileSystem::PathSeparator(const std::string& path) {
  if (absl::StartsWith(path, "file:")) {
    return "/";
  } else {
    return "\\";
  }
}

optional_idx FileSystem::GetAvailableMemory() {
  ULONGLONG available_memory_kb;
  if (GetPhysicallyInstalledSystemMemory(&available_memory_kb)) {
    return std::min<idx_t>(available_memory_kb * 1000, UINTPTR_MAX);
  }
  // fallback: try GlobalMemoryStatusEx
  MEMORYSTATUSEX mem_state;
  mem_state.dwLength = sizeof(MEMORYSTATUSEX);

  if (GlobalMemoryStatusEx(&mem_state)) {
    return std::min<idx_t>(mem_state.ullTotalPhys, UINTPTR_MAX);
  }
  return optional_idx();
}

optional_idx FileSystem::GetAvailableDiskSpace(const std::string& path) {
  ULARGE_INTEGER available_bytes, total_bytes, free_bytes;

  auto unicode_path = WindowsUtil::UTF8ToUnicode(path.c_str());
  if (!GetDiskFreeSpaceExW(unicode_path.c_str(), &available_bytes, &total_bytes,
                           &free_bytes)) {
    return optional_idx();
  }
  (void)total_bytes;
  (void)free_bytes;
  return NumericCast<idx_t>(available_bytes.QuadPart);
}

std::string FileSystem::GetWorkingDirectory() {
  idx_t count = GetCurrentDirectoryW(0, nullptr);
  if (count == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not get working directory!"));
  }
  auto buffer = std::make_unique<wchar_t[]>(count);
  idx_t ret = GetCurrentDirectoryW(count, buffer.get());
  if (count != ret + 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not get working directory!"));
  }
  return WindowsUtil::UnicodeToUTF8(buffer.get());
}

#endif

std::string FileSystem::JoinPath(std::string_view a, std::string_view b) {
  if (Path::IsSegment(b) && Path::IsNormalized(a)) {
    return absl::StrCat(a, a.back() != '/' ? "/" : "", b);
  }
  // A remote URL may carry a "?query" suffix (object version, requester-pays,
  // an SSE-C key, ...). Appending a path segment after it would bury the query
  // mid-path and corrupt both the query and the object path, so join onto the
  // path without the query and keep the query at the very end.
  const auto directory = Path::WithoutQuery(a);
  return absl::StrCat(
    Path::FromString(directory).Join(Path::FromString(b)).ToString(),
    a.substr(directory.size()));
}

std::string FileSystem::ConvertSeparators(const std::string& path) {
  auto separator_str = PathSeparator(path);
  char separator = separator_str[0];
  if (separator == '/') {
    // on unix-based systems we only accept / as a separator
    return path;
  }
  // on windows-based systems we accept both
  return absl::StrReplaceAll(path, {{"/", separator_str}});
}

std::string FileSystem::ExtractName(const std::string& path) {
  if (path.empty()) {
    return std::string();
  }
  auto normalized_path = ConvertSeparators(path);
  std::string_view name;
  for (std::string_view piece : absl::StrSplit(
         normalized_path, PathSeparator(path), absl::SkipEmpty())) {
    name = piece;
  }
  if (name.empty()) {
    return normalized_path;
  }
  return std::string(name);
}

std::string FileSystem::ExtractBaseName(const std::string& path) {
  if (path.empty()) {
    return std::string();
  }
  auto name = ExtractName(path);
  auto pieces = absl::StrSplit(name, '.', absl::SkipEmpty());
  auto first = pieces.begin();
  if (first == pieces.end()) {
    return name;
  }
  return std::string(*first);
}

std::string FileSystem::ExtractExtension(const std::string& path) {
  if (path.empty()) {
    return std::string();
  }
  auto name = ExtractName(path);
  std::string_view extension;
  idx_t piece_count = 0;
  for (std::string_view piece : absl::StrSplit(name, '.', absl::SkipEmpty())) {
    extension = piece;
    piece_count++;
  }
  if (piece_count < 2) {
    return std::string();
  }
  return std::string(extension);
}

std::string FileSystem::GetHomeDirectory(optional_ptr<FileOpener> opener) {
  // read the home_directory setting first, if it is set
  if (opener) {
    Value result;
    if (opener->TryGetCurrentSetting("home_directory", result)) {
      if (!result.IsNull() && !result.ToString().empty()) {
        return result.ToString();
      }
    }
  }
  // fallback to the default home directories for the specified system
#ifdef DUCKDB_WINDOWS
  return FileSystem::GetEnvVariable("USERPROFILE");
#else
  return FileSystem::GetEnvVariable("HOME");
#endif
}

std::string FileSystem::GetHomeDirectory() { return GetHomeDirectory(nullptr); }

// Helper function to handle file:/ URLs
static idx_t GetFileUrlOffset(const std::string& path) {
  if (!absl::StartsWith(path, "file:/")) {
    return 0;
  }

  // Url without host: file:/some/path
  if (path[6] != '/') {
#ifdef _WIN32
    return 6;
#else
    return 5;
#endif
  }

  // Url with empty host: file:///some/path
  if (path[7] == '/') {
#ifdef _WIN32
    return 8;
#else
    return 7;
#endif
  }

  // Url with localhost: file://localhost/some/path
  if (path.compare(7, 10, "localhost/") == 0) {
#ifdef _WIN32
    return 17;
#else
    return 16;
#endif
  }

  // unknown file:/ url format
  return 0;
}

std::string FileSystem::ExpandPath(const std::string& path,
                                   optional_ptr<FileOpener> opener) {
  if (path.empty()) {
    return path;
  }
  if (path[0] == '~') {
    return absl::StrCat(GetHomeDirectory(opener),
                        std::string_view(path).substr(1));
  }
  // handle file URIs
  auto file_offset = GetFileUrlOffset(path);
  if (file_offset > 0) {
    return path.substr(file_offset);
  }
  return path;
}

std::string FileSystem::ExpandPath(const std::string& path) {
  return FileSystem::ExpandPath(path, nullptr);
}

// LCOV_EXCL_START
std::unique_ptr<FileHandle> FileSystem::OpenFileExtended(
  const OpenFileInfo& path,
  FileOpenFlags flags,  // NOLINT: virtual, overrides mutate flags
  optional_ptr<FileOpener> opener) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": OpenFileExtended is not implemented!"));
}

bool FileSystem::ListFilesExtended(
  const std::string& directory,
  const std::function<void(OpenFileInfo& info)>& callback,
  optional_ptr<FileOpener> opener, const ListFilesOptions& options) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(), ": ListFilesExtended is not implemented!"));
}

std::unique_ptr<FileHandle> FileSystem::OpenFile(
  const std::string& path, FileOpenFlags flags,
  optional_ptr<FileOpener> opener) {
  if (SupportsOpenFileExtended()) {
    return OpenFileExtended(OpenFileInfo(path), std::move(flags), opener);
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": OpenFile is not implemented!"));
}

std::unique_ptr<FileHandle> FileSystem::OpenFile(
  const OpenFileInfo& file, const FileOpenFlags& flags,
  optional_ptr<FileOpener> opener) {
  if (SupportsOpenFileExtended()) {
    return OpenFileExtended(file, flags, opener);
  }
  auto handle = OpenFile(file.path, flags, opener);
  const auto indexed = file.Indexed();
  if (handle && indexed) {
    const auto current =
      ExternalFileCacheUtil::GetValidationInfo(handle->Stats());
    if (ExternalFileCacheUtil::ChangedSinceIndexed(*indexed, current) &&
        !ExternalFileCacheUtil::OnlyGrewSinceIndexed(*indexed, current,
                                                     *handle)) {
      ExternalFileCacheUtil::ThrowChangedSinceIndexed(file.path,
                                                      indexed->indexed_by);
    }
  }
  return handle;
}

bool FileSystem::SupportsOpenFileExtended() const { return false; }

bool FileSystem::SupportsListFilesExtended() const { return false; }

bool FileSystem::SupportsGlobExtended() const { return false; }

void FileSystem::Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
                      idx_t location) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(), ": Read (with location) is not implemented!"));
}

bool FileSystem::TryReadWithoutWaiting(FileHandle& handle, void* buffer,
                                       idx_t nr_bytes, idx_t location) {
  return false;
}

void FileSystem::ReadInPlace(FileHandle& handle, idx_t nr_bytes,
                             idx_t location) {
  DUCKDB_LOG_FILE_SYSTEM_READ(handle, NumericCast<int64_t>(nr_bytes), location);
}

void FileSystem::ReadScattered(FileHandle& handle,
                               std::span<const FileReadTarget> targets,
                               idx_t location) {
  if (targets.size() == 1) {
    Read(handle, targets[0].data, NumericCast<int64_t>(targets[0].size),
         location);
    return;
  }
  FileReadTargetWriter writer(targets);
  const auto size = writer.Capacity();
  auto staging = Allocator::DefaultAllocator().Allocate(size);
  Read(handle, staging.get(), NumericCast<int64_t>(size), location);
  writer.Write(staging.get(), size);
}

void FileSystem::ReadStreamed(FileHandle& handle,
                              std::span<const FileReadTarget> targets,
                              idx_t location, FileReadProgress&) {
  ReadScattered(handle, targets, location);
}

void FileSystem::Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
                       idx_t location) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(), ": Write (with location) is not implemented!"));
}

int64_t FileSystem::Read(FileHandle& handle, void* buffer, int64_t nr_bytes) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": Read is not implemented!"));
}

int64_t FileSystem::Write(FileHandle& handle, void* buffer, int64_t nr_bytes) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": Write is not implemented!"));
}

bool FileSystem::Trim(FileHandle& handle, idx_t offset_bytes,
                      idx_t length_bytes) {
  // This is not a required method. Derived FileSystems may optionally
  // override/implement.
  return false;
}

int64_t FileSystem::GetFileSize(FileHandle& handle) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": GetFileSize is not implemented!"));
}

timestamp_t FileSystem::GetLastModifiedTime(FileHandle& handle) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(), ": GetLastModifiedTime is not implemented!"));
}

std::string FileSystem::GetVersionTag(FileHandle& handle) {
  // Used to check cache invalidation for httpfs files with an ETag in
  // CachingFileSystem
  return "";
}

std::optional<timestamp_t> FileSystem::GetCacheValidUntil(FileHandle& handle) {
  return std::nullopt;
}

FileType FileSystem::GetFileType(FileHandle& handle) {
  return FileType::FILE_TYPE_INVALID;
}

FileMetadata FileSystem::Stats(FileHandle& handle) {
  FileMetadata metadata;
  metadata.file_size = GetFileSize(handle);
  metadata.last_modification_time = GetLastModifiedTime(handle);
  metadata.file_type = GetFileType(handle);
  metadata.version_tag = GetVersionTag(handle);
  metadata.cache_valid_until = GetCacheValidUntil(handle);
  return metadata;
}

std::optional<FileMetadata> FileSystem::GetStatsIfExists(
  const OpenFileInfo& file, optional_ptr<FileOpener> opener) {
  auto handle = OpenFile(
    file, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS,
    opener);
  if (!handle) {
    return std::nullopt;
  }
  return Stats(*handle);
}

void FileSystem::Truncate(FileHandle& handle, int64_t new_size) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": Truncate is not implemented!"));
}

FileExistence FileSystem::ClassifyExistenceFailure(
  const std::exception& ex, optional_ptr<irs::pg::SqlErrorData> error) {
  auto data = irs::pg::ToSqlError(ex);
  const auto code = data.errcode;
  const bool forbidden = code == ERRCODE_INSUFFICIENT_PRIVILEGE ||
                         code == ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION;
  if (error) {
    *error = std::move(data);
  }
  return forbidden ? FileExistence::FORBIDDEN : FileExistence::UNKNOWN;
}

static bool ExistsOrThrow(FileExistence existence,
                          irs::pg::SqlErrorData&& error) {
  switch (existence) {
    case FileExistence::EXISTS:
      return true;
    case FileExistence::MISSING:
      return false;
    default:
      irs::ThrowSqlError(std::move(error));
  }
}

FileExistence FileSystem::TryDirectoryExists(
  const std::string& directory, optional_ptr<FileOpener> opener,
  optional_ptr<irs::pg::SqlErrorData> error) {
  if (error) {
    *error = SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(GetName(), ": DirectoryExists is not implemented!"));
  }
  return FileExistence::UNKNOWN;
}

bool FileSystem::DirectoryExists(const std::string& directory,
                                 optional_ptr<FileOpener> opener) {
  irs::pg::SqlErrorData error;
  const auto existence = TryDirectoryExists(directory, opener, &error);
  return ExistsOrThrow(existence, std::move(error));
}

void FileSystem::CreateDirectory(const std::string& directory,
                                 optional_ptr<FileOpener> opener) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": CreateDirectory is not implemented!"));
}

bool FileSystem::CreateDirectoryExtended(const std::string& directory,
                                         const CreateDirectoryOptions& options,
                                         optional_ptr<FileOpener> opener) {
  switch (options.mode) {
    case CreateDirectoryMode::SINGLE:
      if (!DirectoryExists(directory, opener)) {
        CreateDirectory(directory, opener);
      }
      return false;
    case CreateDirectoryMode::RECURSIVE: {
      auto parsed = Path::FromString(directory);
      std::vector<std::string> directories;
      while (!parsed.GetPathSegments().empty() &&
             !DirectoryExists(parsed.ToString(), opener)) {
        directories.push_back(parsed.ToString());
        parsed = parsed.Parent();
      }
      if (parsed.GetPathSegments().empty() &&
          !DirectoryExists(parsed.ToString(), opener)) {
        directories.push_back(parsed.ToString());
      }

      if (directories.empty()) {
        return false;
      }
      for (idx_t parent = directories.size() - 1; parent > 0; parent--) {
        CreateDirectoryExtended(directories[parent],
                                {CreateDirectoryMode::SINGLE, options.sync},
                                opener);
      }
      return CreateDirectoryExtended(
        directories.front(),
        {CreateDirectoryMode::SINGLE, options.sync, options.owner_only},
        opener);
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown CreateDirectoryMode"));
  }
}

void FileSystem::CreateDirectoriesRecursive(const std::string& path,
                                            optional_ptr<FileOpener> opener) {
  CreateDirectoryExtended(path, {CreateDirectoryMode::RECURSIVE}, opener);
}

void FileSystem::RemoveDirectory(const std::string& directory,
                                 optional_ptr<FileOpener> opener) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": RemoveDirectory is not implemented!"));
}

bool FileSystem::RemoveDirectoryExtended(const std::string& directory,
                                         const RemoveDirectoryOptions& options,
                                         optional_ptr<FileOpener> opener) {
  switch (options.mode) {
    case RemoveDirectoryMode::SINGLE:
      return false;
    case RemoveDirectoryMode::RECURSIVE:
      RemoveDirectory(directory, opener);
      return false;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown RemoveDirectoryMode"));
  }
}

bool FileSystem::IsDirectory(const OpenFileInfo& info) {
  return info.extended_info && info.extended_info->directory.value_or(false);
}

bool FileSystem::ListFiles(
  const std::string& directory,
  const std::function<void(const std::string&, bool)>& callback,
  FileOpener* opener) {
  if (SupportsListFilesExtended()) {
    return ListFilesExtended(
      directory,
      [&](const OpenFileInfo& info) {
        bool is_dir = IsDirectory(info);
        callback(info.path, is_dir);
      },
      opener, ListFilesOptions());
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": ListFiles is not implemented!"));
}

bool FileSystem::ListFiles(
  const std::string& directory,
  const std::function<void(OpenFileInfo& info)>& callback,
  optional_ptr<FileOpener> opener, const ListFilesOptions& options) {
  if (SupportsListFilesExtended()) {
    return ListFilesExtended(directory, callback, opener, options);
  } else if (options.recursive) {
    return WalkFiles(directory, callback, opener, options);
  } else {
    return ListFiles(
      directory,
      [&](const std::string& path, bool is_dir) {
        OpenFileInfo info(path);
        if (is_dir) {
          info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
          info.extended_info->directory = true;
        }
        callback(info);
      },
      opener.get());
  }
}

bool FileSystem::WalkFiles(
  const std::string& directory,
  const std::function<void(OpenFileInfo& info)>& callback,
  optional_ptr<FileOpener> opener, const ListFilesOptions& options) {
  auto each = options;
  each.recursive = false;
  bool listed = false;
  std::vector<std::string> directories{std::string()};
  for (idx_t i = 0; i < directories.size(); i++) {
    const auto relative = directories[i];
    const bool found = ListFiles(
      relative.empty() ? directory : JoinPath(directory, relative),
      [&](OpenFileInfo& info) {
        if (!relative.empty()) {
          info.path = JoinPath(relative, info.path);
        }
        if (IsDirectory(info)) {
          directories.push_back(std::move(info.path));
        } else {
          callback(info);
        }
      },
      opener, each);
    listed = listed || found;
  }
  return listed;
}

void FileSystem::MoveFile(const std::string& source, const std::string& target,
                          optional_ptr<FileOpener> opener) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": MoveFile is not implemented!"));
}

void FileSystem::CopyFile(const std::string& source, const std::string& target,
                          optional_ptr<FileOpener> opener) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": CopyFile is not implemented!"));
}

FileExistence FileSystem::TryFileExists(
  const std::string& filename, optional_ptr<FileOpener> opener,
  optional_ptr<irs::pg::SqlErrorData> error) {
  if (error) {
    *error =
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                     ERR_MSG(GetName(), ": FileExists is not implemented!"));
  }
  return FileExistence::UNKNOWN;
}

bool FileSystem::FileExists(const std::string& filename,
                            optional_ptr<FileOpener> opener) {
  irs::pg::SqlErrorData error;
  const auto existence = TryFileExists(filename, opener, &error);
  return ExistsOrThrow(existence, std::move(error));
}

bool FileSystem::IsPipe(const std::string& filename,
                        optional_ptr<FileOpener> opener) {
  return false;
}

void FileSystem::RemoveFile(const std::string& filename,
                            optional_ptr<FileOpener> opener) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": RemoveFile is not implemented!"));
}

bool FileSystem::TryRemoveFile(const std::string& filename,
                               optional_ptr<FileOpener> opener) {
  if (FileExists(filename, opener)) {
    RemoveFile(filename, opener);
    return true;
  }
  return false;
}

void FileSystem::RemoveFiles(std::span<const std::string> filenames,
                             optional_ptr<FileOpener> opener) {
  std::exception_ptr first;
  for (const auto& filename : filenames) {
    try {
      TryRemoveFile(filename, opener);
    } catch (...) {
      if (!first) {
        first = std::current_exception();
      }
    }
  }
  if (first) {
    std::rethrow_exception(first);
  }
}

void FileSystem::FileSync(FileHandle& handle) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": FileSync is not implemented!"));
}

FileSyncParallelism FileSystem::SyncParallelism(FileHandle& handle) {
  return FileSyncParallelism::SERIAL;
}

void FileSystem::HintWriteback(FileHandle& handle, idx_t location,
                               idx_t nr_bytes) {}

void FileSystem::HintRead(FileHandle& handle, idx_t location, idx_t nr_bytes) {}

void FileSystem::SyncDirectory(const std::string& directory,
                               optional_ptr<FileOpener> opener) {}

void FileSystem::SyncFiles(std::span<const std::string> paths,
                           optional_ptr<FileOpener> opener) {}

std::shared_ptr<InputFile> FileSystem::OpenBlockFile(
  const std::string& path, optional_ptr<const WrittenFile> written) {
  return nullptr;
}

std::shared_ptr<InputFile> FileSystem::OpenInputFile(
  const std::string& path, MappedFileAccess access,
  optional_ptr<const WrittenFile> written) {
  if (auto blocks = OpenBlockFile(path, written)) {
    return blocks;
  }
  auto mapping = MemoryMapFile(OpenFileInfo(path), FileFlags::FILE_FLAGS_READ,
                               MMapOptions());
  if (access != MappedFileAccess::NORMAL) {
    mapping->Advise(access);
  }
  return std::make_shared<InputFile>(std::move(mapping));
}

FileWriter::~FileWriter() = default;

FileWriteHold::~FileWriteHold() = default;

void FileSystem::WriteHeld(FileHandle& handle, data_ptr_t buffer,
                           idx_t nr_bytes, idx_t location, uint32_t crc32c,
                           std::unique_ptr<FileWriteHold> hold) {
  Write(handle, buffer, UnsafeNumericCast<int64_t>(nr_bytes), location);
}

std::unique_ptr<FileWriter> FileSystem::OpenFileWriter(
  const std::string& path, optional_ptr<FileOpener> opener) {
  return std::make_unique<HandleFileWriter>(OpenFile(
    path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW,
    opener));
}

void FileSystem::Compact(std::span<const std::string> paths) {}

void FileSystem::AbortFileWrite(FileHandle& handle) { handle.Close(); }

bool FileSystem::HasGlob(std::string_view path) {
  return path.find_first_of("*?[") != std::string_view::npos;
}

std::vector<OpenFileInfo> FileSystem::Glob(const std::string& path,
                                           FileOpener* opener) {
  if (SupportsGlobExtended()) {
    auto result = GlobFilesExtended(path, FileGlobOptions::ALLOW_EMPTY, opener);
    return result->GetAllFiles();
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": Glob is not implemented!"));
}

std::unique_ptr<MultiFileList> FileSystem::Glob(
  const std::string& path, const FileGlobInput& input,
  optional_ptr<FileOpener> opener) {
  if (!SupportsGlobExtended()) {
    auto result = Glob(path, opener.get());
    return std::make_unique<SimpleMultiFileList>(std::move(result));
  } else {
    return GlobFilesExtended(path, input, opener);
  }
}

std::unique_ptr<MultiFileList> FileSystem::GlobFilesExtended(
  const std::string& path, const FileGlobInput& input,
  optional_ptr<FileOpener> opener) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(), ": GlobFilesExtended is not implemented!"));
}

void FileSystem::RegisterSubSystem(std::unique_ptr<FileSystem> sub_fs) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(),
            ": Can't register a sub system on a non-virtual file system"));
}

void FileSystem::UnregisterSubSystem(const std::string& name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(),
            ": Can't unregister a sub system on a non-virtual file system"));
}

void FileSystem::RegisterCompressionFilesystem(
  std::unique_ptr<CompressedFileSystem> fs) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(),
                          ": Can't register a compression filesystem on a "
                          "non-virtual file system"));
}

std::unique_ptr<FileSystem> FileSystem::ExtractSubSystem(
  const std::string& name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(),
            ": Can't extract a sub system on a non-virtual file system"));
}

std::vector<std::string> FileSystem::ListSubSystems() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(),
            ": Can't list sub systems on a non-virtual file system"));
}

bool FileSystem::CanHandleFile(const std::string& fpath) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": CanHandleFile is not implemented!"));
}

std::unique_ptr<MultiFileList> FileSystem::GlobFileList(
  const std::string& pattern, const FileGlobInput& input) {
  auto result = GlobFilesExtended(pattern, input);
  if (result->IsEmpty()) {
    if (input.behavior == FileGlobOptions::FALLBACK_GLOB && !HasGlob(pattern)) {
      // if we have no glob in the pattern and we have an extension, we try to
      // glob
      if (input.extension.empty()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("FALLBACK_GLOB requires an extension to be specified"));
      }
      std::string new_pattern =
        JoinPath(JoinPath(pattern, "**"), absl::StrCat("*.", input.extension));
      result = GlobFileList(new_pattern, FileGlobOptions::ALLOW_EMPTY);
      if (!result->IsEmpty()) {
        // we found files by globbing the target as if it was a directory -
        // return them
        return result;
      }
    }
    if (!input.AllowsEmpty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_FILE),
        ERR_MSG("No files found that match the pattern \"", pattern, "\""));
    }
  }
  return result;
}

std::vector<OpenFileInfo> FileSystem::GlobFiles(const std::string& pattern,
                                                const FileGlobInput& input) {
  auto file_list = GlobFileList(pattern, input);
  return file_list->GetAllFiles();
}

void FileSystem::Seek(FileHandle& handle, idx_t location) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": Seek is not implemented!"));
}

void FileSystem::Reset(FileHandle& handle) { handle.Seek(0); }

idx_t FileSystem::SeekPosition(FileHandle& handle) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": SeekPosition is not implemented!"));
}

bool FileSystem::CanSeek() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": CanSeek is not implemented!"));
}

bool FileSystem::IsManuallySet() { return false; }

FileWriteMode FileSystem::GetWriteMode(FileHandle& handle) {
  return FileWriteMode::SEQUENTIAL;
}

bool FileSystem::WritesMayBlock(FileHandle& handle) { return true; }

std::unique_ptr<FileHandle> FileSystem::OpenCompressedFile(
  QueryContext context, std::unique_ptr<FileHandle> handle, bool write) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(GetName(), ": OpenCompressedFile is not implemented!"));
}

optional_ptr<CompressedFileSystem> FileSystem::GetCompressedFileSystem(
  const FileCompressionType& compression, const std::string& path) {
  return nullptr;
}

bool FileSystem::IsLocalFileSystem() const { return false; }

bool FileSystem::OnDiskFile(FileHandle& handle) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(GetName(), ": OnDiskFile is not implemented!"));
}
// LCOV_EXCL_STOP

bool FileSystem::TryGetNetworkThroughput(FileHandle& handle,
                                         NetworkThroughputEstimate& result) {
  return false;
}

FileHandle::FileHandle(FileSystem& file_system, std::string path_p,
                       FileOpenFlags flags_p)
  : file_system(file_system),
    path(std::move(path_p)),
    flags(std::move(flags_p)) {}

FileHandle::~FileHandle() = default;

int64_t FileHandle::Read(void* buffer, idx_t nr_bytes) {
  return file_system.Read(*this, buffer, UnsafeNumericCast<int64_t>(nr_bytes));
}

int64_t FileHandle::Read(QueryContext context, void* buffer, idx_t nr_bytes) {
  const bool track = track_io && context.GetClientContext();
  const auto start = track ? TimePoint::Tick() : TimePoint();
  // A sequential read can return fewer bytes than requested (e.g. at EOF), so
  // track the bytes actually read rather than the requested amount.
  auto bytes_read =
    file_system.Read(*this, buffer, UnsafeNumericCast<int64_t>(nr_bytes));
  if (track) {
    const auto elapsed_us = NumericCast<idx_t>(start.ElapsedMicros());
    context.GetClientContext()->counters.Read(
      UnsafeNumericCast<idx_t>(bytes_read), elapsed_us);
  }

  return bytes_read;
}

int64_t FileHandle::Write(void* buffer, idx_t nr_bytes) {
  return file_system.Write(*this, buffer, UnsafeNumericCast<int64_t>(nr_bytes));
}

int64_t FileHandle::Write(QueryContext context, void* buffer, idx_t nr_bytes) {
  const bool track = track_io && context.GetClientContext();
  const auto start = track ? TimePoint::Tick() : TimePoint();
  auto bytes_written =
    file_system.Write(*this, buffer, UnsafeNumericCast<int64_t>(nr_bytes));
  if (bytes_written > 0 && track) {
    const auto elapsed_us = NumericCast<idx_t>(start.ElapsedMicros());
    context.GetClientContext()->counters.Wrote(
      UnsafeNumericCast<idx_t>(bytes_written), elapsed_us);
  }

  return bytes_written;
}

void FileHandle::Read(void* buffer, idx_t nr_bytes, idx_t location) {
  file_system.Read(*this, buffer, UnsafeNumericCast<int64_t>(nr_bytes),
                   location);
}

bool FileHandle::TryReadWithoutWaiting(QueryContext context, void* buffer,
                                       idx_t nr_bytes, idx_t location) {
  const bool track = track_io && context.GetClientContext();
  const auto start = track ? TimePoint::Tick() : TimePoint();
  if (!file_system.TryReadWithoutWaiting(*this, buffer, nr_bytes, location)) {
    return false;
  }
  if (track) {
    const auto elapsed_us = NumericCast<idx_t>(start.ElapsedMicros());
    context.GetClientContext()->counters.Read(nr_bytes, elapsed_us);
  }
  return true;
}

void FileHandle::Read(QueryContext context, void* buffer, idx_t nr_bytes,
                      idx_t location) {
  const bool track = track_io && context.GetClientContext();
  const auto start = track ? TimePoint::Tick() : TimePoint();
  file_system.Read(*this, buffer, UnsafeNumericCast<int64_t>(nr_bytes),
                   location);
  if (track) {
    const auto elapsed_us = NumericCast<idx_t>(start.ElapsedMicros());
    context.GetClientContext()->counters.Read(nr_bytes, elapsed_us);
  }
}

void FileHandle::ReadInPlace(QueryContext context, idx_t nr_bytes,
                             idx_t location) {
  file_system.ReadInPlace(*this, nr_bytes, location);
  if (track_io && context.GetClientContext()) {
    context.GetClientContext()->counters.Read(nr_bytes, 0);
  }
}

void FileHandle::Write(QueryContext context, void* buffer, idx_t nr_bytes,
                       idx_t location) {
  const bool track = track_io && context.GetClientContext();
  const auto start = track ? TimePoint::Tick() : TimePoint();
  file_system.Write(*this, buffer, UnsafeNumericCast<int64_t>(nr_bytes),
                    location);
  if (track) {
    const auto elapsed_us = NumericCast<idx_t>(start.ElapsedMicros());
    context.GetClientContext()->counters.Wrote(nr_bytes, elapsed_us);
  }
}

void FileHandle::Seek(idx_t location) { file_system.Seek(*this, location); }

void FileHandle::Reset() { file_system.Reset(*this); }

idx_t FileHandle::SeekPosition() { return file_system.SeekPosition(*this); }

bool FileHandle::CanSeek() { return file_system.CanSeek(); }

FileWriteMode FileHandle::GetWriteMode() {
  return file_system.GetWriteMode(*this);
}

bool FileHandle::WritesMayBlock() { return file_system.WritesMayBlock(*this); }

FileCompressionType FileHandle::GetFileCompressionType() {
  return FileCompressionType::UNCOMPRESSED;
}

bool FileHandle::IsPipe() { return file_system.IsPipe(path); }

std::string FileHandle::ReadLine() {
  std::string result;
  char buffer[1];
  while (true) {
    auto tuples_read = UnsafeNumericCast<idx_t>(Read(buffer, 1));
    if (tuples_read == 0 || buffer[0] == '\n') {
      return result;
    }
    if (buffer[0] != '\r') {
      result += buffer[0];
    }
  }
}

std::string FileHandle::ReadLine(QueryContext context) {
  std::string result;
  char buffer[1];
  while (true) {
    auto tuples_read = UnsafeNumericCast<idx_t>(Read(context, buffer, 1));
    if (tuples_read == 0 || buffer[0] == '\n') {
      return result;
    }
    if (buffer[0] != '\r') {
      result += buffer[0];
    }
  }
}

bool FileHandle::OnDiskFile() { return file_system.OnDiskFile(*this); }

bool FileHandle::TryGetNetworkThroughput(NetworkThroughputEstimate& result) {
  return file_system.TryGetNetworkThroughput(*this, result);
}

idx_t FileHandle::GetFileSize() {
  return NumericCast<idx_t>(file_system.GetFileSize(*this));
}

void FileHandle::Sync() { file_system.FileSync(*this); }

void FileHandle::HintWriteback(idx_t location, idx_t nr_bytes) {
  file_system.HintWriteback(*this, location, nr_bytes);
}

void FileHandle::HintRead(idx_t location, idx_t nr_bytes) {
  file_system.HintRead(*this, location, nr_bytes);
}

void FileHandle::Truncate(int64_t new_size) {
  file_system.Truncate(*this, new_size);
}

void FileHandle::AbortWrite() { file_system.AbortFileWrite(*this); }

FileType FileHandle::GetType() { return file_system.GetFileType(*this); }

FileMetadata FileHandle::Stats() { return file_system.Stats(*this); }

void FileHandle::TryAddLogger(FileOpener& opener) {
  if (!flags.DisableLogging() &&
      irs::Runtime::Get().Logs().GetConfig().ShouldLog(
        FileSystemLogType::NAME, FileSystemLogType::LEVEL)) {
    logger = Logger::Of(&opener);
  }
}

idx_t FileHandle::GetProgress() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("GetProgress is not implemented for this file handle"));
}

bool FileSystem::IsRemoteFile(const std::string& path) {
  static constexpr const char* REMOTE_PREFIXES[] = {
    "http://", "https://", "s3://",   "s3a://", "s3n://",
    "gcs://",  "gs://",    "gcss://", "r2://",  "azure://",
    "az://",   "abfss://", "abfs://", "hf://"};
  for (auto prefix : REMOTE_PREFIXES) {
    if (absl::StartsWith(path, prefix)) {
      return true;
    }
  }
  return false;
}

std::string FileSystem::CanonicalizePath(const std::string& path_p,
                                         optional_ptr<FileOpener> opener) {
  // TODO: @benfleis - integrate this properly with Path (needs additional work)
  if (IsRemoteFile(path_p) || !Path::FromString(path_p).IsLocal()) {
    // don't canonicalize remote paths
    return path_p;
  }
  auto path_sep = PathSeparator(path_p);
  std::vector<std::string_view> elements =
    absl::StrSplit(path_p, path_sep, absl::SkipEmpty());
  if (elements.empty()) {
    elements.push_back(path_p);
  }

  std::vector<std::string_view> path_stack;
  for (auto element : elements) {
    if (element.empty() || element == ".") {
      // we ignore empty and `.`
      continue;
    }
    if (element == "..") {
      // .. pops from stack if possible, if already at root its ignored
      if (!path_stack.empty()) {
        path_stack.pop_back();
      }
    } else {
      path_stack.push_back(element);
    }
  }
  // we lost the leading / in the split/loop so lets put it back
  return absl::StrCat(path_p[0] == '/' ? "/" : "",
                      absl::StrJoin(path_stack, path_sep));
}

}  // namespace duckdb
