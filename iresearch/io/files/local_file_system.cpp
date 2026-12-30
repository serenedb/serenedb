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

#include "iresearch/io/files/local_file_system.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <queue>
#include <span>
#include <type_traits>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/logger.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/io/files/sync_mode.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/hash/checksum.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/glob.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/posix.hpp"
#include "iresearch/utils/system/process_util.hpp"
#include "iresearch/utils/system/thread.hpp"
#include "iresearch/utils/system/windows.hpp"

#ifndef _WIN32
#include <dirent.h>
#include <fcntl.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

#include <climits>
#if defined(__linux__)
#include <linux/mman.h>
#include <sys/syscall.h>
#include <sys/vfs.h>
#elif defined(__APPLE__)
#include <sys/mount.h>
#include <sys/param.h>
#endif
#else
#include <io.h>

#include <string>

#include "iresearch/utils/system/windows_util.hpp"

#ifdef __MINGW32__
// need to manually define this for mingw
extern "C" WINBASEAPI BOOL WINAPI
  GetPhysicallyInstalledSystemMemory(PULONGLONG);
extern "C" WINBASEAPI BOOL QueryFullProcessImageNameW(HANDLE, DWORD, LPWSTR,
                                                      PDWORD);
#endif

#undef FILE_CREATE  // woo mingw
#endif

#if defined(__linux__)
// See https://man7.org/linux/man-pages/man2/fallocate.2.html
#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* See feature_test_macros(7) */
#endif
#include <fcntl.h>
#elif defined(_WIN32)
// for giving a better error message on lock conflicts
#include <restartmanager.h>
#endif

namespace duckdb {

static FileExistence StatFailure(const std::string& path, int error_code,
                                 optional_ptr<irs::pg::SqlErrorData> error) {
  if (error_code == ENOENT || error_code == ENOTDIR) {
    return FileExistence::MISSING;
  }
  if (error) {
    *error = SQL_ERROR_DATA(ERR_CODE(irs::pg::ErrcodeForFileAccess(error_code)),
                            ERR_MSG("Cannot check whether \"", path,
                                    "\" exists: ", strerror(error_code)));
  }
  return error_code == EACCES || error_code == EPERM ? FileExistence::FORBIDDEN
                                                     : FileExistence::UNKNOWN;
}

static bool IsPipeOrThrow(const std::string& path, bool stat_ok, bool is_pipe,
                          int error_code) {
  if (stat_ok) {
    return is_pipe;
  }
  irs::pg::SqlErrorData error;
  if (StatFailure(path, error_code, &error) == FileExistence::MISSING) {
    return false;
  }
  irs::ThrowSqlError(std::move(error));
}

#ifndef _WIN32
FileExistence LocalFileSystem::TryFileExists(
  const std::string& filename, optional_ptr<FileOpener> opener,
  optional_ptr<irs::pg::SqlErrorData> error) {
  if (filename.empty()) {
    return FileExistence::MISSING;
  }
  auto normalized_file = ExpandPath(filename, opener);
  struct stat status;
  if (stat(normalized_file.c_str(), &status) != 0) {
    return StatFailure(normalized_file, errno, error);
  }
  return S_ISREG(status.st_mode) ? FileExistence::EXISTS
                                 : FileExistence::MISSING;
}

bool LocalFileSystem::IsPipe(const std::string& filename,
                             optional_ptr<FileOpener> opener) {
  if (filename.empty()) {
    return false;
  }
  auto normalized_file = ExpandPath(filename, opener);
  struct stat status;
  const bool stat_ok = stat(normalized_file.c_str(), &status) == 0;
  return IsPipeOrThrow(
    normalized_file, stat_ok,
    stat_ok && (S_ISFIFO(status.st_mode) || S_ISCHR(status.st_mode)), errno);
}

#else

// Maximum length of a path that does not require a long path prefix or
// LongPathsEnabled setting along with longPathAware manifest.
// For files the limit is 260 - 1 characters.
// Directories additionally must be able to create 8+3 files inside them.
// The limit applies to fully resolved absolute paths.
static const size_t WINDOWS_MAX_SHORT_PATH = 247;
static const size_t WINDOWS_MAX_LONG_PATH = 32000;
static const std::wstring WINDOWS_LOCAL_LONG_PATH_PREFIX = L"\\\\?\\";
static const std::wstring WINDOWS_UNC_LONG_PATH_PREFIX = L"\\\\?\\UNC\\";

static std::wstring ConvertPathToUnicode(const std::string& path) {
  return WindowsUtil::UTF8ToUnicode(path.c_str());
}

static std::wstring ConvertPathToNormalizedAbsolute(const std::wstring& path) {
  // len includes NULL-terminator
  DWORD len = GetFullPathNameW(path.c_str(), 0, nullptr, nullptr);
  if (len == 0) {
    std::string error = LocalFileSystem::GetLastErrorAsString();
    std::string utf8_path = WindowsUtil::UnicodeToUTF8(path.c_str());
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Failed to get length for normalized path \"",
                            utf8_path, "\": ", error));
  }

  std::vector<wchar_t> buf;
  buf.resize(len);

  // written does NOT include NULL-terminator
  DWORD written = GetFullPathNameW(path.c_str(), len, buf.data(), nullptr);
  if (written == 0) {
    std::string error = LocalFileSystem::GetLastErrorAsString();
    std::string utf8_path = WindowsUtil::UnicodeToUTF8(path.c_str());
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Failed to normalize path \"", utf8_path,
                            "\", length: ", len, ": ", error));
  }

  return std::wstring(buf.data(), written);
}

static std::wstring NormalizePathAndConvertToUnicode(
  FileSystem& fs, const std::string& path, optional_ptr<FileOpener> opener) {
  std::string normalized_path = fs.ExpandPath(path, opener);
  std::wstring unicode_path = ConvertPathToUnicode(normalized_path);

  // We need to get absolute path to check the length. Normalizing it (removing
  // "." and "..", flipping forward slashes) is only required if the path is
  // long. We are doing it for all paths to not perform current working dir
  // resolving twice.
  std::wstring abs_path = ConvertPathToNormalizedAbsolute(unicode_path);

  if (abs_path.length() <= WINDOWS_MAX_SHORT_PATH ||
      abs_path.find(WINDOWS_LOCAL_LONG_PATH_PREFIX) == 0 ||
      abs_path.find(WINDOWS_UNC_LONG_PATH_PREFIX) == 0) {
    return abs_path;
  }

  if (abs_path.length() > WINDOWS_MAX_LONG_PATH) {
    std::string resolved_path = WindowsUtil::UnicodeToUTF8(abs_path.c_str());
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FILE_NAME_TOO_LONG),
      ERR_MSG(
        "Path is longer than Windows MAX_PATH, length: ", abs_path.length(),
        ", beginning: ", resolved_path.substr(0, 100), "[...]"));
  }

  if (abs_path.find(L"\\\\") == 0) {
    // Extended UNC paths use "\\?\UNC\server\share", so remove the original
    // leading "\\". See
    // https://learn.microsoft.com/en-us/windows/win32/fileio/naming-a-file#namespaces
    return WINDOWS_UNC_LONG_PATH_PREFIX + abs_path.substr(2);
  }

  return WINDOWS_LOCAL_LONG_PATH_PREFIX + abs_path;
}

FileExistence LocalFileSystem::TryFileExists(
  const std::string& filename, optional_ptr<FileOpener> opener,
  optional_ptr<irs::pg::SqlErrorData> error) {
  auto unicode_path = NormalizePathAndConvertToUnicode(*this, filename, opener);
  const wchar_t* wpath = unicode_path.c_str();
  struct _stati64 status;  // typos:ignore
  if (_wstati64(wpath, &status) != 0) {
    return StatFailure(filename, errno, error);
  }
  return (status.st_mode & S_IFREG) ? FileExistence::EXISTS
                                    : FileExistence::MISSING;
}
bool LocalFileSystem::IsPipe(const std::string& filename,
                             optional_ptr<FileOpener> opener) {
  auto unicode_path = NormalizePathAndConvertToUnicode(*this, filename, opener);
  const wchar_t* wpath = unicode_path.c_str();
  struct _stati64 status;  // typos:ignore
  const bool stat_ok = _wstati64(wpath, &status) == 0;
  return IsPipeOrThrow(filename, stat_ok,
                       stat_ok && (status.st_mode & _S_IFCHR), errno);
}
#endif

#ifndef _WIN32
// somehow sometimes this is missing
#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif

// Solaris
#ifndef O_DIRECT
#define O_DIRECT 0
#endif

namespace {

void DelayIfSlow() {
  SDB_IF_FAILURE("slow_local_file_io") { ThreadUtil::SleepMs(5); }
}

}  // namespace

static FileSyncMode SyncMode() {
  auto* runtime = irs::Runtime::Find();
  return runtime ? Settings::Get<FsyncModeSetting>(runtime->Config())
                 : FileSyncMode::STANDARD;
}

struct UnixFileHandle : public FileHandle {
 public:
  UnixFileHandle(FileSystem& file_system, std::string path, int fd,
                 FileOpenFlags flags)
    : FileHandle(file_system, std::move(path), std::move(flags)), fd(fd) {}
  ~UnixFileHandle() override { UnixFileHandle::Close(); }

  int fd;

  // Kept for logging purposes
  idx_t current_pos = 0;

 public:
  void Close() override {
    if (fd != -1) {
      close(fd);
      fd = -1;
      DUCKDB_LOG_FILE_SYSTEM_CLOSE((*this));
    }
  }
  bool IsPipe() override {
    const auto file_type = Type();
    return file_type == FileType::FILE_TYPE_FIFO ||
           file_type == FileType::FILE_TYPE_CHARDEV;
  }
  FileType Type();
  FileMetadata Stats();

 private:
  std::atomic<FileType> type{FileType::FILE_TYPE_INVALID};
};

static void CloseFileAndAppendError(int fd, std::string& extended_error) {
  if (close(fd) == -1) {
    absl::StrAppend(&extended_error,
                    ". Also, failed closing file: ", strerror(errno));
  }
}

static FileMetadata StatsFromStruct(struct stat s) {
  FileMetadata file_metadata;
  file_metadata.file_size = s.st_size;
  const auto modification_time = irs::ModificationTime(s);
  // with the fraction of a second, so that a file rewritten within the same
  // second gets another version tag
  const auto modification_seconds =
    Timestamp::FromEpochSeconds(static_cast<int64_t>(modification_time.tv_sec));
  file_metadata.last_modification_time = Timestamp::FromEpochMicroSeconds(
    AddOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(
      modification_seconds.value,
      static_cast<int64_t>(modification_time.tv_nsec) /
        Interval::NANOS_PER_MICRO));
  file_metadata.device_id = static_cast<idx_t>(s.st_dev);
  file_metadata.file_id = static_cast<idx_t>(s.st_ino);

  switch (s.st_mode & S_IFMT) {
    case S_IFBLK:
      file_metadata.file_type = FileType::FILE_TYPE_BLOCKDEV;
      break;
    case S_IFCHR:
      file_metadata.file_type = FileType::FILE_TYPE_CHARDEV;
      break;
    case S_IFIFO:
      file_metadata.file_type = FileType::FILE_TYPE_FIFO;
      break;
    case S_IFDIR:
      file_metadata.file_type = FileType::FILE_TYPE_DIR;
      break;
    case S_IFLNK:
      file_metadata.file_type = FileType::FILE_TYPE_LINK;
      break;
    case S_IFREG:
      file_metadata.file_type = FileType::FILE_TYPE_REGULAR;
      break;
    case S_IFSOCK:
      file_metadata.file_type = FileType::FILE_TYPE_SOCKET;
      break;
    default:
      file_metadata.file_type = FileType::FILE_TYPE_INVALID;
      break;
  }

  return file_metadata;
}

static FileMetadata StatsInternal(int fd, const std::string& path) {
  struct stat s;
  if (fstat(fd, &s) == -1) {
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Failed to get stats for file \"", path,
                            "\": ", strerror(errno)));
  }
  return StatsFromStruct(s);
}

#ifdef F_OFD_SETLK
static constexpr int SET_FILE_LOCK = F_OFD_SETLK;
static constexpr int GET_FILE_LOCK = F_OFD_GETLK;
#else
static constexpr int SET_FILE_LOCK = F_SETLK;
static constexpr int GET_FILE_LOCK = F_GETLK;
#endif

// Apply a fcntl advisory lock per flags.Lock(); throws (and closes fd) on
// failure. Shared by OpenFile and MemoryMapFile.
static void TryAcquireFileLock(FileSystem& fs, int fd, const std::string& path,
                               FileOpenFlags flags) {
  if (flags.Lock() == FileLockType::NO_LOCK) {
    return;
  }
  if (StatsInternal(fd, path).file_type != FileType::FILE_TYPE_REGULAR) {
    return;
  }
  struct flock fl;
  memset(&fl, 0, sizeof fl);
  fl.l_type = flags.Lock() == FileLockType::READ_LOCK ? F_RDLCK : F_WRLCK;
  fl.l_whence = SEEK_SET;
  fl.l_start = 0;
  fl.l_len = 0;
  int rc = fcntl(fd, SET_FILE_LOCK, &fl);
  int retained_errno = errno;
  bool has_error = rc == -1;
  std::string extended_error;
  if (has_error) {
    if (retained_errno == ENOTSUP) {
      if (flags.Lock() == FileLockType::READ_LOCK) {
        // file lock not supported here; ignore for read-only
        return;
      }
      extended_error =
        "File locks are not supported for this file system, cannot open the "
        "file in "
        "read-write mode. Try opening the file in read-only mode";
    }
  }
  if (!has_error) {
    return;
  }
  if (extended_error.empty()) {
    // who is holding the lock?
    rc = fcntl(fd, GET_FILE_LOCK, &fl);
    if (rc == -1) {
      extended_error = strerror(errno);
    } else if (fl.l_type == F_UNLCK || fl.l_pid <= 0) {
      extended_error = "Conflicting lock is held by another open of this file";
    } else if (fl.l_pid == ProcessUtil::CurrentProcessId()) {
      extended_error =
        "Lock is already held in current process, likely another SereneDB "
        "instance";
    } else {
      auto process = ProcessUtil::GetProcessDescription(fs, fl.l_pid);
      if (!process.empty()) {
        extended_error = absl::StrCat("Conflicting lock is held in ", process);
      }
    }
    if (flags.Lock() == FileLockType::WRITE_LOCK) {
      // could we get a read lock?
      fl.l_type = F_RDLCK;
      fl.l_start = 0;
      fl.l_len = 0;
      fl.l_pid = 0;
      rc = fcntl(fd, GET_FILE_LOCK, &fl);
      if (rc != -1 && fl.l_type == F_UNLCK) {
        extended_error +=
          ". However, you would be able to open this database in read-only "
          "mode, e.g. by "
          "using the -readonly parameter in the CLI";
      }
    }
  }
  CloseFileAndAppendError(fd, extended_error);
  const auto code = [&] {
    switch (retained_errno) {
      case EAGAIN:
      case EACCES:
        return ERRCODE_LOCK_NOT_AVAILABLE;
      case ENOTSUP:
        return ERRCODE_FEATURE_NOT_SUPPORTED;
      default:
        return irs::pg::ErrcodeForFileAccess(retained_errno);
    }
  }();
  THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG("Could not set lock on file \"", path,
                                          "\": ", extended_error));
}

bool LocalFileSystem::IsPrivateFile(const std::string& path_p,
                                    FileOpener* opener) {
  auto path = FileSystem::ExpandPath(path_p, opener);

  struct stat st;

  if (lstat(path.c_str(), &st) != 0) {
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Failed to stat '", path_p,
                            "' when checking file permissions, file may be "
                            "missing or have incorrect permissions"));
  }

  // If group or other have any permission, the file is not private
  if (st.st_mode &
      (S_IRGRP | S_IWGRP | S_IXGRP | S_IROTH | S_IWOTH | S_IXOTH)) {
    return false;
  }

  return true;
}

std::unique_ptr<FileHandle> LocalFileSystem::OpenFile(
  const std::string& path_p, FileOpenFlags flags,
  optional_ptr<FileOpener> opener) {
  auto path = ExpandPath(path_p, opener);
  if (flags.Compression() != FileCompressionType::UNCOMPRESSED) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Unsupported compression type for default file system"));
  }

  flags.Verify();

  int open_flags = 0;
  bool open_read = flags.OpenForReading();
  bool open_write = flags.OpenForWriting();
  if (open_read && open_write) {
    open_flags = O_RDWR;
  } else if (open_read) {
    open_flags = O_RDONLY;
  } else if (open_write) {
    open_flags = O_WRONLY;
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("READ, WRITE or both should be specified when opening a file"));
  }
  open_flags |= O_CLOEXEC;
  if (open_write) {
    // need Read or Write
    D_ASSERT(flags.OpenForWriting());
    if (flags.CreateFileIfNotExists() || flags.OverwriteExistingFile()) {
      open_flags |= O_CREAT;
    }
    if (flags.OpenForAppending()) {
      open_flags |= O_APPEND;
    }
  }
  if (flags.DirectIO()) {
#if defined(__sun) && defined(__SVR4)
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("DIRECT_IO not supported on Solaris"));
#endif
#if defined(__DARWIN__) || defined(__APPLE__) || defined(__OpenBSD__)
    // OSX does not have O_DIRECT, instead we need to use fcntl afterwards to
    // support direct IO
#else
    open_flags |= O_DIRECT;
#endif
  }

  // Determine permissions
  mode_t filesec;
  if (flags.CreatePrivateFile()) {
    open_flags |= O_EXCL;  // Ensure we error on existing files or the
                           // permissions may not set
    filesec = 0600;
  } else {
    filesec = 0666;
  }

  if (flags.ExclusiveCreate()) {
    open_flags |= O_EXCL;
  }

  // Open the file
  int fd = open(path.c_str(), open_flags, filesec);

  if (fd == -1) {
    if (flags.ReturnNullIfNotExists() && errno == ENOENT) {
      return nullptr;
    }
    if (flags.ReturnNullIfExists() && errno == EEXIST) {
      return nullptr;
    }
    THROW_SQL_ERROR(
      ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
      ERR_MSG("Cannot open file \"", path, "\": ", strerror(errno)));
  }

#if defined(__DARWIN__) || defined(__APPLE__)
  if (flags.DirectIO()) {
    // OSX requires fcntl for Direct IO
    int rc = fcntl(fd, F_NOCACHE, 1);
    if (rc == -1) {
      int retained_errno = errno;
      std::string extended_error = strerror(retained_errno);
      CloseFileAndAppendError(fd, extended_error);
      THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(retained_errno)),
                      ERR_MSG("Could not enable direct IO for file \"", path,
                              "\": ", extended_error));
    }
  }
#endif

  TryAcquireFileLock(*this, fd, path, flags);

  auto file_handle = std::make_unique<UnixFileHandle>(*this, path, fd, flags);
  if (flags.OverwriteExistingFile() &&
      StatsInternal(fd, path).file_type == FileType::FILE_TYPE_REGULAR) {
    Truncate(*file_handle, 0);
  }
  if (opener) {
    file_handle->TryAddLogger(*opener);
    DUCKDB_LOG_FILE_SYSTEM_OPEN((*file_handle));
  }
  return std::move(file_handle);
}

void LocalFileSystem::SetFilePointer(FileHandle& handle, idx_t location) {
  int fd = downCast<UnixFileHandle>(handle).fd;
  off_t offset = lseek(fd, UnsafeNumericCast<off_t>(location), SEEK_SET);
  if (offset == (off_t)-1) {
    THROW_SQL_ERROR(
      ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
      ERR_MSG("Could not seek to location ", location, " for file \"",
              handle.path, "\": ", strerror(errno)));
  }
}

idx_t LocalFileSystem::GetFilePointer(FileHandle& handle) {
  int fd = downCast<UnixFileHandle>(handle).fd;
  off_t position = lseek(fd, 0, SEEK_CUR);
  if (position == (off_t)-1) {
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Could not get file position file \"", handle.path,
                            "\": ", strerror(errno)));
  }
  return UnsafeNumericCast<idx_t>(position);
}

bool LocalFileSystem::TryReadWithoutWaiting(FileHandle& handle, void* buffer,
                                            idx_t nr_bytes, idx_t location) {
#if defined(__linux__) && defined(RWF_NOWAIT)
  SDB_IF_FAILURE("slow_local_file_io") { return false; }
  auto& unix_handle = downCast<UnixFileHandle>(handle);
  const auto bytes_to_read = nr_bytes;
  const auto start = location;
  auto read_buffer = char_ptr_cast(buffer);
  while (nr_bytes > 0) {
    iovec io{read_buffer, nr_bytes};
    const auto bytes_read = ::preadv2(unix_handle.fd, &io, 1,
                                      NumericCast<off_t>(location), RWF_NOWAIT);
    if (bytes_read <= 0) {
      return false;
    }
    read_buffer += bytes_read;
    nr_bytes -= NumericCast<idx_t>(bytes_read);
    location += NumericCast<idx_t>(bytes_read);
  }
  DUCKDB_LOG_FILE_SYSTEM_READ(handle, bytes_to_read, start);
  return true;
#else
  return false;
#endif
}

void LocalFileSystem::Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
                           idx_t location) {
  DelayIfSlow();
  auto bytes_to_read = nr_bytes;
  auto& unix_handle = downCast<UnixFileHandle>(handle);
  int fd = unix_handle.fd;
  auto read_buffer = char_ptr_cast(buffer);
  while (nr_bytes > 0) {
    int64_t bytes_read =
      pread(fd, read_buffer, UnsafeNumericCast<size_t>(nr_bytes),
            UnsafeNumericCast<off_t>(location));
    if (bytes_read == -1) {
      THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                      ERR_MSG("Could not read from file \"", handle.path,
                              "\": ", strerror(errno)));
    }
    if (bytes_read == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Could not read enough bytes from file \"",
                              handle.path, "\": attempted to read ", nr_bytes,
                              " bytes from location ", location));
    }
    read_buffer += bytes_read;
    nr_bytes -= bytes_read;
    location += UnsafeNumericCast<idx_t>(bytes_read);
  }

  DUCKDB_LOG_FILE_SYSTEM_READ(
    handle, bytes_to_read, location - UnsafeNumericCast<idx_t>(bytes_to_read));
}

void LocalFileSystem::ReadScattered(FileHandle& handle,
                                    std::span<const FileReadTarget> targets,
                                    idx_t location) {
  DelayIfSlow();
  auto& unix_handle = downCast<UnixFileHandle>(handle);
  iovec vectors[IOV_MAX];
  for (idx_t next = 0; next < targets.size();) {
    if (!targets[next].data || targets[next].size == 0) {
      location += targets[next].size;
      next++;
      continue;
    }
    int count = 0;
    idx_t run_bytes = 0;
    for (; next < targets.size() && targets[next].data &&
           targets[next].size > 0 && count < IOV_MAX;
         next++) {
      vectors[count++] = {targets[next].data, targets[next].size};
      run_bytes += targets[next].size;
    }
    const auto run_start = location;
    for (auto* vector = vectors; location < run_start + run_bytes;) {
      auto bytes_read = preadv(unix_handle.fd, vector, count,
                               UnsafeNumericCast<off_t>(location));
      if (bytes_read == -1) {
        THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                        ERR_MSG("Could not read from file \"", handle.path,
                                "\": ", strerror(errno)));
      }
      if (bytes_read == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_IO_ERROR),
          ERR_MSG("Could not read enough bytes from file \"", handle.path,
                  "\": attempted to read ", run_start + run_bytes - location,
                  " bytes from location ", location));
      }
      location += UnsafeNumericCast<idx_t>(bytes_read);
      for (; count > 0 &&
             UnsafeNumericCast<size_t>(bytes_read) >= vector->iov_len;
           vector++, count--) {
        bytes_read -= UnsafeNumericCast<ssize_t>(vector->iov_len);
      }
      if (bytes_read > 0) {
        vector->iov_base =
          static_cast<data_ptr_t>(vector->iov_base) + bytes_read;
        vector->iov_len -= UnsafeNumericCast<size_t>(bytes_read);
      }
    }
    DUCKDB_LOG_FILE_SYSTEM_READ(handle, run_bytes, run_start);
  }
}

int64_t LocalFileSystem::Read(FileHandle& handle, void* buffer,
                              int64_t nr_bytes) {
  DelayIfSlow();
  auto& unix_handle = downCast<UnixFileHandle>(handle);
  int fd = unix_handle.fd;
  int64_t bytes_read = read(fd, buffer, UnsafeNumericCast<size_t>(nr_bytes));
  if (bytes_read == -1) {
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Could not read from file \"", handle.path,
                            "\": ", strerror(errno)));
  }

  DUCKDB_LOG_FILE_SYSTEM_READ(handle, bytes_read, unix_handle.current_pos);
  unix_handle.current_pos += UnsafeNumericCast<idx_t>(bytes_read);

  return bytes_read;
}

void LocalFileSystem::Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
                            idx_t location) {
  DelayIfSlow();
  auto& unix_handle = downCast<UnixFileHandle>(handle);
  int fd = unix_handle.fd;
  auto write_buffer = char_ptr_cast(buffer);

  auto bytes_to_write = nr_bytes;
  auto current_location = location;

  while (bytes_to_write > 0) {
    int64_t bytes_written =
      pwrite(fd, write_buffer, UnsafeNumericCast<size_t>(bytes_to_write),
             UnsafeNumericCast<off_t>(current_location));
    if (bytes_written < 0 || bytes_written > bytes_to_write) {
      THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                      ERR_MSG("Could not write file \"", handle.path,
                              "\": ", strerror(errno)));
    }
    if (bytes_written == 0) {
      THROW_SQL_ERROR(
        ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
        ERR_MSG("Could not write to file \"", handle.path,
                "\" - attempted to write 0 bytes: ", strerror(errno)));
    }
    write_buffer += bytes_written;
    bytes_to_write -= bytes_written;
    current_location += UnsafeNumericCast<idx_t>(bytes_written);
  }

  DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, nr_bytes, location);
}

int64_t LocalFileSystem::Write(FileHandle& handle, void* buffer,
                               int64_t nr_bytes) {
  DelayIfSlow();
  auto& unix_handle = downCast<UnixFileHandle>(handle);
  int fd = unix_handle.fd;

  auto bytes_to_write = nr_bytes;
  while (bytes_to_write > 0) {
    auto bytes_to_write_this_call = std::min<idx_t>(
      idx_t(std::numeric_limits<int32_t>::max()), idx_t(bytes_to_write));
    int64_t current_bytes_written = write(fd, buffer, bytes_to_write_this_call);
    if (current_bytes_written <= 0 ||
        idx_t(current_bytes_written) > bytes_to_write_this_call) {
      THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                      ERR_MSG("Could not write file \"", handle.path,
                              "\": ", strerror(errno)));
    }
    buffer = (void*)(data_ptr_cast(buffer) + current_bytes_written);
    bytes_to_write -= current_bytes_written;
  }

  DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, nr_bytes, unix_handle.current_pos);
  unix_handle.current_pos += UnsafeNumericCast<idx_t>(nr_bytes);

  return nr_bytes;
}

bool LocalFileSystem::Trim(FileHandle& handle, idx_t offset_bytes,
                           idx_t length_bytes) {
  bool trimmed = false;
#if defined(DUCKDB_RUN_SLOW_VERIFIERS) || defined(DUCKDB_ALTERNATIVE_VERIFY)
  std::vector<char> zeros(length_bytes, '\0');
  Write(handle, zeros.data(), length_bytes, offset_bytes);
  trimmed = true;
#endif
#if defined(__linux__)
  // FALLOC_FL_PUNCH_HOLE requires glibc 2.18 or up
#if __GLIBC__ < 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ < 18)
  // Nothing
#else
  int fd = downCast<UnixFileHandle>(handle).fd;
  int res = fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
                      UnsafeNumericCast<int64_t>(offset_bytes),
                      UnsafeNumericCast<int64_t>(length_bytes));
  trimmed = (res == 0);
#endif
#endif
  return trimmed;
}

int64_t LocalFileSystem::GetFileSize(FileHandle& handle) {
  return downCast<UnixFileHandle>(handle).Stats().file_size;
}

timestamp_t LocalFileSystem::GetLastModifiedTime(FileHandle& handle) {
  return downCast<UnixFileHandle>(handle).Stats().last_modification_time;
}

FileMetadata UnixFileHandle::Stats() {
  auto stats = StatsInternal(fd, path);
  type.store(stats.file_type, std::memory_order_relaxed);
  return stats;
}

FileType UnixFileHandle::Type() {
  const auto known = type.load(std::memory_order_relaxed);
  return known == FileType::FILE_TYPE_INVALID ? Stats().file_type : known;
}

FileType LocalFileSystem::GetFileType(FileHandle& handle) {
  return downCast<UnixFileHandle>(handle).Type();
}

FileMetadata LocalFileSystem::Stats(FileHandle& handle) {
  auto file_metadata = downCast<UnixFileHandle>(handle).Stats();
  file_metadata.version_tag = VersionTagFromMetadata(file_metadata);
  return file_metadata;
}

std::optional<FileMetadata> LocalFileSystem::GetStatsIfExists(
  const OpenFileInfo& file, optional_ptr<FileOpener> opener) {
  const auto& path_p = file.path;
  if (path_p.empty()) {
    return std::nullopt;
  }
  auto path = ExpandPath(path_p, opener);
  struct stat status;
  if (stat(path.c_str(), &status) != 0) {
    auto retained_errno = errno;
    if (retained_errno == ENOENT || retained_errno == ENOTDIR) {
      return std::nullopt;
    }
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(retained_errno)),
                    ERR_MSG("Failed to get stats for path \"", path_p,
                            "\": ", strerror(retained_errno)));
  }
  auto file_metadata = StatsFromStruct(status);
  file_metadata.version_tag = VersionTagFromMetadata(file_metadata);
  return file_metadata;
}

void LocalFileSystem::Truncate(FileHandle& handle, int64_t new_size) {
  int fd = downCast<UnixFileHandle>(handle).fd;
  if (ftruncate(fd, new_size) != 0) {
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Could not truncate file \"", handle.path,
                            "\": ", strerror(errno)));
  }
}

FileExistence LocalFileSystem::TryDirectoryExists(
  const std::string& directory, optional_ptr<FileOpener> opener,
  optional_ptr<irs::pg::SqlErrorData> error) {
  if (directory.empty()) {
    return FileExistence::MISSING;
  }
  auto normalized_dir = ExpandPath(directory, opener);
  struct stat status;
  if (stat(normalized_dir.c_str(), &status) != 0) {
    return StatFailure(normalized_dir, errno, error);
  }
  return S_ISDIR(status.st_mode) ? FileExistence::EXISTS
                                 : FileExistence::MISSING;
}

void LocalFileSystem::CreateDirectory(const std::string& directory,
                                      optional_ptr<FileOpener> opener) {
  CreateDirectoryExtended(directory, {CreateDirectoryMode::SINGLE}, opener);
}

void LocalFileSystem::CreateDirectoriesRecursive(
  const std::string& path, optional_ptr<FileOpener> opener) {
  CreateDirectoryExtended(path, {CreateDirectoryMode::RECURSIVE}, opener);
}

bool LocalFileSystem::CreateDirectoryExtended(
  const std::string& directory, const CreateDirectoryOptions& options,
  optional_ptr<FileOpener> opener) {
  if (options.mode == CreateDirectoryMode::RECURSIVE) {
    return FileSystem::CreateDirectoryExtended(directory, options, opener);
  }
  if (options.mode != CreateDirectoryMode::SINGLE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unknown CreateDirectoryMode"));
  }
  auto normalized_dir = ExpandPath(directory, opener);
  if (mkdir(normalized_dir.c_str(), options.owner_only ? 0700 : 0755) == 0) {
    if (options.sync) {
      SyncDirectory(Path::FromString(normalized_dir).Parent().ToString(),
                    opener);
    }
    return true;
  }
  auto error = errno;
  if (error == EEXIST) {
    struct stat st;
    if (stat(normalized_dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) {
      return false;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(error)),
                  ERR_MSG("Failed to create directory \"", directory,
                          "\": ", strerror(error)));
}

int RemoveDirectoryRecursive(const char* path) {
  DIR* d = opendir(path);
  int r = -1;

  if (d) {
    struct dirent* p;
    r = 0;
    while (!r && (p = readdir(d))) {
      int r2 = -1;
      /* Skip the names "." and ".." as we don't want to recurse on them. */
      if (!strcmp(p->d_name, ".") || !strcmp(p->d_name, "..")) {
        continue;
      }
      const auto child = absl::StrCat(path, "/", p->d_name);
      struct stat statbuf;
      if (!lstat(child.c_str(), &statbuf)) {
        if (S_ISDIR(statbuf.st_mode)) {
          r2 = RemoveDirectoryRecursive(child.c_str());
        } else {
          r2 = unlink(child.c_str());
        }
      }
      r = r2;
    }
    const int error = errno;
    closedir(d);
    errno = error;
  }
  if (!r) {
    r = rmdir(path);
  }
  return r;
}

void LocalFileSystem::RemoveDirectory(const std::string& directory,
                                      optional_ptr<FileOpener> opener) {
  RemoveDirectoryExtended(directory, {RemoveDirectoryMode::RECURSIVE}, opener);
}

bool LocalFileSystem::RemoveDirectoryExtended(
  const std::string& directory, const RemoveDirectoryOptions& options,
  optional_ptr<FileOpener> opener) {
  if (options.mode == RemoveDirectoryMode::RECURSIVE) {
    auto normalized_dir = ExpandPath(directory, opener);
    if (RemoveDirectoryRecursive(normalized_dir.c_str()) == 0) {
      return true;
    }
    const int error = errno;
    if (options.strict && error != ENOENT) {
      THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(error)),
                      ERR_MSG("Could not remove directory \"", directory,
                              "\": ", strerror(error)));
    }
    return false;
  }
  if (options.mode != RemoveDirectoryMode::SINGLE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unknown RemoveDirectoryMode"));
  }
  auto normalized_dir = ExpandPath(directory, opener);
  if (rmdir(normalized_dir.c_str()) == 0) {
    return true;
  }
  if (errno == ENOENT || errno == ENOTEMPTY || errno == EEXIST) {
    return false;
  }
  THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                  ERR_MSG("Failed to remove empty directory \"", directory,
                          "\": ", strerror(errno)));
}

void LocalFileSystem::RemoveFile(const std::string& filename,
                                 optional_ptr<FileOpener> opener) {
  auto normalized_file = ExpandPath(filename, opener);
  if (std::remove(normalized_file.c_str()) != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
      ERR_MSG("Could not remove file \"", filename, "\": ", strerror(errno)));
  }
}

bool LocalFileSystem::TryRemoveFile(const std::string& filename,
                                    optional_ptr<FileOpener> opener) {
  auto normalized_file = ExpandPath(filename, opener);
  if (::unlink(normalized_file.c_str()) == 0) {
    return true;
  }
  const int error = errno;
  if (error == ENOENT || error == ENOTDIR || error == EISDIR) {
    return false;
  }
  THROW_SQL_ERROR(
    ERR_CODE(irs::pg::ErrcodeForFileAccess(error)),
    ERR_MSG("Could not remove file \"", filename, "\": ", strerror(error)));
}

bool LocalFileSystem::ListFilesExtended(
  const std::string& directory,
  const std::function<void(OpenFileInfo& info)>& callback,
  optional_ptr<FileOpener> opener, const ListFilesOptions& options) {
  if (options.recursive) {
    return WalkFiles(directory, callback, opener, options);
  }
  auto normalized_dir = ExpandPath(directory, opener);
  auto dir = opendir(normalized_dir.c_str());
  if (!dir) {
    const int error = errno;
    if (options.strict && error != ENOENT && error != ENOTDIR) {
      THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(error)),
                      ERR_MSG("Could not list directory \"", directory,
                              "\": ", strerror(error)));
    }
    return false;
  }

  // RAII wrapper around DIR to automatically free on exceptions in callback
  std::unique_ptr<DIR, std::function<void(DIR*)>> dir_unique_ptr(
    dir, [](DIR* d) { closedir(d); });

  struct dirent* ent;
  // loop over all files in the directory
  while (true) {
    errno = 0;
    ent = readdir(dir);
    if (!ent) {
      const int error = errno;
      if (options.strict && error != 0) {
        THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(error)),
                        ERR_MSG("Could not list directory \"", directory,
                                "\": ", strerror(error)));
      }
      break;
    }
    OpenFileInfo info(ent->d_name);
    auto& name = info.path;
    // skip . .. and empty files
    if (name.empty() || name == "." || name == "..") {
      continue;
    }
    // now stat the file to figure out if it is a regular file or directory
    struct stat status;
    auto res = fstatat(dirfd(dir), name.c_str(), &status, 0);
    if (res != 0) {
      const int error = errno;
      if (options.strict && error != ENOENT) {
        THROW_SQL_ERROR(
          ERR_CODE(irs::pg::ErrcodeForFileAccess(error)),
          ERR_MSG("Could not stat \"", JoinPath(normalized_dir, name),
                  "\": ", strerror(error)));
      }
      continue;
    }
    if (!S_ISREG(status.st_mode) && !S_ISDIR(status.st_mode)) {
      // not a file or directory: skip
      continue;
    }
    info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
    info.extended_info->directory = S_ISDIR(status.st_mode);
    FillFileOptions(StatsFromStruct(status), *info.extended_info);

    // invoke callback
    callback(info);
  }
  return true;
}

[[noreturn]] static void ThrowSyncFailure(const char* kind,
                                          const std::string& path, int error) {
  THROW_SQL_ERROR(
    ERR_CODE(irs::pg::ErrcodeForFileAccess(error)),
    ERR_MSG("Could not fsync ", kind, " \"", path, "\": ", strerror(error)));
}

void LocalFileSystem::FileSync(FileHandle& handle) {
  auto& unix_handle = downCast<UnixFileHandle>(handle);
  auto fsync_mode = SyncMode();
  if (fsync_mode == FileSyncMode::NONE) {
    return;
  }
  int fd = unix_handle.fd;

#ifdef F_FULLFSYNC
  // On macOS and iOS, fsync() doesn't guarantee durability past power failures.
  // fcntl(F_FULLFSYNC) is required for that purpose. Some filesystems don't
  // support fcntl(F_FULLFSYNC), and require a fallback to fsync().
  if (fsync_mode == FileSyncMode::FULL && ::fcntl(fd, F_FULLFSYNC) == 0) {
    return;
  }
#endif  // F_FULLFSYNC

#ifdef __linux__
  bool sync_success = ::fdatasync(fd) == 0;
#else
  bool sync_success = ::fsync(fd) == 0;
#endif  // __linux__

  if (sync_success) {
    return;
  }
  const int error = errno;
  ThrowSyncFailure("file", handle.GetPath(), error);
}

void LocalFileSystem::HintWriteback(FileHandle& handle, idx_t location,
                                    idx_t nr_bytes) {
#ifdef __linux__
  auto& unix_handle = downCast<UnixFileHandle>(handle);
  if (SyncMode() == FileSyncMode::NONE) {
    return;
  }
  ::sync_file_range(unix_handle.fd, NumericCast<off64_t>(location),
                    NumericCast<off64_t>(nr_bytes), SYNC_FILE_RANGE_WRITE);
#endif
}

void LocalFileSystem::HintRead(FileHandle& handle, idx_t location,
                               idx_t nr_bytes) {
#ifdef __linux__
  ::posix_fadvise(downCast<UnixFileHandle>(handle).fd,
                  NumericCast<off_t>(location), NumericCast<off_t>(nr_bytes),
                  POSIX_FADV_WILLNEED);
#endif
}

void LocalFileSystem::SyncDirectory(const std::string& directory,
                                    optional_ptr<FileOpener> opener) {
  if (SyncMode() == FileSyncMode::NONE) {
    return;
  }
  auto path = ExpandPath(directory, opener);
  TaskScheduler::BlockingScope blocking;
  int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd == -1) {
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Could not open directory \"", path,
                            "\" to sync it: ", strerror(errno)));
  }
  const bool synced = ::fsync(fd) == 0;
  const int sync_errno = errno;
  ::close(fd);
  if (synced) {
    return;
  }
  ThrowSyncFailure("directory", path, sync_errno);
}

FileSyncParallelism LocalFileSystem::SyncParallelism(FileHandle& handle) {
#if defined(__linux__)
  struct statfs fs_info;
  if (fstatfs(downCast<UnixFileHandle>(handle).fd, &fs_info) != 0) {
    return FileSyncParallelism::SERIAL;
  }
  static constexpr uint32_t NFS_MAGIC = 0x6969;
  static constexpr uint32_t CIFS_MAGIC = 0xFF534D42;
  static constexpr uint32_t SMB2_MAGIC = 0xFE534D42;
  static constexpr uint32_t SMB_MAGIC = 0x517B;
  static constexpr uint32_t FUSE_MAGIC = 0x65735546;
  static constexpr uint32_t V9FS_MAGIC = 0x01021997;
  static constexpr uint32_t CODA_MAGIC = 0x73757245;
  static constexpr uint32_t AFS_MAGIC = 0x5346414F;
  static constexpr uint32_t LUSTRE_MAGIC = 0x0BD00BD0;
  static constexpr uint32_t CEPH_MAGIC = 0x00C36400;
  static constexpr uint32_t IBRIX_MAGIC = 0x013111A8;
  static constexpr uint32_t ACFS_MAGIC = 0x61756673;
  static constexpr uint32_t BEEGFS_MAGIC = 0x0062656C;
  static constexpr uint32_t VXFS_CLUSTER_MAGIC = 0xA501FCF5;
  switch (static_cast<uint32_t>(fs_info.f_type)) {
    case NFS_MAGIC:
    case CIFS_MAGIC:
    case SMB2_MAGIC:
    case SMB_MAGIC:
    case FUSE_MAGIC:
    case V9FS_MAGIC:
    case CODA_MAGIC:
    case AFS_MAGIC:
    case LUSTRE_MAGIC:
    case CEPH_MAGIC:
    case IBRIX_MAGIC:
    case ACFS_MAGIC:
    case BEEGFS_MAGIC:
    case VXFS_CLUSTER_MAGIC:
      return FileSyncParallelism::PARALLEL;
    default:
      return FileSyncParallelism::SERIAL;
  }
#elif defined(__APPLE__)
  struct statfs fs_info;
  if (fstatfs(downCast<UnixFileHandle>(handle).fd, &fs_info) != 0) {
    return FileSyncParallelism::SERIAL;
  }
  const std::string_view fs_name(fs_info.f_fstypename);
  if (fs_name == "nfs" || fs_name == "smbfs" || fs_name == "afpfs" ||
      fs_name == "webdav" || absl::StartsWith(fs_name, "fuse") ||
      fs_name == "macfuse" || fs_name == "osxfuse") {
    return FileSyncParallelism::PARALLEL;
  }
  return FileSyncParallelism::SERIAL;
#else
  return FileSyncParallelism::SERIAL;
#endif
}

void LocalFileSystem::MoveFile(const std::string& source,
                               const std::string& target,
                               optional_ptr<FileOpener> opener) {
  auto normalized_source = ExpandPath(source, opener);
  auto normalized_target = ExpandPath(target, opener);
  //! FIXME: rename does not guarantee atomicity or overwriting target file if
  //! it exists
  if (rename(normalized_source.c_str(), normalized_target.c_str()) != 0) {
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Could not rename file \"", source, "\" to \"",
                            target, "\": ", strerror(errno)));
  }
}

std::string LocalFileSystem::GetLastErrorAsString() { return std::string(); }

bool LocalFileSystem::TryCanonicalizeExistingPath(std::string& input) {
  char resolved[PATH_MAX];
  if (!realpath(input.c_str(), resolved)) {
    return false;
  }
  input = resolved;
  return true;
}

bool LocalFileSystem::PathStartsWithDrive(const std::string& path) {
  return false;
}

bool LocalFileSystem::IsPathAbsolute(const std::string& path) {
  return FileSystem::IsPathAbsolute(path);
}

std::string LocalFileSystem::MakePathAbsolute(const std::string& path_p,
                                              optional_ptr<FileOpener> opener) {
  auto parsed = Path::FromString(ExpandPath(path_p, opener));
  return (parsed.IsAbsolute()
            ? parsed
            : Path::FromString(GetWorkingDirectory()).Join(parsed))
    .ToString();
}

//===----------------------------------------------------------------------===//
// Memory-mapped files (Unix)
//===----------------------------------------------------------------------===//
class UnixMemoryMappedFile : public MemoryMappedFile {
 public:
  UnixMemoryMappedFile(std::string path_p, FileOpenFlags flags_p, int fd_p,
                       data_ptr_t data_p, idx_t size_p, idx_t tail_p);
  ~UnixMemoryMappedFile() override;

  void Sync() override;
  bool Trim(idx_t offset, idx_t length) override;
  void Close() override;
  void Advise(MappedFileAccess access) override;
  void Prefetch(idx_t location, idx_t nr_bytes) override;
  void Populate(idx_t location, idx_t nr_bytes) override;
  void Evict(idx_t location, idx_t nr_bytes) override;
  void Release(idx_t location, idx_t nr_bytes) override;
  bool IsCached(idx_t location, idx_t nr_bytes) override;

 private:
  std::pair<idx_t, idx_t> DropPages(idx_t location, idx_t nr_bytes);

  int fd;
};

namespace {

constexpr idx_t WILL_NEED_CHUNK = 128 * 1024;

}  // namespace

UnixMemoryMappedFile::UnixMemoryMappedFile(std::string path_p,
                                           FileOpenFlags flags_p, int fd_p,
                                           data_ptr_t data_p, idx_t size_p,
                                           idx_t tail_p)
  : MemoryMappedFile(std::move(path_p), std::move(flags_p), data_p, size_p),
    fd(fd_p) {
  tail = tail_p;
}

UnixMemoryMappedFile::~UnixMemoryMappedFile() {
  try {
    UnixMemoryMappedFile::Close();
  } catch (...) {
    // not allowed to throw in destructor
  }
}

void UnixMemoryMappedFile::Sync() {
  if (data == nullptr || size == 0) {
    return;
  }
  if (msync(data, size, MS_SYNC) != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
      ERR_MSG("Could not msync file \"", path, "\": ", strerror(errno)));
  }
}

bool UnixMemoryMappedFile::Trim(idx_t offset, idx_t length) {
#if defined(__linux__) && \
  !(defined(__GLIBC__) && \
    (__GLIBC__ < 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ < 18)))
  int rc = fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
                     NumericCast<off_t>(offset), NumericCast<off_t>(length));
  return rc == 0;
#else
  (void)offset;
  (void)length;
  return false;
#endif
}

void UnixMemoryMappedFile::Close() {
  if (data != nullptr) {
    munmap(data, size + tail);
    data = nullptr;
    size = 0;
    tail = 0;
  }
  if (fd != -1) {
    close(fd);
    fd = -1;
  }
}

void UnixMemoryMappedFile::Advise(MappedFileAccess access) {
  if (data == nullptr || size == 0) {
    return;
  }
  int advice = MADV_NORMAL;
  if (access == MappedFileAccess::SEQUENTIAL) {
    advice = MADV_SEQUENTIAL;
  } else if (access == MappedFileAccess::RANDOM) {
    advice = MADV_RANDOM;
  }
  ::madvise(data, size, advice);
}

void UnixMemoryMappedFile::Prefetch(idx_t location, idx_t nr_bytes) {
  if (location >= size) {
    return;
  }
  nr_bytes = std::min(nr_bytes, size - location);
  for (idx_t at = 0, chunk = 0; at < nr_bytes; at += chunk) {
    chunk = std::min(WILL_NEED_CHUNK - (location + at) % WILL_NEED_CHUNK,
                     nr_bytes - at);
#ifdef __APPLE__
    radvisory advice;
    advice.ra_offset = NumericCast<off_t>(location + at);
    advice.ra_count = NumericCast<int>(chunk);
    ::fcntl(fd, F_RDADVISE, &advice);
#else
    ::posix_fadvise(fd, NumericCast<off_t>(location + at),
                    NumericCast<off_t>(chunk), POSIX_FADV_WILLNEED);
#endif
  }
}

void UnixMemoryMappedFile::Populate(idx_t location, idx_t nr_bytes) {
  if (location >= size) {
    return;
  }
  nr_bytes = std::min(nr_bytes, size - location);
  Prefetch(location, nr_bytes);
#ifdef MADV_POPULATE_READ
  static const auto page = NumericCast<idx_t>(sysconf(_SC_PAGESIZE));
  const auto begin = location / page * page;
  const auto end = AlignValue(location + nr_bytes, page);
  ::madvise(data + begin, end - begin, MADV_POPULATE_READ);
#endif
}

std::pair<idx_t, idx_t> UnixMemoryMappedFile::DropPages(idx_t location,
                                                        idx_t nr_bytes) {
  if (location >= size) {
    return {0, 0};
  }
  nr_bytes = std::min(nr_bytes, size - location);
  static const auto page = NumericCast<idx_t>(sysconf(_SC_PAGESIZE));
  const auto begin = AlignValue(location, page);
  const auto end = (location + nr_bytes) / page * page;
  if (begin >= end) {
    return {0, 0};
  }
  ::madvise(data + begin, end - begin, MADV_DONTNEED);
  return {begin, end};
}

void UnixMemoryMappedFile::Evict(idx_t location, idx_t nr_bytes) {
  [[maybe_unused]] const auto pages = DropPages(location, nr_bytes);
#ifndef __APPLE__
  if (pages.first < pages.second) {
    ::posix_fadvise(fd, NumericCast<off_t>(pages.first),
                    NumericCast<off_t>(pages.second - pages.first),
                    POSIX_FADV_DONTNEED);
  }
#endif
}

void UnixMemoryMappedFile::Release(idx_t location, idx_t nr_bytes) {
  DropPages(location, nr_bytes);
}

bool UnixMemoryMappedFile::IsCached(idx_t location, idx_t nr_bytes) {
#if defined(__linux__) && defined(__NR_cachestat)
  if (location >= size) {
    return true;
  }
  nr_bytes = std::min(nr_bytes, size - location);
  static const auto page = NumericCast<idx_t>(sysconf(_SC_PAGESIZE));
  const auto begin = location / page * page;
  const auto end = AlignValue(location + nr_bytes, page);
  struct cachestat_range range = {begin, end - begin};
  struct cachestat stats = {};
  return ::syscall(__NR_cachestat, fd, &range, &stats, 0) == 0 &&
         stats.nr_cache == (end - begin) / page;
#else
  return false;
#endif
}

std::unique_ptr<MemoryMappedFile> LocalFileSystem::MemoryMapFile(
  const OpenFileInfo& path_info, FileOpenFlags flags,
  const MMapOptions& options, optional_ptr<FileOpener> opener) {
  auto path = ExpandPath(path_info.path, opener);
  flags.Verify();

  bool open_read = flags.OpenForReading();
  bool open_write = flags.OpenForWriting();
  int open_flags;
  if (open_read && open_write) {
    open_flags = O_RDWR;
  } else if (open_read) {
    open_flags = O_RDONLY;
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "READ or READ+WRITE must be specified when memory-mapping a file"));
  }
  open_flags |= O_CLOEXEC;
  if (open_write && flags.CreateFileIfNotExists()) {
    open_flags |= O_CREAT;
  }

  int fd = open(path.c_str(), open_flags, 0666);
  if (fd == -1) {
    if (flags.ReturnNullIfNotExists() && errno == ENOENT) {
      return nullptr;
    }
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Cannot open file \"", path,
                            "\" for memory mapping: ", strerror(errno)));
  }

  TryAcquireFileLock(*this, fd, path, flags);

  struct stat st;
  if (fstat(fd, &st) != 0) {
    int saved_errno = errno;
    close(fd);
    THROW_SQL_ERROR(
      ERR_CODE(irs::pg::ErrcodeForFileAccess(saved_errno)),
      ERR_MSG("Could not stat file \"", path, "\": ", strerror(saved_errno)));
  }
  auto initial_file_size = NumericCast<idx_t>(st.st_size);

  // Writable mappings sparsely extend the file to the reserve size so the
  // region never needs to be remapped; read-only mappings just span the
  // existing file.
  idx_t mapping_size;
  if (open_write) {
    mapping_size = std::max<idx_t>(initial_file_size, options.reserve_size);
    if (initial_file_size < mapping_size) {
      if (ftruncate(fd, NumericCast<off_t>(mapping_size)) != 0) {
        int saved_errno = errno;
        close(fd);
        THROW_SQL_ERROR(
          ERR_CODE(irs::pg::ErrcodeForFileAccess(saved_errno)),
          ERR_MSG("Could not ftruncate file \"", path, "\" to reserve size ",
                  mapping_size, ": ", strerror(saved_errno)));
      }
    }
  } else {
    mapping_size = initial_file_size;
  }

  data_ptr_t data = nullptr;
  idx_t tail = 0;
  static const auto page = NumericCast<idx_t>(sysconf(_SC_PAGESIZE));
  const idx_t spare = AlignValue(mapping_size, page) - mapping_size;
  void* mapped = nullptr;
  if (!open_write && options.tail > spare) {
    const idx_t reserved = AlignValue(mapping_size + options.tail, page);
    mapped =
      mmap(nullptr, reserved, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (mapped != MAP_FAILED && mapping_size > 0 &&
        mmap(mapped, mapping_size, PROT_READ, MAP_SHARED | MAP_FIXED, fd, 0) ==
          MAP_FAILED) {
      const int saved_errno = errno;
      munmap(mapped, reserved);
      errno = saved_errno;
      mapped = MAP_FAILED;
    }
    tail = reserved - mapping_size;
  } else if (mapping_size > 0) {
    int prot = PROT_READ | (open_write ? PROT_WRITE : 0);
    mapped = mmap(nullptr, mapping_size, prot, MAP_SHARED, fd, 0);
    tail = open_write || options.tail == 0 ? 0 : spare;
  }
  if (mapped == MAP_FAILED) {
    int saved_errno = errno;
    close(fd);
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(saved_errno)),
                    ERR_MSG("Could not mmap file \"", path, "\" (size=",
                            mapping_size, "): ", strerror(saved_errno)));
  }
  data = data_ptr_cast(mapped);

  return std::make_unique<UnixMemoryMappedFile>(path, flags, fd, data,
                                                mapping_size, tail);
}

#else

constexpr char PIPE_PREFIX[] = "\\\\.\\pipe\\";

// Returns the last Win32 error, in string format. Returns an empty string if
// there is no error.
std::string LocalFileSystem::GetLastErrorAsString() {
  // Get the error message, if any.
  DWORD errorMessageID = GetLastError();
  if (errorMessageID == 0) {
    return std::string();  // No error message has been recorded
  }

  LPWSTR messageBuffer = nullptr;
  idx_t size = FormatMessageW(
    FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM |
      FORMAT_MESSAGE_IGNORE_INSERTS,
    NULL, errorMessageID, MAKELANGID(LANG_NEUTRAL, SUBLANG_DEFAULT),
    (LPWSTR)&messageBuffer, 0, NULL);

  if (size == 0) {
    return std::string();
  }

  // Convert wide string to UTF-8
  std::wstring wideMessage(messageBuffer, size);
  std::string message = WindowsUtil::UnicodeToUTF8(wideMessage.c_str());

  // Free the buffer.
  LocalFree(messageBuffer);

  return message;
}

static timestamp_t FiletimeToTimeStamp(FILETIME file_time) {
  // https://stackoverflow.com/questions/29266743/what-is-dwlowdatetime-and-dwhighdatetime
  ULARGE_INTEGER ul;
  ul.LowPart = file_time.dwLowDateTime;
  ul.HighPart = file_time.dwHighDateTime;
  int64_t fileTime64 = ul.QuadPart;

  // fileTime64 contains a 64-bit value representing the number of
  // 100-nanosecond intervals since January 1, 1601 (UTC).
  // https://docs.microsoft.com/en-us/windows/win32/api/minwinbase/ns-minwinbase-filetime

  // Adapted from:
  // https://stackoverflow.com/questions/6161776/convert-windows-filetime-to-second-in-unix-linux
  const auto WINDOWS_TICK = 10000000;
  const auto SEC_TO_UNIX_EPOCH = 11644473600LL;
  return Timestamp::FromEpochSeconds(fileTime64 / WINDOWS_TICK -
                                     SEC_TO_UNIX_EPOCH);
}

static FileMetadata StatsInternal(HANDLE hFile, const std::string& path) {
  FileMetadata file_metadata;

  DWORD handle_type = GetFileType(hFile);
  if (handle_type == FILE_TYPE_CHAR) {
    file_metadata.file_type = FileType::FILE_TYPE_CHARDEV;
    file_metadata.file_size = 0;
    file_metadata.last_modification_time = Timestamp::FromEpochSeconds(0);
    return file_metadata;
  }
  if (handle_type == FILE_TYPE_PIPE) {
    file_metadata.file_type = FileType::FILE_TYPE_FIFO;
    file_metadata.file_size = 0;
    file_metadata.last_modification_time = Timestamp::FromEpochSeconds(0);
    return file_metadata;
  }

  BY_HANDLE_FILE_INFORMATION file_info;
  if (!GetFileInformationByHandle(hFile, &file_info)) {
    auto error = LocalFileSystem::GetLastErrorAsString();
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Failed to get stats for file \"", path, "\": ", error));
  }

  // Get file size from high and low parts.
  file_metadata.file_size =
    (static_cast<int64_t>(file_info.nFileSizeHigh) << 32) |
    static_cast<int64_t>(file_info.nFileSizeLow);
  file_metadata.device_id =
    static_cast<uint64_t>(file_info.dwVolumeSerialNumber);
  file_metadata.file_id =
    (static_cast<uint64_t>(file_info.nFileIndexHigh) << 32) |
    static_cast<uint64_t>(file_info.nFileIndexLow);

  // Get last modification time
  file_metadata.last_modification_time =
    FiletimeToTimeStamp(file_info.ftLastWriteTime);

  // Get file type from attributes
  if (strncmp(path.c_str(), PIPE_PREFIX, strlen(PIPE_PREFIX)) == 0) {
    // pipes in windows are just files in '\\.\pipe\' folder
    file_metadata.file_type = FileType::FILE_TYPE_FIFO;
  } else if (file_info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) {
    file_metadata.file_type = FileType::FILE_TYPE_DIR;
  } else if (file_info.dwFileAttributes & FILE_ATTRIBUTE_DEVICE) {
    file_metadata.file_type = FileType::FILE_TYPE_CHARDEV;
  } else if (file_info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) {
    file_metadata.file_type = FileType::FILE_TYPE_LINK;
  } else if (file_info.dwFileAttributes != INVALID_FILE_ATTRIBUTES) {
    file_metadata.file_type = FileType::FILE_TYPE_REGULAR;
  } else {
    file_metadata.file_type = FileType::FILE_TYPE_INVALID;
  }

  return file_metadata;
}

static FileMetadata StatsFromDirInfo(const FILE_ID_BOTH_DIR_INFO& entry) {
  FileMetadata result;
  result.file_size = static_cast<idx_t>(entry.EndOfFile.QuadPart);

  FILETIME ft;
  ft.dwLowDateTime = entry.LastWriteTime.LowPart;
  ft.dwHighDateTime = entry.LastWriteTime.HighPart;
  result.last_modification_time = FiletimeToTimeStamp(ft);

  result.file_id = entry.FileId.QuadPart;
  return result;
}

struct WindowsFileHandle : public FileHandle {
 public:
  WindowsFileHandle(FileSystem& file_system, std::string path, HANDLE fd,
                    FileOpenFlags flags)
    : FileHandle(file_system, path, flags), position(0), fd(fd) {}
  ~WindowsFileHandle() override { Close(); }

  idx_t position;
  HANDLE fd;

 public:
  void Close() override {
    if (!fd) {
      return;
    }
    CloseHandle(fd);
    fd = nullptr;
    DUCKDB_LOG_FILE_SYSTEM_CLOSE((*this));
  };
};

static std::string AdditionalLockInfo(const std::wstring path) {
  // try to find out if another process is holding the lock

  // init of the somewhat obscure "Windows Restart Manager"
  // see also https://devblogs.microsoft.com/oldnewthing/20120217-00/?p=8283

  DWORD session, status, reason;
  WCHAR session_key[CCH_RM_SESSION_KEY + 1] = {0};

  status = RmStartSession(&session, 0, session_key);
  if (status != ERROR_SUCCESS) {
    return std::string();
  }

  PCWSTR path_ptr = path.c_str();
  status = RmRegisterResources(session, 1, &path_ptr, 0, NULL, 0, NULL);
  if (status != ERROR_SUCCESS) {
    return std::string();
  }
  UINT process_info_size_needed, process_info_size;

  // we first call with nProcInfo = 0 to find out how much to allocate
  process_info_size = 0;
  status = RmGetList(session, &process_info_size_needed, &process_info_size,
                     NULL, &reason);
  if (status != ERROR_MORE_DATA || process_info_size_needed == 0) {
    return std::string();
  }

  // allocate
  auto process_info_buffer = std::unique_ptr<RM_PROCESS_INFO[]>(
    new RM_PROCESS_INFO[process_info_size_needed]);
  auto process_info = process_info_buffer.get();

  // now call again to get actual data
  process_info_size = process_info_size_needed;
  status = RmGetList(session, &process_info_size_needed, &process_info_size,
                     process_info, &reason);
  if (status != ERROR_SUCCESS || process_info_size == 0) {
    return "";
  }

  std::string conflict_string;
  for (UINT process_idx = 0; process_idx < process_info_size; process_idx++) {
    std::string process_name =
      WindowsUtil::UnicodeToUTF8(process_info[process_idx].strAppName);
    auto pid = process_info[process_idx].Process.dwProcessId;

    // find out full path if possible
    HANDLE process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE, pid);
    if (process) {
      WCHAR full_path[MAX_PATH];
      DWORD full_path_size = MAX_PATH;
      if (QueryFullProcessImageNameW(process, 0, full_path, &full_path_size) &&
          full_path_size <= MAX_PATH) {
        process_name = WindowsUtil::UnicodeToUTF8(full_path);
      }
      CloseHandle(process);
    }
    absl::StrAppend(&conflict_string, "\n", process_name, " (PID ", pid, ")");
  }

  RmEndSession(session);
  if (conflict_string.empty()) {
    return std::string();
  }
  return absl::StrCat("File is already open in ", conflict_string);
}

bool LocalFileSystem::IsPrivateFile(const std::string& path_p,
                                    FileOpener* opener) {
  // TODO: detect if file is shared in windows
  return true;
}

std::unique_ptr<FileHandle> LocalFileSystem::OpenFile(
  const std::string& path_p, FileOpenFlags flags,
  optional_ptr<FileOpener> opener) {
  auto path = FileSystem::ExpandPath(path_p, opener);
  auto unicode_path = NormalizePathAndConvertToUnicode(*this, path, opener);
  if (flags.Compression() != FileCompressionType::UNCOMPRESSED) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Unsupported compression type for default file system"));
  }
  flags.Verify();

  DWORD desired_access;
  DWORD share_mode;
  DWORD creation_disposition = OPEN_EXISTING;
  DWORD flags_and_attributes = FILE_ATTRIBUTE_NORMAL;
  bool open_read = flags.OpenForReading();
  bool open_write = flags.OpenForWriting();
  if (open_read && open_write) {
    desired_access = GENERIC_READ | GENERIC_WRITE;
  } else if (open_read) {
    desired_access = GENERIC_READ;
  } else if (open_write) {
    desired_access = GENERIC_WRITE;
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("READ, WRITE or both should be specified when opening a file"));
  }
  switch (flags.Lock()) {
    case FileLockType::NO_LOCK:
      share_mode = FILE_SHARE_READ | FILE_SHARE_WRITE;
      break;
    case FileLockType::READ_LOCK:
      share_mode = FILE_SHARE_READ;
      break;
    case FileLockType::WRITE_LOCK:
      share_mode = 0;
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown FileLockType"));
  }
  // For windows platform, by default deletion fails when the file is accessed
  // by other thread/process. To keep deletion behavior compatible with unix
  // platform, which physically deletes a file when reference count drops to 0
  // without interfering with already opened file handles, open files with
  // [`FILE_SHARE_DELETE`].
  share_mode |= FILE_SHARE_DELETE;

  if (open_write) {
    if (flags.ExclusiveCreate()) {
      creation_disposition = CREATE_NEW;
    } else if (flags.CreateFileIfNotExists()) {
      creation_disposition = OPEN_ALWAYS;
    } else if (flags.OverwriteExistingFile()) {
      creation_disposition = CREATE_ALWAYS;
    }
  }
  if (flags.DirectIO()) {
    flags_and_attributes |= FILE_FLAG_NO_BUFFERING;
  }
  HANDLE hFile =
    CreateFileW(unicode_path.c_str(), desired_access, share_mode, NULL,
                creation_disposition, flags_and_attributes, NULL);
  if (hFile == INVALID_HANDLE_VALUE) {
    if (flags.ReturnNullIfNotExists() &&
        GetLastError() == ERROR_FILE_NOT_FOUND) {
      return nullptr;
    }
    auto error = LocalFileSystem::GetLastErrorAsString();

    auto extended_error = AdditionalLockInfo(unicode_path);
    if (!extended_error.empty()) {
      extended_error.insert(0, "\n");
    }
    auto abs_path = WindowsUtil::UnicodeToUTF8(unicode_path.c_str());
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Cannot open file \"", abs_path, "\": ", error, extended_error));
  }
  auto handle =
    std::make_unique<WindowsFileHandle>(*this, path.c_str(), hFile, flags);
  if (flags.OpenForAppending()) {
    auto file_size = GetFileSize(*handle);
    SetFilePointer(*handle, file_size);
  }
  if (opener) {
    handle->TryAddLogger(*opener);
    DUCKDB_LOG_FILE_SYSTEM_OPEN((*handle));
  }
  return std::move(handle);
}

void LocalFileSystem::SetFilePointer(FileHandle& handle, idx_t location) {
  auto& whandle = downCast<WindowsFileHandle>(handle);
  whandle.position = location;
  LARGE_INTEGER wlocation;
  wlocation.QuadPart = location;
  SetFilePointerEx(whandle.fd, wlocation, NULL, FILE_BEGIN);
}

idx_t LocalFileSystem::GetFilePointer(FileHandle& handle) {
  return downCast<WindowsFileHandle>(handle).position;
}

static DWORD FSInternalRead(FileHandle& handle, HANDLE hFile, void* buffer,
                            int64_t nr_bytes, idx_t location) {
  DWORD bytes_read = 0;
  OVERLAPPED ov = {};
  ov.Internal = 0;
  ov.InternalHigh = 0;
  ov.Offset = location & 0xFFFFFFFF;
  ov.OffsetHigh = location >> 32;
  ov.hEvent = 0;
  auto rc = ReadFile(hFile, buffer, (DWORD)nr_bytes, &bytes_read, &ov);
  if (!rc) {
    auto error = LocalFileSystem::GetLastErrorAsString();
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not read file \"", handle.path,
                            "\" (error in ReadFile(location: ", location,
                            ", nr_bytes: ", nr_bytes, ")): ", error));
  }
  return bytes_read;
}

bool LocalFileSystem::TryReadWithoutWaiting(FileHandle& handle, void* buffer,
                                            idx_t nr_bytes, idx_t location) {
  return false;
}

void LocalFileSystem::Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
                           idx_t location) {
  HANDLE hFile = ((WindowsFileHandle&)handle).fd;
  auto bytes_read = FSInternalRead(handle, hFile, buffer, nr_bytes, location);
  if (bytes_read != nr_bytes) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Could not read all bytes from file \"", handle.path,
              "\": wanted=", nr_bytes, " read=", bytes_read));
  }
  DUCKDB_LOG_FILE_SYSTEM_READ(handle, bytes_read, location);
}

void LocalFileSystem::ReadScattered(FileHandle& handle,
                                    std::span<const FileReadTarget> targets,
                                    idx_t location) {
  FileSystem::ReadScattered(handle, targets, location);
}

int64_t LocalFileSystem::Read(FileHandle& handle, void* buffer,
                              int64_t nr_bytes) {
  HANDLE hFile = downCast<WindowsFileHandle>(handle).fd;
  auto& pos = downCast<WindowsFileHandle>(handle).position;
  auto n =
    std::min<idx_t>(std::max<idx_t>(GetFileSize(handle), pos) - pos, nr_bytes);
  auto bytes_read = FSInternalRead(handle, hFile, buffer, n, pos);
  pos += bytes_read;

  DUCKDB_LOG_FILE_SYSTEM_READ(handle, bytes_read, pos - bytes_read);
  return bytes_read;
}

static DWORD FSInternalWrite(FileHandle& handle, HANDLE hFile, void* buffer,
                             int64_t nr_bytes, idx_t location) {
  DWORD bytes_written = 0;
  OVERLAPPED ov = {};
  ov.Internal = 0;
  ov.InternalHigh = 0;
  ov.Offset = location & 0xFFFFFFFF;
  ov.OffsetHigh = location >> 32;
  ov.hEvent = 0;
  auto rc = WriteFile(hFile, buffer, (DWORD)nr_bytes, &bytes_written, &ov);
  if (!rc) {
    auto error = LocalFileSystem::GetLastErrorAsString();
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not write file \"", handle.path,
                            "\" (error in WriteFile): ", error));
  }
  return bytes_written;
}

static int64_t FSWrite(FileHandle& handle, HANDLE hFile, void* buffer,
                       int64_t nr_bytes, idx_t location) {
  int64_t bytes_written = 0;
  while (nr_bytes > 0) {
    auto bytes_to_write = std::min<idx_t>(
      idx_t(std::numeric_limits<int32_t>::max()), idx_t(nr_bytes));
    DWORD current_bytes_written =
      FSInternalWrite(handle, hFile, buffer, bytes_to_write, location);
    if (current_bytes_written <= 0 || current_bytes_written > bytes_to_write) {
      THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(errno)),
                      ERR_MSG("Could not write file \"", handle.path,
                              "\": ", strerror(errno)));
    }
    bytes_written += current_bytes_written;
    buffer = (void*)(data_ptr_cast(buffer) + current_bytes_written);
    location += current_bytes_written;
    nr_bytes -= current_bytes_written;
  }
  return bytes_written;
}

void LocalFileSystem::Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
                            idx_t location) {
  HANDLE hFile = downCast<WindowsFileHandle>(handle).fd;
  auto bytes_written = FSWrite(handle, hFile, buffer, nr_bytes, location);
  if (bytes_written != nr_bytes) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Could not write all bytes from file \"", handle.path,
              "\": wanted=", nr_bytes, " wrote=", bytes_written));
  }
  DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, bytes_written, location);
}

int64_t LocalFileSystem::Write(FileHandle& handle, void* buffer,
                               int64_t nr_bytes) {
  HANDLE hFile = downCast<WindowsFileHandle>(handle).fd;
  auto& pos = downCast<WindowsFileHandle>(handle).position;
  auto bytes_written = FSWrite(handle, hFile, buffer, nr_bytes, pos);
  pos += bytes_written;
  DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, bytes_written, pos - bytes_written);
  return bytes_written;
}

bool LocalFileSystem::Trim(FileHandle& handle, idx_t offset_bytes,
                           idx_t length_bytes) {
  // TODO: Not yet implemented on windows.
  return false;
}

int64_t LocalFileSystem::GetFileSize(FileHandle& handle) {
  const auto file_metadata = Stats(handle);
  return file_metadata.file_size;
}

timestamp_t LocalFileSystem::GetLastModifiedTime(FileHandle& handle) {
  const auto file_metadata = Stats(handle);
  return file_metadata.last_modification_time;
}

void LocalFileSystem::Truncate(FileHandle& handle, int64_t new_size) {
  HANDLE hFile = downCast<WindowsFileHandle>(handle).fd;
  // seek to the location
  SetFilePointer(handle, new_size);
  // now set the end of file position
  if (!SetEndOfFile(hFile)) {
    auto error = LocalFileSystem::GetLastErrorAsString();
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Failure in SetEndOfFile call on file \"",
                            handle.path, "\": ", error));
  }
}

static DWORD WindowsGetFileAttributes(LocalFileSystem& fs,
                                      const std::string& filename,
                                      optional_ptr<FileOpener> opener) {
  auto unicode_path = NormalizePathAndConvertToUnicode(fs, filename, opener);
  return GetFileAttributesW(unicode_path.c_str());
}

static DWORD WindowsGetFileAttributes(const std::wstring& filename) {
  return GetFileAttributesW(filename.c_str());
}

FileExistence LocalFileSystem::TryDirectoryExists(
  const std::string& directory, optional_ptr<FileOpener> opener,
  optional_ptr<irs::pg::SqlErrorData> error) {
  DWORD attrs = WindowsGetFileAttributes(*this, directory, opener);
  if (attrs != INVALID_FILE_ATTRIBUTES) {
    return (attrs & FILE_ATTRIBUTE_DIRECTORY) ? FileExistence::EXISTS
                                              : FileExistence::MISSING;
  }
  auto error_code = GetLastError();
  if (error_code == ERROR_FILE_NOT_FOUND ||
      error_code == ERROR_PATH_NOT_FOUND) {
    return FileExistence::MISSING;
  }
  if (error) {
    auto message = LocalFileSystem::GetLastErrorAsString();
    *error = SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Cannot check whether \"", directory, "\" exists: ", message));
  }
  return error_code == ERROR_ACCESS_DENIED ? FileExistence::FORBIDDEN
                                           : FileExistence::UNKNOWN;
}

void LocalFileSystem::CreateDirectory(const std::string& directory,
                                      optional_ptr<FileOpener> opener) {
  CreateDirectoryExtended(directory, {CreateDirectoryMode::SINGLE}, opener);
}

void LocalFileSystem::CreateDirectoriesRecursive(
  const std::string& path, optional_ptr<FileOpener> opener) {
  CreateDirectoryExtended(path, {CreateDirectoryMode::RECURSIVE}, opener);
}

bool LocalFileSystem::CreateDirectoryExtended(
  const std::string& directory, const CreateDirectoryOptions& options,
  optional_ptr<FileOpener> opener) {
  if (options.mode == CreateDirectoryMode::RECURSIVE) {
    return FileSystem::CreateDirectoryExtended(directory, options, opener);
  }
  if (options.mode != CreateDirectoryMode::SINGLE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unknown CreateDirectoryMode"));
  }
  auto unicode_path =
    NormalizePathAndConvertToUnicode(*this, directory, opener);
  if (!directory.empty() && CreateDirectoryW(unicode_path.c_str(), NULL)) {
    return true;
  }
  auto error_code = GetLastError();
  if (error_code == ERROR_ALREADY_EXISTS) {
    auto attributes = GetFileAttributesW(unicode_path.c_str());
    if (attributes != INVALID_FILE_ATTRIBUTES &&
        (attributes & FILE_ATTRIBUTE_DIRECTORY)) {
      return false;
    }
  }
  SetLastError(error_code);
  auto error = LocalFileSystem::GetLastErrorAsString();
  auto abs_path = WindowsUtil::UnicodeToUTF8(unicode_path.c_str());
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_IO_ERROR),
    ERR_MSG("Failed to create directory \"", abs_path, "\": ", error));
}

static void DeleteDirectoryRecursive(FileSystem& fs, std::string directory,
                                     optional_ptr<FileOpener> opener) {
  fs.ListFiles(
    directory,
    [&](const std::string& fname, bool is_directory) {
      if (is_directory) {
        DeleteDirectoryRecursive(fs, fs.JoinPath(directory, fname), opener);
      } else {
        fs.RemoveFile(fs.JoinPath(directory, fname), opener);
      }
    },
    opener.get());
  auto unicode_path = NormalizePathAndConvertToUnicode(fs, directory, opener);
  if (!RemoveDirectoryW(unicode_path.c_str())) {
    auto error = LocalFileSystem::GetLastErrorAsString();
    auto abs_path = WindowsUtil::UnicodeToUTF8(unicode_path.c_str());
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Failed to delete directory \"", abs_path, "\": ", error));
  }
}

void LocalFileSystem::RemoveDirectory(const std::string& directory,
                                      optional_ptr<FileOpener> opener) {
  RemoveDirectoryExtended(directory, {RemoveDirectoryMode::RECURSIVE}, opener);
}

bool LocalFileSystem::RemoveDirectoryExtended(
  const std::string& directory, const RemoveDirectoryOptions& options,
  optional_ptr<FileOpener> opener) {
  if (options.mode == RemoveDirectoryMode::RECURSIVE) {
    if (FileExists(directory, opener)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("Attempting to delete directory \"", directory,
                              "\", but it is a file and not a directory!"));
    }
    if (!DirectoryExists(directory, opener)) {
      return false;
    }
    DeleteDirectoryRecursive(*this, directory, opener);
    return true;
  }
  if (options.mode != RemoveDirectoryMode::SINGLE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unknown RemoveDirectoryMode"));
  }
  auto unicode_path =
    NormalizePathAndConvertToUnicode(*this, directory, opener);
  if (RemoveDirectoryW(unicode_path.c_str())) {
    return true;
  }
  auto error = GetLastError();
  if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND ||
      error == ERROR_DIR_NOT_EMPTY) {
    return false;
  }
  auto abs_path = WindowsUtil::UnicodeToUTF8(unicode_path.c_str());
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                  ERR_MSG("Failed to remove empty directory \"", abs_path,
                          "\": ", GetLastErrorAsString()));
}

void LocalFileSystem::RemoveFile(const std::string& filename,
                                 optional_ptr<FileOpener> opener) {
  auto unicode_path = NormalizePathAndConvertToUnicode(*this, filename, opener);
  if (!DeleteFileW(unicode_path.c_str())) {
    auto error = LocalFileSystem::GetLastErrorAsString();
    auto abs_path = WindowsUtil::UnicodeToUTF8(unicode_path.c_str());
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Failed to delete file \"", abs_path, "\": ", error));
  }
}

bool LocalFileSystem::TryRemoveFile(const std::string& filename,
                                    optional_ptr<FileOpener> opener) {
  auto unicode_path = NormalizePathAndConvertToUnicode(*this, filename, opener);
  if (DeleteFileW(unicode_path.c_str())) {
    return true;
  }
  auto error = GetLastError();
  if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) {
    return false;
  }
  auto abs_path = WindowsUtil::UnicodeToUTF8(unicode_path.c_str());
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                  ERR_MSG("Failed to delete file \"", abs_path,
                          "\": ", GetLastErrorAsString()));
}

bool LocalFileSystem::ListFilesExtended(
  const std::string& directory,
  const std::function<void(OpenFileInfo& info)>& callback,
  optional_ptr<FileOpener> opener, const ListFilesOptions& options) {
  if (options.recursive) {
    return WalkFiles(directory, callback, opener, options);
  }
  auto unicode_path =
    NormalizePathAndConvertToUnicode(*this, directory, opener);

  // Open a handle to the directory itself so we can use
  // GetFileInformationByHandleEx, which returns FILE_ID_BOTH_DIR_INFO entries
  // that include the per-file FileId (equivalent to inode number) without
  // requiring a separate handle per file.
  HANDLE hDir =
    CreateFileW(unicode_path.c_str(), FILE_LIST_DIRECTORY,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, NULL,
                OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS, NULL);
  if (hDir == INVALID_HANDLE_VALUE) {
    return false;
  }

  DWORD volume_serial_number = 0;
  if (!GetVolumeInformationByHandleW(hDir, NULL, 0, &volume_serial_number, NULL,
                                     NULL, NULL, 0)) {
    CloseHandle(hDir);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Failed to get volume serial number from directory \"", directory,
              "\": ", GetLastErrorAsString()));
  }

  static constexpr DWORD BUFFER_SIZE = 65536;
  auto buffer = std::unique_ptr<char[]>(new char[BUFFER_SIZE]);

  FILE_INFO_BY_HANDLE_CLASS info_class = FileIdBothDirectoryRestartInfo;
  while (true) {
    if (!GetFileInformationByHandleEx(hDir, info_class, buffer.get(),
                                      BUFFER_SIZE)) {
      CloseHandle(hDir);
      if (GetLastError() == ERROR_NO_MORE_FILES) {
        // success - listed all files in the directory
        return true;
      }
      auto error = LocalFileSystem::GetLastErrorAsString();
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_IO_ERROR),
        ERR_MSG("Failed to list directory \"", directory, "\": ", error));
    }

    auto* entry = reinterpret_cast<FILE_ID_BOTH_DIR_INFO*>(buffer.get());
    while (true) {
      // FileName is not null-terminated; use FileNameLength (in bytes) to
      // construct the string.
      std::wstring wname(entry->FileName,
                         entry->FileNameLength / sizeof(WCHAR));
      std::string name = WindowsUtil::UnicodeToUTF8(wname.c_str());

      if (name != "." && name != "..") {
        OpenFileInfo info(name);
        info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
        info.extended_info->directory =
          (entry->FileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0;

        auto metadata = StatsFromDirInfo(*entry);
        metadata.device_id = volume_serial_number;
        FillFileOptions(metadata, *info.extended_info);

        callback(info);
      }

      if (entry->NextEntryOffset == 0) {
        break;
      }
      entry = reinterpret_cast<FILE_ID_BOTH_DIR_INFO*>(
        reinterpret_cast<char*>(entry) + entry->NextEntryOffset);
    }
    // next iteration -
    info_class = FileIdBothDirectoryInfo;
  }
}

void LocalFileSystem::FileSync(FileHandle& handle) {
  auto& windows_handle = downCast<WindowsFileHandle>(handle);
  auto fsync_mode = SyncMode();
  if (fsync_mode == FileSyncMode::NONE) {
    return;
  }
  HANDLE hFile = windows_handle.fd;
  if (FlushFileBuffers(hFile) == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not flush file handle to disk!"));
  }
}

void LocalFileSystem::HintWriteback(FileHandle& handle, idx_t location,
                                    idx_t nr_bytes) {}

void LocalFileSystem::HintRead(FileHandle& handle, idx_t location,
                               idx_t nr_bytes) {}

void LocalFileSystem::SyncDirectory(const std::string& directory,
                                    optional_ptr<FileOpener> opener) {}

FileSyncParallelism LocalFileSystem::SyncParallelism(FileHandle& handle) {
  const auto& path = handle.GetPath();
  if (path.size() >= 2 && path[0] == '\\' && path[1] == '\\') {
    return FileSyncParallelism::PARALLEL;
  }
  if (path.size() >= 2 && path[1] == ':') {
    wchar_t root[4] = {static_cast<wchar_t>(path[0]), L':', L'\\', L'\0'};
    if (GetDriveTypeW(root) == DRIVE_REMOTE) {
      return FileSyncParallelism::PARALLEL;
    }
  }
  return FileSyncParallelism::SERIAL;
}

static bool TryMoveFileWithPosixSemantics(HANDLE source_handle,
                                          const std::wstring& target) {
  constexpr auto file_rename_info_ex =
    static_cast<FILE_INFO_BY_HANDLE_CLASS>(22);  // FileRenameInfoEx
  const auto file_name_length = target.size() * sizeof(WCHAR);
  const auto rename_info_size =
    offsetof(FILE_RENAME_INFO, FileName) + file_name_length + sizeof(WCHAR);
  const auto rename_info_size_dw = NumericCast<DWORD>(rename_info_size);
  auto rename_info_buffer = std::make_unique<data_t[]>(rename_info_size);
  auto rename_info =
    reinterpret_cast<FILE_RENAME_INFO*>(rename_info_buffer.get());
  rename_info->Flags =
    FILE_RENAME_FLAG_REPLACE_IF_EXISTS | FILE_RENAME_FLAG_POSIX_SEMANTICS;
  rename_info->RootDirectory = nullptr;
  rename_info->FileNameLength = NumericCast<DWORD>(file_name_length);
  absl::c_copy(std::span(target.c_str(), target.size() + 1),
               &rename_info->FileName[0]);

  return SetFileInformationByHandle(source_handle, file_rename_info_ex,
                                    rename_info, rename_info_size_dw);
}

void LocalFileSystem::MoveFile(const std::string& source,
                               const std::string& target,
                               optional_ptr<FileOpener> opener) {
  auto source_unicode = NormalizePathAndConvertToUnicode(*this, source, opener);
  auto target_unicode = NormalizePathAndConvertToUnicode(*this, target, opener);

  // FileRenameInfoEx renames the file identified by a handle opened with DELETE
  // access. See
  // https://learn.microsoft.com/en-us/windows/win32/api/winbase/ns-winbase-file_rename_info
  constexpr DWORD delete_access = 0x00010000L;  // DELETE
  auto raw_source_handle = CreateFileW(
    source_unicode.c_str(), delete_access,
    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr,
    OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
    nullptr);
  if (raw_source_handle == INVALID_HANDLE_VALUE) {
    auto error = GetLastErrorAsString();
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not move file \"", source, "\" to \"",
                            target, "\": failed to open source file: ", error));
  }
  std::unique_ptr<void, decltype(&CloseHandle)> source_handle(raw_source_handle,
                                                              CloseHandle);

  if (TryMoveFileWithPosixSemantics(source_handle.get(), target_unicode)) {
    return;
  }
  auto error_code = GetLastError();
  source_handle.reset();

  if (error_code != ERROR_INVALID_PARAMETER &&
      error_code != ERROR_NOT_SUPPORTED &&
      error_code != ERROR_INVALID_FUNCTION) {
    SetLastError(error_code);
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not move file \"", source, "\" to \"",
                            target, "\": ", GetLastErrorAsString()));
  }

  DWORD flags = MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH;
  if (!MoveFileExW(source_unicode.c_str(), target_unicode.c_str(), flags)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not move file \"", source, "\" to \"",
                            target, "\": ", GetLastErrorAsString()));
  }
}

FileType LocalFileSystem::GetFileType(FileHandle& handle) {
  const auto file_metadata = Stats(handle);
  return file_metadata.file_type;
}

FileMetadata LocalFileSystem::Stats(FileHandle& handle) {
  HANDLE hFile = downCast<WindowsFileHandle>(handle).fd;
  auto file_metadata = StatsInternal(hFile, handle.GetPath());
  file_metadata.version_tag = VersionTagFromMetadata(file_metadata);
  return file_metadata;
}

std::optional<FileMetadata> LocalFileSystem::GetStatsIfExists(
  const OpenFileInfo& file, optional_ptr<FileOpener> opener) {
  const auto& path_p = file.path;
  if (path_p.empty()) {
    return std::nullopt;
  }
  auto unicode_path = NormalizePathAndConvertToUnicode(*this, path_p, opener);
  auto raw_handle =
    CreateFileW(unicode_path.c_str(), 0,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, NULL,
                OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS, NULL);
  if (raw_handle == INVALID_HANDLE_VALUE) {
    auto error_code = GetLastError();
    // a name that cannot be a local file does not exist, as for ENOENT and
    // ENOTDIR
    if (error_code == ERROR_FILE_NOT_FOUND ||
        error_code == ERROR_PATH_NOT_FOUND ||
        error_code == ERROR_INVALID_NAME || error_code == ERROR_BAD_PATHNAME ||
        error_code == ERROR_DIRECTORY) {
      return std::nullopt;
    }
    SetLastError(error_code);
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Failed to get stats for path \"", path_p,
                            "\": ", GetLastErrorAsString()));
  }
  std::unique_ptr<void, decltype(&CloseHandle)> handle(raw_handle, CloseHandle);

  auto file_metadata = StatsInternal(handle.get(), path_p);
  file_metadata.version_tag = VersionTagFromMetadata(file_metadata);
  return file_metadata;
}

bool LocalFileSystem::TryCanonicalizeExistingPath(std::string& input) {
  auto unicode_path = ConvertPathToUnicode(input);
  HANDLE handle = CreateFileW(
    unicode_path.c_str(),
    0,  // No access needed, just query
    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, NULL, OPEN_EXISTING,
    FILE_FLAG_BACKUP_SEMANTICS,  // Required for directories
    NULL);

  if (handle == INVALID_HANDLE_VALUE) {
    return false;
  }
  wchar_t resolved[MAX_PATH];
  DWORD len =
    GetFinalPathNameByHandleW(handle, resolved, MAX_PATH, FILE_NAME_NORMALIZED);
  CloseHandle(handle);

  if (len == 0 || len >= MAX_PATH) {
    return false;
  }

  std::wstring resolved_wstr(resolved, static_cast<size_t>(len));

  if (resolved_wstr.find(WINDOWS_UNC_LONG_PATH_PREFIX) == 0) {
    resolved_wstr =
      L"\\\\" + resolved_wstr.substr(WINDOWS_UNC_LONG_PATH_PREFIX.length());
  } else if (resolved_wstr.find(WINDOWS_LOCAL_LONG_PATH_PREFIX) == 0) {
    resolved_wstr =
      resolved_wstr.substr(WINDOWS_LOCAL_LONG_PATH_PREFIX.length());
  }

  input = WindowsUtil::UnicodeToUTF8(resolved_wstr.c_str());
  return true;
}

bool LocalFileSystem::PathStartsWithDrive(const std::string& path) {
  return path.size() >= 2 && path[0] >= 'A' && path[0] <= 'Z' && path[1] == ':';
}

bool LocalFileSystem::IsPathAbsolute(const std::string& path) {
  if (FileSystem::IsPathAbsolute(path)) {
    return true;
  }
  // check if this is a drive letter (e.g. C:)
  if (PathStartsWithDrive(path)) {
    return true;
  }
  return false;
}

std::string LocalFileSystem::MakePathAbsolute(const std::string& path_p,
                                              optional_ptr<FileOpener> opener) {
  auto path = ExpandPath(path_p, opener);
  auto parsed = Path::FromString(path);
  if (parsed.IsAbsolute()) {
    // already absolute - nothing to do
    return parsed.ToString();
  }

  auto parsed_wd = Path::FromString(GetWorkingDirectory());
  if (parsed.HasDrive() && parsed_wd.GetDriveChar() != parsed.GetDriveChar()) {
    // this is relative path "C:", and this is not the drive we are on right now
    // (referencing D: while in $PWD in C:); In this case, default as if PWD is
    // root of drive, e.g. "C:\"
    // NOTE: should this error? pushdir("c:") && getcwd() && popdir()?
    parsed_wd = Path::FromString(parsed.GetBase() + parsed.GetSeparator());
  }
  return parsed_wd.Join(parsed.GetPath()).ToString();
}

//===----------------------------------------------------------------------===//
// Memory-mapped files (Windows)
//===----------------------------------------------------------------------===//
class WindowsMemoryMappedFile : public MemoryMappedFile {
 public:
  WindowsMemoryMappedFile(std::string path_p, FileOpenFlags flags_p,
                          HANDLE file_handle_p, HANDLE mapping_handle_p,
                          data_ptr_t data_p, idx_t size_p);
  ~WindowsMemoryMappedFile() override;

  void Sync() override;
  bool Trim(idx_t offset, idx_t length) override;
  void Close() override;

 private:
  HANDLE file_handle;
  HANDLE mapping_handle;
};

WindowsMemoryMappedFile::WindowsMemoryMappedFile(
  std::string path_p, FileOpenFlags flags_p, HANDLE file_handle_p,
  HANDLE mapping_handle_p, data_ptr_t data_p, idx_t size_p)
  : MemoryMappedFile(std::move(path_p), flags_p, data_p, size_p),
    file_handle(file_handle_p),
    mapping_handle(mapping_handle_p) {}

WindowsMemoryMappedFile::~WindowsMemoryMappedFile() {
  try {
    WindowsMemoryMappedFile::Close();
  } catch (...) {
    // not allowed to throw in destructor
  }
}

void WindowsMemoryMappedFile::Sync() {
  if (data == nullptr || size == 0) {
    return;
  }
  if (!FlushViewOfFile(data, size)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not FlushViewOfFile for \"", path,
                            "\": ", LocalFileSystem::GetLastErrorAsString()));
  }
  if (!FlushFileBuffers(file_handle)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Could not FlushFileBuffers for \"", path,
                            "\": ", LocalFileSystem::GetLastErrorAsString()));
  }
}

bool WindowsMemoryMappedFile::Trim(idx_t offset, idx_t length) {
  // FSCTL_SET_ZERO_DATA on NTFS sparse files would work; not implemented yet.
  (void)offset;
  (void)length;
  return false;
}

void WindowsMemoryMappedFile::Close() {
  if (data != nullptr) {
    UnmapViewOfFile(data);
    data = nullptr;
    size = 0;
  }
  if (mapping_handle != nullptr) {
    CloseHandle(mapping_handle);
    mapping_handle = nullptr;
  }
  if (file_handle != nullptr && file_handle != INVALID_HANDLE_VALUE) {
    CloseHandle(file_handle);
    file_handle = nullptr;
  }
}

std::unique_ptr<MemoryMappedFile> LocalFileSystem::MemoryMapFile(
  const OpenFileInfo& path_info, FileOpenFlags flags,
  const MMapOptions& options, optional_ptr<FileOpener> opener) {
  auto path = ExpandPath(path_info.path, opener);
  flags.Verify();

  bool open_read = flags.OpenForReading();
  bool open_write = flags.OpenForWriting();
  DWORD desired_access;
  DWORD share_mode;
  DWORD creation_disposition = OPEN_EXISTING;

  if (open_read && open_write) {
    desired_access = GENERIC_READ | GENERIC_WRITE;
  } else if (open_read) {
    desired_access = GENERIC_READ;
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "READ or READ+WRITE must be specified when memory-mapping a file"));
  }
  // share_mode mirrors OpenFile's handling: write lock excludes, read lock
  // blocks writers.
  switch (flags.Lock()) {
    case FileLockType::NO_LOCK:
      share_mode = FILE_SHARE_READ | FILE_SHARE_WRITE;
      break;
    case FileLockType::READ_LOCK:
      share_mode = FILE_SHARE_READ;
      break;
    case FileLockType::WRITE_LOCK:
      share_mode = 0;
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown FileLockType"));
  }
  share_mode |= FILE_SHARE_DELETE;
  if (open_write && flags.CreateFileIfNotExists()) {
    creation_disposition = OPEN_ALWAYS;
  }

  auto unicode_path = WindowsUtil::UTF8ToUnicode(path.c_str());
  HANDLE file_handle =
    CreateFileW(unicode_path.c_str(), desired_access, share_mode, NULL,
                creation_disposition, FILE_ATTRIBUTE_NORMAL, NULL);
  if (file_handle == INVALID_HANDLE_VALUE) {
    if (flags.ReturnNullIfNotExists() &&
        GetLastError() == ERROR_FILE_NOT_FOUND) {
      return nullptr;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Cannot open file \"", path, "\" for memory mapping: ",
              LocalFileSystem::GetLastErrorAsString()));
  }

  LARGE_INTEGER size_li;
  if (!GetFileSizeEx(file_handle, &size_li)) {
    auto err = LocalFileSystem::GetLastErrorAsString();
    CloseHandle(file_handle);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Could not GetFileSizeEx for \"", path, "\": ", err));
  }
  auto initial_file_size = NumericCast<idx_t>(size_li.QuadPart);

  // Writable mappings sparsely extend the file to the reserve size so the
  // region never needs to be remapped; read-only mappings just span the
  // existing file.
  idx_t mapping_size;
  if (open_write) {
    mapping_size = std::max<idx_t>(initial_file_size, options.reserve_size);
    if (initial_file_size < mapping_size) {
      // Sparse so the SetEndOfFile below doesn't allocate the untouched range.
      DWORD bytes_returned = 0;
      DeviceIoControl(file_handle, FSCTL_SET_SPARSE, NULL, 0, NULL, 0,
                      &bytes_returned, NULL);
      LARGE_INTEGER li;
      li.QuadPart = static_cast<LONGLONG>(mapping_size);
      if (!SetFilePointerEx(file_handle, li, NULL, FILE_BEGIN)) {
        auto err = LocalFileSystem::GetLastErrorAsString();
        CloseHandle(file_handle);
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_IO_ERROR),
          ERR_MSG("Could not SetFilePointerEx for \"", path, "\": ", err));
      }
      if (!SetEndOfFile(file_handle)) {
        auto err = LocalFileSystem::GetLastErrorAsString();
        CloseHandle(file_handle);
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                        ERR_MSG("Could not SetEndOfFile for \"", path,
                                "\" (reserve_size=", mapping_size, "): ", err));
      }
    }
  } else {
    mapping_size = initial_file_size;
  }

  HANDLE mapping_handle = nullptr;
  data_ptr_t data = nullptr;
  if (mapping_size > 0) {
    DWORD protect = open_write ? PAGE_READWRITE : PAGE_READONLY;
    DWORD desired_map_access = open_write ? FILE_MAP_WRITE : FILE_MAP_READ;
    DWORD high = static_cast<DWORD>(
      (static_cast<uint64_t>(mapping_size) >> 32) & 0xFFFFFFFFULL);
    DWORD low =
      static_cast<DWORD>(static_cast<uint64_t>(mapping_size) & 0xFFFFFFFFULL);
    mapping_handle =
      CreateFileMappingW(file_handle, NULL, protect, high, low, NULL);
    if (mapping_handle == NULL) {
      auto err = LocalFileSystem::GetLastErrorAsString();
      CloseHandle(file_handle);
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_IO_ERROR),
        ERR_MSG("Could not CreateFileMapping for \"", path, "\": ", err));
    }
    void* mapped =
      MapViewOfFile(mapping_handle, desired_map_access, 0, 0, mapping_size);
    if (mapped == NULL) {
      auto err = LocalFileSystem::GetLastErrorAsString();
      CloseHandle(mapping_handle);
      CloseHandle(file_handle);
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_IO_ERROR),
        ERR_MSG("Could not MapViewOfFile for \"", path, "\": ", err));
    }
    data = data_ptr_cast(mapped);
  }

  return std::make_unique<WindowsMemoryMappedFile>(
    path, flags, file_handle, mapping_handle, data, mapping_size);
}

#endif

void LocalFileSystem::AbortFileWrite(FileHandle& handle) {
  auto remove_path = handle.GetFlags().ExclusiveCreate();
  auto path = handle.GetPath();
  handle.Close();
  if (remove_path) {
    TryRemoveFile(path);
  }
}

bool LocalFileSystem::CanSeek() { return true; }

FileWriteMode LocalFileSystem::GetWriteMode(FileHandle& handle) {
  auto type = GetFileType(handle);
  if (type == FileType::FILE_TYPE_FIFO || type == FileType::FILE_TYPE_CHARDEV) {
    return FileWriteMode::SEQUENTIAL;
  }
  return FileWriteMode::POSITIONAL;
}

bool LocalFileSystem::OnDiskFile(FileHandle& handle) { return true; }

std::string LocalFileSystem::CanonicalizePath(const std::string& input,
                                              optional_ptr<FileOpener> opener) {
  auto path_sep = PathSeparator(input);
  if (path_sep.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "path separator can only be a single byte for local file systems"));
  }
  // make the path absolute
  std::string path = MakePathAbsolute(input, opener);

  std::string current = path;
  std::string remainder;
  idx_t dot_dot_count = 0;
  bool is_drive = false;
  while (!current.empty()) {
    if (dot_dot_count == 0 && TryCanonicalizeExistingPath(current)) {
      // successfully canonicalized "current" - add remainder if we have any
      if (remainder.empty()) {
        return current;
      }
      if (absl::EndsWith(current, path_sep)) {
        current += remainder;
        return current;
      }
      absl::StrAppend(&current, path_sep, remainder);
      return current;
    }
    if (is_drive) {
      // this is a drive only (e.g. C:\)
      // if we reach this, this is an unknown drive letter
      // use fallback canonicalize for the remainder
      current += FileSystem::CanonicalizePath(remainder);
      return current;
    }
    // move up one directory
    optional_idx sep_idx;
    for (idx_t i = current.size(); i > 0; i--) {
      // on windows we accept both separators (\ and /, and also :)
      if (current[i - 1] == path_sep[0] || current[i - 1] == '/') {
        sep_idx = i - 1;
        break;
      }
    }
    if (!sep_idx.IsValid()) {
      // exhausted the full path and nothing exists - break out
      current.clear();
      break;
    }
    auto sep = sep_idx.GetIndex();
    auto component = std::string_view(current).substr(sep + 1);
    if (component == "..") {
      // dot dot - we need to move up a level
      // increment the count
      dot_dot_count++;
    } else if (!component.empty() && component != ".") {
      if (dot_dot_count > 0) {
        // just clear this directory
        dot_dot_count--;
      } else {
        // add component to remainder - unless it's dot or empty
        if (remainder.empty()) {
          remainder = component;
        } else {
          remainder = absl::StrCat(component, path_sep, remainder);
        }
      }
    }
    // continue with remainder
    current = current.substr(0, sep);
    if (current.size() == 2 && PathStartsWithDrive(current)) {
      // Windows only
      // C: and C:\\ mean different things (C: is relative, C:\\ is absolute)
      // we should have already normalized to C:\\ earlier on in this function
      // so turn this base drive letter into C:\\ for the final lookup
      is_drive = true;
      current += "\\";
    }
  }
  // failed to canonicalize path - fallback to generic canonicalization
  return FileSystem::CanonicalizePath(path);
}

std::string LocalFileSystem::VersionTagFromMetadata(const FileMetadata& stats) {
  uint64_t version_tag[4];
  Store(stats.device_id.IsValid() ? stats.device_id.GetIndex() : 0,
        data_ptr_cast(&version_tag[0]));
  Store(stats.file_id.IsValid() ? stats.file_id.GetIndex() : 0,
        data_ptr_cast(&version_tag[1]));
  Store(stats.file_size, data_ptr_cast(&version_tag[2]));
  Store(stats.last_modification_time.value, data_ptr_cast(&version_tag[3]));
  return std::string(char_ptr_cast(version_tag), sizeof(uint64_t) * 4);
}

void LocalFileSystem::FillFileOptions(const FileMetadata& file_metadata,
                                      ExtendedOpenFileInfo& info) {
  info.file_size = NumericCast<idx_t>(file_metadata.file_size);
  info.last_modified = file_metadata.last_modification_time;
  info.etag = VersionTagFromMetadata(file_metadata);
}

std::string LocalFileSystem::GetVersionTag(FileHandle& handle) {
  return handle.Stats().version_tag;
}

void LocalFileSystem::Seek(FileHandle& handle, idx_t location) {
  if (!CanSeek()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot seek in files of this type"));
  }
  SetFilePointer(handle, location);
}

idx_t LocalFileSystem::SeekPosition(FileHandle& handle) {
  if (!CanSeek()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot seek in files of this type"));
  }
  return GetFilePointer(handle);
}

static bool IsCrawl(const std::string& glob) {
  // glob must match exactly
  return glob == "**";
}

static bool IsSymbolicLink(const std::string& path) {
#ifndef _WIN32
  struct stat status;
  return (lstat(path.c_str(), &status) != -1 && S_ISLNK(status.st_mode));
#else
  auto unicode_path = ConvertPathToUnicode(path);
  auto attributes = WindowsGetFileAttributes(unicode_path);
  if (attributes == INVALID_FILE_ATTRIBUTES) {
    return false;
  }
  return attributes & FILE_ATTRIBUTE_REPARSE_POINT;
#endif
}

std::optional<FileType> LocalFileSystem::DescribeFile(
  OpenFileInfo& file, optional_ptr<FileOpener> opener) {
  auto file_metadata = GetStatsIfExists(file, opener);
  if (!file_metadata) {
    return std::nullopt;
  }
  // a regular file comes with its type, size, modification time and version
  // tag, as from a glob
  if (file_metadata->file_type == FileType::FILE_TYPE_REGULAR) {
    file.extended_info = std::make_shared<ExtendedOpenFileInfo>();
    file.extended_info->directory = false;
    FillFileOptions(*file_metadata, *file.extended_info);
  }
  return file_metadata->file_type;
}

std::vector<OpenFileInfo> LocalFileSystem::FetchFileWithoutGlob(
  const std::string& path, optional_ptr<FileOpener> opener,
  bool absolute_path) {
  std::vector<OpenFileInfo> result;
  const auto add = [&](std::string candidate) {
    OpenFileInfo file(std::move(candidate));
    const auto type = DescribeFile(file, opener);
    if (type != FileType::FILE_TYPE_REGULAR &&
        type != FileType::FILE_TYPE_FIFO &&
        type != FileType::FILE_TYPE_CHARDEV) {
      return false;
    }
    result.push_back(std::move(file));
    return true;
  };
  if (!add(path) && !absolute_path) {
    Value value;
    if (opener && opener->TryGetCurrentSetting("file_search_path", value)) {
      auto search_paths_str = value.ToString();
      std::vector<std::string_view> search_paths =
        absl::StrSplit(search_paths_str, ',');
      if (search_paths.back().empty()) {
        search_paths.pop_back();
      }
      for (auto search_path : search_paths) {
        add(JoinPath(search_path, path));
      }
    }
  }
  return result;
}

struct PathSplit {
  PathSplit(LocalFileSystem& fs, std::string path_p)
    : path(std::move(path_p)), has_glob(fs.HasGlob(path)) {}

  std::string path;
  bool has_glob;
};

static bool HasMultipleCrawl(std::span<const PathSplit> splits) {
  idx_t crawl_count = 0;
  for (auto& split : splits) {
    if (split.path == "**") {
      crawl_count++;
    }
  }
  return crawl_count > 1;
}

struct ExpandDirectory {
  ExpandDirectory(std::string path_p, idx_t split_index, bool is_empty = false)
    : path(std::move(path_p)), split_index(split_index), is_empty(is_empty) {}

  std::string path;
  idx_t split_index;
  bool is_empty = false;
  double share = 1;

  bool operator<(const ExpandDirectory& other) const {
    return path > other.path;
  }
};

static void CrawlDirectoryLevel(FileSystem& fs, const std::string& path,
                                optional_ptr<std::vector<OpenFileInfo>> files,
                                std::vector<ExpandDirectory>& directories,
                                idx_t split_index) {
  fs.ListFiles(path, [&](OpenFileInfo& info) {
    info.path = fs.JoinPath(path, info.path);
    if (IsSymbolicLink(info.path)) {
      return;
    }
    bool is_directory = FileSystem::IsDirectory(info);
    if (is_directory) {
      directories.emplace_back(std::move(info.path), split_index);
    } else if (files) {
      files->push_back(std::move(info));
    }
  });
}

static void GlobFilesInternal(FileSystem& fs, const std::string& path,
                              const std::string& glob, bool match_directory,
                              std::vector<OpenFileInfo>& result) {
  fs.ListFiles(path, [&](OpenFileInfo& info) {
    bool is_directory = FileSystem::IsDirectory(info);
    if (is_directory != match_directory) {
      return;
    }
    if (Glob(info.path.c_str(), info.path.size(), glob.c_str(), glob.size())) {
      info.path = fs.JoinPath(path, info.path);
      result.push_back(std::move(info));
    }
  });
}

struct LocalGlobResult : public LazyMultiFileList {
 public:
  LocalGlobResult(LocalFileSystem& fs, const std::string& path,
                  FileGlobOptions options, optional_ptr<FileOpener> opener);

 protected:
  bool ExpandNextPath(std::vector<OpenFileInfo>& files) const override;
  double ListedShare() const override {
    return expand_directories.empty() ? 1 : listed_share;
  }

 private:
  void PushNextDirectories(double share, bool has_files) const;

  LocalFileSystem& fs;
  std::string path;
  optional_ptr<FileOpener> opener;
  std::vector<PathSplit> splits;
  bool absolute_path = false;
  mutable bool found_files = false;
  mutable std::priority_queue<ExpandDirectory> expand_directories;
  mutable std::vector<ExpandDirectory> next_directories;
  mutable double listed_share = 0;
};

LocalGlobResult::LocalGlobResult(LocalFileSystem& fs, const std::string& path_p,
                                 FileGlobOptions options_p,
                                 optional_ptr<FileOpener> opener)
  : LazyMultiFileList(FileOpener::TryGetClientContext(opener)),
    fs(fs),
    path(fs.ExpandPath(path_p, opener)),
    opener(opener) {
  if (path.empty()) {
    return;
  }
  // Check if the path has a glob at all
  const bool has_glob = fs.HasGlob(path);
  // Split path into base (= scheme+authority+anchor) + individual segments.
  auto parsed = Path::FromString(path);
  std::string base = parsed.GetBase();
  if (!base.empty()) {
    splits.emplace_back(fs, base);
  }
  for (auto& seg : parsed.GetPathSegments()) {
    splits.emplace_back(fs, seg);
  }
  absolute_path = parsed.IsAbsolute();
  // Preserve trailing separator semantics: glob("dir/*/") matches directories,
  // not files. Add empty trailing split to enforce this and make preceding
  // splits non-final.
  if (parsed.HasTrailingSeparator()) {
    splits.emplace_back(fs, std::string());
  }
  if (!splits.empty() && splits[0].path == "~") {
    // starts with home directory
    auto home_directory = fs.GetHomeDirectory(opener);
    if (!home_directory.empty()) {
      absolute_path = true;
      splits[0].path = home_directory;
      D_ASSERT(path[0] == '~');
      if (!has_glob) {
        path = absl::StrCat(home_directory, std::string_view(path).substr(1));
      }
    }
  }
  if (!has_glob) {
    // no glob: return only the file (if it exists or is a pipe)
    return;
  }
  if (absolute_path) {
    // for absolute paths, we don't start by scanning the current directory
    // FIXME: we don't support /[GLOB]/.. - i.e. globs in the first level of an
    // absolute path
    if (splits.size() > 1) {
      expand_directories.emplace(splits[0].path, 1);
    }
  } else {
    // If file_search_path is set, use those paths as the first glob elements
    Value value;
    if (opener && opener->TryGetCurrentSetting("file_search_path", value)) {
      const auto search_paths = value.ToString();
      if (!search_paths.empty()) {
        for (const auto search_path :
             absl::StrSplit(absl::StripSuffix(search_paths, ","), ',')) {
          next_directories.emplace_back(std::string{search_path}, 0);
        }
      }
    }
    if (next_directories.empty()) {
      next_directories.emplace_back(".", 0, true);
    }
    PushNextDirectories(1, false);
  }

  if (HasMultipleCrawl(splits)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot use multiple \'**\' in one path"));
  }
}

void LocalGlobResult::PushNextDirectories(double share, bool has_files) const {
  const auto parts = next_directories.size() + (has_files ? 1 : 0);
  if (parts == 0) {
    listed_share += share;
    return;
  }
  share /= static_cast<double>(parts);
  if (has_files) {
    listed_share += share;
  }
  for (auto& directory : next_directories) {
    directory.share = share;
    expand_directories.push(std::move(directory));
  }
  next_directories.clear();
}

bool LocalGlobResult::ExpandNextPath(std::vector<OpenFileInfo>& files) const {
  if (expand_directories.empty()) {
    if (!found_files) {
      // no result found that matches the glob
      // last ditch effort: search the path as a string literal
      files = fs.FetchFileWithoutGlob(path, opener, absolute_path);
    }
    return false;
  }

  next_directories.clear();
  auto next_dir = expand_directories.top();
  auto is_empty = next_dir.is_empty;
  auto split_index = next_dir.split_index;
  auto& current_path = next_dir.path;

  auto& next_split = splits[split_index];
  bool is_last_component = split_index + 1 == splits.size();
  auto& next_component = next_split.path;
  bool has_glob = next_split.has_glob;
  // if it's the last chunk we need to find files, otherwise we find directories
  // not the last chunk: gather a list of all directories that match the glob
  // pattern
  if (!has_glob) {
    // no glob, just append as-is
    if (is_empty) {
      if (is_last_component) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("No glob in only component - but entire split has globs?"));
      }
      // no path yet - just append
      next_directories.emplace_back(next_component, split_index + 1);
    } else {
      if (is_last_component) {
        // last component - we are emitting a result here
        OpenFileInfo file(fs.JoinPath(current_path, next_component));
        const auto type = fs.DescribeFile(file, opener);
        if (type == FileType::FILE_TYPE_REGULAR ||
            type == FileType::FILE_TYPE_DIR) {
          files.push_back(std::move(file));
        }
      } else {
        // not the last component - add the next directory as "to-be-expanded"
        next_directories.emplace_back(fs.JoinPath(current_path, next_component),
                                      split_index + 1);
      }
    }
  } else {
    // glob - need to resolve the glob
    if (IsCrawl(next_component)) {
      if (is_last_component) {
        // the crawl is the last component - we are looking for files in this
        // directory any directories we encounter are added to the expand
        // directories
        CrawlDirectoryLevel(fs, current_path, files, next_directories,
                            split_index);
      } else {
        // not the last crawl
        // ** also matches the current directory (i.e. dir/**/file.parquet also
        // matches dir/file.parquet)
        next_directories.emplace_back(current_path, split_index + 1);
        // now crawl the contents of this directory - but don't add any files we
        // find
        CrawlDirectoryLevel(fs, current_path, nullptr, next_directories,
                            split_index);
      }
    } else {
      // glob this directory according to the next component
      if (is_last_component) {
        // last component - match files and place them in the result
        GlobFilesInternal(fs, current_path, next_component, false, files);
      } else {
        // not the last component - match directories and add to expansion list
        std::vector<OpenFileInfo> child_directories;
        GlobFilesInternal(fs, current_path, next_component, true,
                          child_directories);
        for (auto& file : child_directories) {
          next_directories.emplace_back(std::move(file.path), split_index + 1);
        }
      }
    }
  }
  expand_directories.pop();
  PushNextDirectories(next_dir.share, is_last_component);
  found_files |= !files.empty();
  return true;
}

std::unique_ptr<MultiFileList> LocalFileSystem::GlobFilesExtended(
  const std::string& path, const FileGlobInput& input,
  optional_ptr<FileOpener> opener) {
  return std::make_unique<LocalGlobResult>(
    *this, path, FileGlobOptions::ALLOW_EMPTY, opener);
}

std::unique_ptr<FileSystem> FileSystem::CreateLocal() {
  return std::make_unique<LocalFileSystem>();
}

}  // namespace duckdb
