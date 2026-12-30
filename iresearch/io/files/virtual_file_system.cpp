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

#include "iresearch/io/files/virtual_file_system.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/io/cache/caching_file_system_wrapper.hpp"
#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/file_name_extensions.hpp"
#include "iresearch/io/files/gzip_file_system.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/io/files/pipe_file_system.hpp"
#include "iresearch/io/files/zstd_file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

VirtualFileSystem::VirtualFileSystem()
  : VirtualFileSystem(FileSystem::CreateLocal()) {}

VirtualFileSystem::VirtualFileSystem(std::unique_ptr<FileSystem>&& inner) {
  default_file_system.name = inner->GetName();
  default_file_system.file_system = inner.get();
  default_file_system.owner = std::move(inner);
  VirtualFileSystem::RegisterCompressionFilesystem(
    std::make_unique<GZipFileSystem>());
  VirtualFileSystem::RegisterCompressionFilesystem(
    std::make_unique<ZStdFileSystem>());
}

VirtualFileSystem::~VirtualFileSystem() = default;

std::unique_ptr<MemoryMappedFile> VirtualFileSystem::MemoryMapFile(
  const OpenFileInfo& path, FileOpenFlags flags, const MMapOptions& options,
  optional_ptr<FileOpener> opener) {
  return FindFileSystem(path.path).MemoryMapFile(path, flags, options, opener);
}

std::shared_ptr<InputFile> VirtualFileSystem::OpenBlockFile(
  const std::string& path, optional_ptr<const WrittenFile> written) {
  return FindFileSystem(path).OpenBlockFile(path, written);
}

std::unique_ptr<FileWriter> VirtualFileSystem::OpenFileWriter(
  const std::string& path, optional_ptr<FileOpener> opener) {
  return FindFileSystem(path).OpenFileWriter(path, opener);
}

void VirtualFileSystem::Compact(std::span<const std::string> paths) {
  D_ASSERT(!paths.empty());
  FindFileSystem(paths[0]).Compact(paths);
}

FileSystem& VirtualFileSystem::GetDefaultFileSystem() {
  auto& fs = *default_file_system.file_system.load();
  SDB_IF_FAILURE("local_file_system_disabled") {
    throw PermissionException(
      "File system %s has been disabled by configuration", fs.GetName());
  }
  return fs;
}

optional_ptr<CompressedFileSystem> CompressionCandidate(
  FileSystem& fs, const std::string& path, const FileCompressionType& mode,
  QueryContext context) {
  if (mode.IsAutoDetect()) {
    auto name = FileNameForRead(path, context);
    if (name.size() != path.size()) {
      return fs.GetCompressedFileSystem(mode, std::string(name));
    }
  }
  return fs.GetCompressedFileSystem(mode, path);
}

optional_ptr<CompressedFileSystem> VirtualFileSystem::FindCompressionFileSystem(
  const FileCompressionType& compression, const std::string& filepath) {
  if (compression.IsUncompressed()) {
    return nullptr;
  }
  const idx_t count = compression_system_count;
  auto resolved = compression.IsAutoDetect()
                    ? ParseFileNameExtensions(filepath).compression
                    : compression;
  if (resolved.IsUncompressed()) {
    std::optional<std::string> lower_path;
    for (idx_t i = 0; i < count; ++i) {
      auto& entry = compression_systems[i];
      auto* fs = entry.file_system.load();
      if (!fs || entry.compression == FileCompressionType::GZIP.ToString() ||
          entry.compression == FileCompressionType::ZSTD.ToString()) {
        continue;
      }
      if (!lower_path) {
        lower_path = absl::AsciiStrToLower(FilePathWithoutQuery(filepath));
      }
      if (fs->CanHandleFile(*lower_path)) {
        return fs;
      }
    }
    return nullptr;
  }

  // The compression type is known - look it up in the registry.
  for (idx_t i = 0; i < count; i++) {
    auto& compression_system = compression_systems[i];
    auto file_system = compression_system.file_system.load();
    if (file_system && compression_system.compression == resolved.ToString()) {
      return file_system;
    }
  }
  std::string known = "auto, none";
  for (idx_t i = 0; i < count; i++) {
    absl::StrAppend(&known, ", ", compression_systems[i].compression);
  }
  throw InvalidInputException(
    "Unsupported COMPRESSION '%s', expected one of: %s", resolved.ToString(),
    known);
}

std::unique_ptr<FileHandle> VirtualFileSystem::OpenFileExtended(
  const OpenFileInfo& file, FileOpenFlags flags,
  optional_ptr<FileOpener> opener) {
  auto compression =
    flags.OpenForWriting() ? flags.Compression() : ReadCompression(file, flags);
  // open the base file handle in UNCOMPRESSED mode
  flags.SetCompression(FileCompressionType::UNCOMPRESSED);

  auto& internal_filesystem = FindFileSystem(file.path);

  // File handle gets created.
  std::unique_ptr<FileHandle> file_handle = nullptr;

  // Handle caching logic.
  if (flags.GetCachingMode() != CachingMode::NO_CACHING) {
    auto caching_filesystem = std::make_shared<CachingFileSystemWrapper>(
      internal_filesystem, flags.GetCachingMode());
    // caching filesystem's lifecycle is extended inside of caching file handle.
    file_handle = caching_filesystem->OpenFile(file, flags, opener);
  } else {
    file_handle = internal_filesystem.OpenFile(file, flags, opener);
  }
  if (!file_handle) {
    return nullptr;
  }

  try {
    // Evaluate and apply compression option then.
    const auto context = !flags.MultiClientAccess()
                           ? FileOpener::TryGetClientContext(opener)
                           : QueryContext();
    const bool fifo = file_handle->GetType() == FileType::FILE_TYPE_FIFO;
    const bool detect = !flags.OpenForWriting() && compression.IsAutoDetect();
    const bool anonymous = detect && file_handle->IsAnonymousInput();
    auto compression_filesystem =
      anonymous ? nullptr
                : CompressionCandidate(*this, file.path, compression, context);
    if (detect && (anonymous || compression_filesystem)) {
      auto candidate = anonymous ? FileCompressionType::AUTO_DETECT
                                 : compression_filesystem->GetCompressionType();
      if (anonymous || candidate == FileCompressionType::GZIP ||
          candidate == FileCompressionType::ZSTD) {
        if (fifo || !file_handle->CanSeek()) {
          return PipeFileSystem::OpenPipe(context, std::move(file_handle), this,
                                          std::move(candidate));
        }
        char prefix[FileStreamDecoder::SIGNATURE_SIZE];
        auto size = std::min<idx_t>(sizeof(prefix), file_handle->GetFileSize());
        if (size) {
          file_handle->Read(context, prefix, size, 0);
        }
        auto detected =
          FileStreamDecoder::Detect({prefix, size}, true, candidate);
        compression_filesystem = FindCompressionFileSystem(detected, file.path);
      }
    }
    if (fifo) {
      file_handle = PipeFileSystem::OpenPipe(context, std::move(file_handle));
    }
    if (compression_filesystem) {
      file_handle = compression_filesystem->OpenCompressedFile(
        context, std::move(file_handle), flags.OpenForWriting());
    }
  } catch (...) {
    auto error = std::current_exception();
    if (flags.OpenForWriting() && file_handle) {
      try {
        file_handle->AbortWrite();
      } catch (...) {  // NOLINT
      }
    }
    std::rethrow_exception(error);
  }
  return file_handle;
}

void VirtualFileSystem::Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
                             idx_t location) {
  handle.file_system.Read(handle, buffer, nr_bytes, location);
}

void VirtualFileSystem::ReadScattered(FileHandle& handle,
                                      std::span<const FileReadTarget> targets,
                                      idx_t location) {
  handle.file_system.ReadScattered(handle, targets, location);
}

void VirtualFileSystem::ReadStreamed(FileHandle& handle,
                                     std::span<const FileReadTarget> targets,
                                     idx_t location,
                                     FileReadProgress& progress) {
  handle.file_system.ReadStreamed(handle, targets, location, progress);
}

void VirtualFileSystem::Write(FileHandle& handle, void* buffer,
                              int64_t nr_bytes, idx_t location) {
  handle.file_system.Write(handle, buffer, nr_bytes, location);
}

int64_t VirtualFileSystem::Read(FileHandle& handle, void* buffer,
                                int64_t nr_bytes) {
  return handle.file_system.Read(handle, buffer, nr_bytes);
}

int64_t VirtualFileSystem::Write(FileHandle& handle, void* buffer,
                                 int64_t nr_bytes) {
  return handle.file_system.Write(handle, buffer, nr_bytes);
}

int64_t VirtualFileSystem::GetFileSize(FileHandle& handle) {
  return handle.file_system.GetFileSize(handle);
}
timestamp_t VirtualFileSystem::GetLastModifiedTime(FileHandle& handle) {
  return handle.file_system.GetLastModifiedTime(handle);
}
std::string VirtualFileSystem::GetVersionTag(FileHandle& handle) {
  return handle.file_system.GetVersionTag(handle);
}
FileType VirtualFileSystem::GetFileType(FileHandle& handle) {
  return handle.file_system.GetFileType(handle);
}
FileMetadata VirtualFileSystem::Stats(FileHandle& handle) {
  return handle.file_system.Stats(handle);
}

std::optional<FileMetadata> VirtualFileSystem::GetStatsIfExists(
  const OpenFileInfo& file, optional_ptr<FileOpener> opener) {
  return FindFileSystem(file.path).GetStatsIfExists(file, opener);
}

void VirtualFileSystem::Truncate(FileHandle& handle, int64_t new_size) {
  handle.file_system.Truncate(handle, new_size);
}

void VirtualFileSystem::FileSync(FileHandle& handle) {
  handle.file_system.FileSync(handle);
}

void VirtualFileSystem::HintWriteback(FileHandle& handle, idx_t location,
                                      idx_t nr_bytes) {
  handle.file_system.HintWriteback(handle, location, nr_bytes);
}

void VirtualFileSystem::SyncDirectory(const std::string& directory,
                                      optional_ptr<FileOpener> opener) {
  FindFileSystem(directory).SyncDirectory(directory, opener);
}

// need to look up correct fs for this
FileExistence VirtualFileSystem::TryDirectoryExists(
  const std::string& directory, optional_ptr<FileOpener> opener,
  optional_ptr<ErrorData> error) {
  try {
    return FindFileSystem(directory).TryDirectoryExists(directory, opener,
                                                        error);
  } catch (std::exception& ex) {
    return ClassifyExistenceFailure(ex, error);
  }
}
void VirtualFileSystem::CreateDirectory(const std::string& directory,
                                        optional_ptr<FileOpener> opener) {
  CreateDirectoryExtended(directory, {CreateDirectoryMode::SINGLE}, opener);
}

bool VirtualFileSystem::CreateDirectoryExtended(
  const std::string& directory, const CreateDirectoryOptions& options,
  optional_ptr<FileOpener> opener) {
  return FindFileSystem(directory).CreateDirectoryExtended(directory, options,
                                                           opener);
}

void VirtualFileSystem::CreateDirectoriesRecursive(
  const std::string& path, optional_ptr<FileOpener> opener) {
  CreateDirectoryExtended(path, {CreateDirectoryMode::RECURSIVE}, opener);
}

void VirtualFileSystem::RemoveDirectory(const std::string& directory,
                                        optional_ptr<FileOpener> opener) {
  RemoveDirectoryExtended(directory, {RemoveDirectoryMode::RECURSIVE}, opener);
}

bool VirtualFileSystem::RemoveDirectoryExtended(
  const std::string& directory, const RemoveDirectoryOptions& options,
  optional_ptr<FileOpener> opener) {
  return FindFileSystem(directory).RemoveDirectoryExtended(directory, options,
                                                           opener);
}

bool VirtualFileSystem::ListFilesExtended(
  const std::string& directory,
  const std::function<void(OpenFileInfo& info)>& callback,
  optional_ptr<FileOpener> opener, const ListFilesOptions& options) {
  return FindFileSystem(directory).ListFiles(directory, callback, opener,
                                             options);
}

void VirtualFileSystem::MoveFile(const std::string& source,
                                 const std::string& target,
                                 optional_ptr<FileOpener> opener) {
  FindFileSystem(source).MoveFile(source, target, opener);
}

void VirtualFileSystem::CopyFile(const std::string& source,
                                 const std::string& target,
                                 optional_ptr<FileOpener> opener) {
  FindFileSystem(source).CopyFile(source, target, opener);
}

FileExistence VirtualFileSystem::TryFileExists(const std::string& filename,
                                               optional_ptr<FileOpener> opener,
                                               optional_ptr<ErrorData> error) {
  try {
    return FindFileSystem(filename).TryFileExists(filename, opener, error);
  } catch (std::exception& ex) {
    return ClassifyExistenceFailure(ex, error);
  }
}

bool VirtualFileSystem::IsPipe(const std::string& filename,
                               optional_ptr<FileOpener> opener) {
  return FindFileSystem(filename).IsPipe(filename, opener);
}

void VirtualFileSystem::RemoveFile(const std::string& filename,
                                   optional_ptr<FileOpener> opener) {
  FindFileSystem(filename).RemoveFile(filename, opener);
}

bool VirtualFileSystem::TryRemoveFile(const std::string& filename,
                                      optional_ptr<FileOpener> opener) {
  return FindFileSystem(filename).TryRemoveFile(filename, opener);
}

void VirtualFileSystem::RemoveFiles(std::span<const std::string> filenames,
                                    optional_ptr<FileOpener> opener) {
  reference_map_t<FileSystem, std::vector<std::string>> files_by_fs;
  for (const auto& filename : filenames) {
    auto& fs = FindFileSystem(filename);
    files_by_fs[fs].push_back(filename);
  }
  for (auto& entry : files_by_fs) {
    entry.first.get().RemoveFiles(entry.second, opener);
  }
}

std::string VirtualFileSystem::PathSeparator(const std::string& path) {
  return FindFileSystem(path).PathSeparator(path);
}

std::string VirtualFileSystem::CanonicalizePath(
  const std::string& path_p, optional_ptr<FileOpener> opener) {
  return FindFileSystem(path_p).CanonicalizePath(path_p, opener);
}

std::unique_ptr<MultiFileList> VirtualFileSystem::GlobFilesExtended(
  const std::string& path, const FileGlobInput& input,
  optional_ptr<FileOpener> opener) {
  return FindFileSystem(path).Glob(path, input, opener);
}

void VirtualFileSystem::RegisterSubSystem(std::unique_ptr<FileSystem> fs) {
  absl::MutexLock guard(registry_lock);
  auto name = fs->GetName();
  if (FindRegistered(name)) {
    throw InvalidInputException(
      "Filesystem with name %s has already been registered, cannot "
      "re-register!",
      name);
  }
  const idx_t count = sub_system_count;
  if (count == MAX_SUB_SYSTEMS) {
    throw InvalidInputException(
      "Filesystem %s cannot be registered: at most %d filesystems can be "
      "registered",
      name, MAX_SUB_SYSTEMS);
  }
  auto& sub_system = sub_systems[count];
  sub_system.name = std::move(name);
  sub_system.file_system = fs.get();
  sub_system.owner = std::move(fs);
  sub_system_count = count + 1;
}

optional_ptr<CompressedFileSystem> VirtualFileSystem::GetCompressedFileSystem(
  const FileCompressionType& compression, const std::string& path) {
  return FindCompressionFileSystem(compression, path);
}

void VirtualFileSystem::RegisterCompressionFilesystem(
  std::unique_ptr<CompressedFileSystem> fs) {
  absl::MutexLock guard(registry_lock);
  auto compression = fs->GetCompressionType().ToString();
  const idx_t count = compression_system_count;
  if (count == MAX_COMPRESSION_SYSTEMS) {
    throw InvalidInputException(
      "Compression filesystem %s cannot be registered: at most %d compression "
      "filesystems can be registered",
      compression, MAX_COMPRESSION_SYSTEMS);
  }
  auto& compression_system = compression_systems[count];
  compression_system.compression = compression;
  compression_system.file_system = fs.get();
  compression_system.owner = std::move(fs);
  compression_system_count = count + 1;
  for (idx_t i = 0; i < count; i++) {
    if (compression_systems[i].compression == compression) {
      compression_systems[i].file_system = nullptr;
    }
  }
}

optional_ptr<VirtualFileSystem::SubSystem> VirtualFileSystem::FindRegistered(
  const std::string& name) {
  const idx_t count = sub_system_count;
  for (idx_t i = 0; i < count; i++) {
    auto& sub_system = sub_systems[i];
    if (sub_system.file_system.load() && sub_system.name == name) {
      return sub_system;
    }
  }
  return nullptr;
}

void VirtualFileSystem::UnregisterSubSystem(const std::string& name) {
  absl::MutexLock guard(registry_lock);
  auto sub_system = FindRegistered(name);
  if (sub_system) {
    sub_system->file_system = nullptr;
  }
}

std::unique_ptr<FileSystem> VirtualFileSystem::ExtractSubSystem(
  const std::string& name) {
  absl::MutexLock guard(registry_lock);
  auto sub_system = FindRegistered(name);
  if (!sub_system) {
    return nullptr;
  }
  sub_system->file_system = nullptr;
  return std::move(sub_system->owner);
}

std::vector<std::string> VirtualFileSystem::ListSubSystems() {
  std::vector<std::string> names;
  const idx_t count = sub_system_count;
  for (idx_t i = 0; i < count; i++) {
    auto& sub_system = sub_systems[i];
    if (sub_system.file_system.load()) {
      names.push_back(sub_system.name);
    }
  }
  return names;
}

std::string VirtualFileSystem::GetName() const { return "VirtualFileSystem"; }

FileSystem& VirtualFileSystem::FindFileSystem(const std::string& path) {
  auto* const default_fs = default_file_system.file_system.load();
  auto* match = default_fs;
  const idx_t count = sub_system_count;
  for (idx_t i = 0; i < count; i++) {
    auto fs = sub_systems[i].file_system.load();
    if (!fs || !fs->CanHandleFile(path)) {
      continue;
    }
    match = fs;
    if (fs->IsManuallySet()) {
      break;
    }
  }
  SDB_IF_FAILURE("local_file_system_disabled") {
    if (match == default_fs) {
      throw PermissionException(
        "File system %s has been disabled by configuration", match->GetName());
    }
  }
  return *match;
}

}  // namespace duckdb
