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

#include "iresearch/io/files/opener_file_system.hpp"

#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

void OpenerFileSystem::RegisterCompressionFilesystem(
  std::unique_ptr<CompressedFileSystem> fs) {
  GetFileSystem().RegisterCompressionFilesystem(std::move(fs));
}

std::unique_ptr<MemoryMappedFile> OpenerFileSystem::MemoryMapFile(
  const OpenFileInfo& path, FileOpenFlags flags, const MMapOptions& options,
  optional_ptr<FileOpener> opener) {
  VerifyNoOpener(opener);
  VerifyCanAccessFile(path.path,
                      flags.OpenForWriting() ? FileUse::Write : FileUse::Read);
  return GetFileSystem().MemoryMapFile(path, flags, options, GetOpener());
}

std::shared_ptr<InputFile> OpenerFileSystem::OpenBlockFile(
  const std::string& path, optional_ptr<const WrittenFile> written) {
  VerifyCanAccessFile(path, FileUse::Read);
  return GetFileSystem().OpenBlockFile(path, written);
}

std::unique_ptr<FileWriter> OpenerFileSystem::OpenFileWriter(
  const std::string& path, optional_ptr<FileOpener> opener) {
  VerifyNoOpener(opener);
  VerifyCanAccessFile(path, FileUse::Write);
  return GetFileSystem().OpenFileWriter(path, GetOpener());
}

void OpenerFileSystem::Compact(std::span<const std::string> paths) {
  for (auto& path : paths) {
    VerifyCanAccessFile(path, FileUse::Write);
  }
  GetFileSystem().Compact(paths);
}

std::unique_ptr<MultiFileList> OpenerFileSystem::GlobFilesExtended(
  const std::string& path, const FileGlobInput& input,
  optional_ptr<FileOpener> opener) {
  VerifyNoOpener(opener);
  VerifyCanAccessFile(path, FileUse::Read);
  return GetFileSystem().Glob(path, input, GetOpener());
}

void OpenerFileSystem::VerifyNoOpener(optional_ptr<FileOpener> opener) {
  if (opener) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("OpenerFileSystem cannot take an opener - the "
                            "opener is pushed automatically"));
  }
}
void OpenerFileSystem::VerifyCanAccessFileInternal(const std::string& path,
                                                   FileType type, FileUse use) {
  if (!ChecksAccess() || IsClientStream(path)) {
    return;
  }
  auto opener = GetOpener();
  if (!opener) {
    return;
  }
  opener->CheckAccess(path, use);
  auto& config = irs::Runtime::Get().Config();
  if (Settings::Get<EnableExternalAccessSetting>(config)) {
    return;
  }
  auto canonical_path = config.file_system->CanonicalizePath(path, opener);
  if (!config.CanAccessFile(canonical_path, type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("Cannot access ",
              type == FileType::FILE_TYPE_DIR ? "directory" : "file", " \"",
              path,
              "\" - file system operations are disabled by configuration"));
  }
}

void OpenerFileSystem::VerifyCanAccessFile(const std::string& path,
                                           FileUse use) {
  VerifyCanAccessFileInternal(path, FileType::FILE_TYPE_REGULAR, use);
}

void OpenerFileSystem::VerifyCanAccessDirectory(const std::string& path,
                                                FileUse use) {
  VerifyCanAccessFileInternal(path, FileType::FILE_TYPE_DIR, use);
}

}  // namespace duckdb
