#include "iresearch/common/opener_file_system.hpp"
#include "iresearch/common/compressed_file_system.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/memory_mapped_file.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

void OpenerFileSystem::RegisterCompressionFilesystem(unique_ptr<CompressedFileSystem> fs) {
	GetFileSystem().RegisterCompressionFilesystem(std::move(fs));
}

unique_ptr<MemoryMappedFile> OpenerFileSystem::MemoryMapFile(const OpenFileInfo &path, FileOpenFlags flags,
                                                             const MMapOptions &options,
                                                             optional_ptr<FileOpener> opener) {
	VerifyNoOpener(opener);
	VerifyCanAccessFile(path.path,
	                    flags.OpenForWriting() ? RoleCapability::WriteServerFiles : RoleCapability::ReadServerFiles);
	if (IsDuckDBExtensionName(path.path)) {
		VerifyCanAccessExtension(path.path, flags);
	}
	return GetFileSystem().MemoryMapFile(path, flags, options, GetOpener());
}

shared_ptr<InputFile> OpenerFileSystem::OpenBlockFile(const string &path) {
	VerifyCanAccessFile(path, RoleCapability::ReadServerFiles);
	return GetFileSystem().OpenBlockFile(path);
}

unique_ptr<FileWriter> OpenerFileSystem::OpenFileWriter(const string &path, optional_ptr<FileOpener> opener) {
	VerifyNoOpener(opener);
	VerifyCanAccessFile(path, RoleCapability::WriteServerFiles);
	if (IsDuckDBExtensionName(path)) {
		VerifyCanAccessExtension(path, FileFlags::FILE_FLAGS_WRITE);
	}
	return GetFileSystem().OpenFileWriter(path, GetOpener());
}

void OpenerFileSystem::Compact(const vector<string> &paths) {
	for (auto &path : paths) {
		VerifyCanAccessFile(path, RoleCapability::WriteServerFiles);
	}
	GetFileSystem().Compact(paths);
}

unique_ptr<MultiFileList> OpenerFileSystem::GlobFilesExtended(const string &path, const FileGlobInput &input,
                                                              optional_ptr<FileOpener> opener) {
	VerifyNoOpener(opener);
	VerifyCanAccessFile(path, RoleCapability::ReadServerFiles);
	return GetFileSystem().Glob(path, input, GetOpener());
}

void OpenerFileSystem::VerifyNoOpener(optional_ptr<FileOpener> opener) {
	if (opener) {
		throw InternalException("OpenerFileSystem cannot take an opener - the opener is pushed automatically");
	}
}
void OpenerFileSystem::VerifyCanAccessFileInternal(const string &path, FileType type, RoleCapability sufficient) {
	if (!ChecksAccess()) {
		return;
	}
	auto opener = GetOpener();
	if (!opener) {
		return;
	}
	auto context = opener->TryGetClientContext();
	if (context) {
		context->CheckFileAccess(path, sufficient);
	}
	auto db = opener->TryGetDatabase();
	if (!db) {
		return;
	}
	auto &config = db->config;
	if (Settings::Get<EnableExternalAccessSetting>(config)) {
		return;
	}
	auto canonical_path = config.file_system->CanonicalizePath(path, opener);
	if (!config.CanAccessFile(canonical_path, type)) {
		throw PermissionException("Cannot access %s \"%s\" - file system operations are disabled by configuration",
		                          type == FileType::FILE_TYPE_DIR ? "directory" : "file", path);
	}
}

void OpenerFileSystem::VerifyCanAccessFile(const string &path, RoleCapability sufficient) {
	VerifyCanAccessFileInternal(path, FileType::FILE_TYPE_REGULAR, sufficient);
}

void OpenerFileSystem::VerifyCanAccessDirectory(const string &path, RoleCapability sufficient) {
	VerifyCanAccessFileInternal(path, FileType::FILE_TYPE_DIR, sufficient);
}

} // namespace duckdb
