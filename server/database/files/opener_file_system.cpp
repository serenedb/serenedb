#include "server/database/files/opener_file_system.hpp"
#include "server/formats/multi_file/list.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "server/session/client_context.hpp"
#include "server/database/database.hpp"
#include "server/database/config.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

std::unique_ptr<MemoryMappedFile> OpenerFileSystem::MemoryMapFile(const OpenFileInfo &path, FileOpenFlags flags,
                                                             const MMapOptions &options,
                                                             optional_ptr<FileOpener> opener) {
	VerifyNoOpener(opener);
	VerifyCanAccessFile(path.path,
	                    flags.OpenForWriting() ? RoleCapability::WriteServerFiles : RoleCapability::ReadServerFiles);
	return GetFileSystem().MemoryMapFile(path, flags, options, GetOpener());
}

std::shared_ptr<InputFile> OpenerFileSystem::OpenBlockFile(const std::string &path,
                                                      optional_ptr<const WrittenFile> written) {
	VerifyCanAccessFile(path, RoleCapability::ReadServerFiles);
	return GetFileSystem().OpenBlockFile(path, written);
}

std::unique_ptr<FileWriter> OpenerFileSystem::OpenFileWriter(const std::string &path, optional_ptr<FileOpener> opener) {
	VerifyNoOpener(opener);
	VerifyCanAccessFile(path, RoleCapability::WriteServerFiles);
	return GetFileSystem().OpenFileWriter(path, GetOpener());
}

void OpenerFileSystem::Compact(const std::vector<std::string> &paths) {
	for (auto &path : paths) {
		VerifyCanAccessFile(path, RoleCapability::WriteServerFiles);
	}
	GetFileSystem().Compact(paths);
}

std::unique_ptr<MultiFileList> OpenerFileSystem::Glob(const std::string &path, optional_ptr<FileOpener> opener) {
	VerifyNoOpener(opener);
	VerifyCanAccessFile(path, RoleCapability::ReadServerFiles);
	return GetFileSystem().Glob(path, GetOpener());
}

void OpenerFileSystem::VerifyNoOpener(optional_ptr<FileOpener> opener) {
	if (opener) {
		throw InternalException("OpenerFileSystem cannot take an opener - the opener is pushed automatically");
	}
}
void OpenerFileSystem::VerifyCanAccessFileInternal(const std::string &path, FileType type, RoleCapability sufficient) {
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

void OpenerFileSystem::VerifyCanAccessFile(const std::string &path, RoleCapability sufficient) {
	VerifyCanAccessFileInternal(path, FileType::FILE_TYPE_REGULAR, sufficient);
}

void OpenerFileSystem::VerifyCanAccessDirectory(const std::string &path, RoleCapability sufficient) {
	VerifyCanAccessFileInternal(path, FileType::FILE_TYPE_DIR, sufficient);
}

} // namespace duckdb
