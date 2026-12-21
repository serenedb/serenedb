#include "iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp"

#include "iresearch/common/compressed_file_system.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/formats/row_remote.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

namespace {
// Get database instance from file opener, throw InvalidInput exception.
DatabaseInstance &GetDatabaseInstance(optional_ptr<FileOpener> file_opener) {
	if (file_opener == nullptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot get database instance out of file opener, because file opener is nullptr."));
	}
	auto database_ptr = file_opener->TryGetDatabase();
	if (database_ptr == nullptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot extract database instance out of file opener."));
	}
	return *database_ptr;
}
} // namespace

//===----------------------------------------------------------------------===//
// CachingFileHandleWrapper implementation
//===----------------------------------------------------------------------===//
CachingFileHandleWrapper::CachingFileHandleWrapper(std::shared_ptr<CachingFileSystemWrapper> file_system,
                                                   std::unique_ptr<CachingFileHandle> handle, const FileOpenFlags &flags)
    : FileHandle(*file_system, handle->GetPath(), flags), caching_file_system(std::move(file_system)),
      caching_handle(std::move(handle)) {
	D_ASSERT(!flags.OpenForWriting());
	D_ASSERT(!flags.OpenForAppending());
}

CachingFileHandleWrapper::~CachingFileHandleWrapper() {
}

void CachingFileHandleWrapper::Close() {
	ahead.reset();
	ahead_source.reset();
	caching_handle.reset();
}

//===----------------------------------------------------------------------===//
// CachingFileSystemWrapper implementation
//===----------------------------------------------------------------------===//
CachingFileSystemWrapper::CachingFileSystemWrapper(FileSystem &file_system, DatabaseInstance &db, CachingMode mode)
    : caching_file_system(file_system, db), underlying_file_system(file_system), caching_mode(mode) {
}

CachingFileSystemWrapper::CachingFileSystemWrapper(FileSystem &file_system, optional_ptr<FileOpener> file_opener,
                                                   CachingMode mode)
    : caching_file_system(file_system, GetDatabaseInstance(file_opener)), underlying_file_system(file_system),
      caching_mode(mode) {
}

bool CachingFileSystemWrapper::ShouldUseCache(const std::string &path) const {
	if (caching_mode == CachingMode::ALWAYS_CACHE) {
		return true;
	}
	if (caching_mode == CachingMode::NO_CACHING) {
		return false;
	}
	D_ASSERT(caching_mode == CachingMode::CACHE_REMOTE_ONLY);
	return FileSystem::IsRemoteFile(path);
}

CachingFileHandle *CachingFileSystemWrapper::GetCachingHandleIfPossible(FileHandle &handle) {
	const auto &filepath = handle.GetPath();
	if (!ShouldUseCache(filepath)) {
		return nullptr;
	}
	auto &wrapper = handle.Cast<CachingFileHandleWrapper>();
	return wrapper.caching_handle.get();
}

CachingFileSystemWrapper::~CachingFileSystemWrapper() {
}

optional_ptr<CachingFileHandle> CachingFileSystemWrapper::CachingHandle(FileHandle &handle) {
	auto wrapper = dynamic_cast<CachingFileHandleWrapper *>(&handle);
	if (!wrapper) {
		return nullptr;
	}
	return wrapper->caching_handle.get();
}

std::string CachingFileSystemWrapper::GetName() const {
	return "CachingFileSystemWrapper";
}

//===----------------------------------------------------------------------===//
// Write Operations (Not Supported - Read-Only Filesystem)
//===----------------------------------------------------------------------===//
void CachingFileSystemWrapper::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CachingFileSystemWrapper: Write operations are not supported. "
	                        "CachingFileSystemWrapper is a read-only caching filesystem."));
}

int64_t CachingFileSystemWrapper::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CachingFileSystemWrapper: Write operations are not supported. "
	                        "CachingFileSystemWrapper is a read-only caching filesystem."));
}

bool CachingFileSystemWrapper::Trim(FileHandle &handle, idx_t offset_bytes, idx_t length_bytes) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CachingFileSystemWrapper: Trim operations are not supported. "
	                        "CachingFileSystemWrapper is a read-only caching filesystem."));
}

void CachingFileSystemWrapper::Truncate(FileHandle &handle, int64_t new_size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CachingFileSystemWrapper: Truncate operations are not supported. "
	                        "CachingFileSystemWrapper is a read-only caching filesystem."));
}

void CachingFileSystemWrapper::FileSync(FileHandle &handle) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CachingFileSystemWrapper: FileSync operations are not supported. "
	                        "CachingFileSystemWrapper is a read-only caching filesystem."));
}

void CachingFileSystemWrapper::SyncDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	underlying_file_system.SyncDirectory(directory, opener);
}

void CachingFileSystemWrapper::SyncFiles(const std::vector<std::string> &paths, optional_ptr<FileOpener> opener) {
	underlying_file_system.SyncFiles(paths, opener);
}

//===----------------------------------------------------------------------===//
// OpenFile Operations
//===----------------------------------------------------------------------===//
std::unique_ptr<FileHandle> CachingFileSystemWrapper::OpenFile(const std::string &path, FileOpenFlags flags,
                                                          optional_ptr<FileOpener> opener) {
	return OpenFile(OpenFileInfo(path), flags, opener);
}

std::unique_ptr<FileHandle> CachingFileSystemWrapper::OpenFile(const OpenFileInfo &path, FileOpenFlags flags,
                                                          optional_ptr<FileOpener> opener) {
	if (SupportsOpenFileExtended()) {
		return OpenFileExtended(path, std::move(flags), opener);
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("CachingFileSystemWrapper: OpenFile is not implemented!"));
}

std::unique_ptr<FileHandle> CachingFileSystemWrapper::OpenFileExtended(const OpenFileInfo &path, FileOpenFlags flags,
                                                                  optional_ptr<FileOpener> opener) {
	if (flags.OpenForWriting()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CachingFileSystemWrapper: Cannot open file for writing. "
		                        "CachingFileSystemWrapper is a read-only caching filesystem."));
	}
	if (!flags.OpenForReading()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CachingFileSystemWrapper: File must be opened for reading. "
		                        "CachingFileSystemWrapper is a read-only caching filesystem."));
	}

	if (ShouldUseCache(path.path)) {
		auto caching_handle = caching_file_system.OpenFile(path, flags, opener);
		return std::make_unique<CachingFileHandleWrapper>(shared_from_this(), std::move(caching_handle), flags);
	}
	// Bypass cache, use underlying file system directly.
	return underlying_file_system.OpenFile(path, flags, opener);
}

bool CachingFileSystemWrapper::SupportsOpenFileExtended() const {
	return true;
}

//===----------------------------------------------------------------------===//
// Read Operations
//===----------------------------------------------------------------------===//
void CachingFileSystemWrapper::Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.Read(handle, buffer, nr_bytes, location);
	}
	if (!caching_handle->CacheAllowed()) {
		auto file_handle = caching_handle->GetFileHandle();
		return underlying_file_system.Read(*file_handle, buffer, nr_bytes, location);
	}

	auto group = caching_handle->Read(NumericCast<idx_t>(nr_bytes), location);
	group.CopyTo(static_cast<data_ptr_t>(buffer), NumericCast<idx_t>(nr_bytes));
}

void CachingFileSystemWrapper::ReadInPlace(FileHandle &handle, idx_t nr_bytes, idx_t location) {
	auto file = handle.Cast<CachingFileHandleWrapper>().caching_handle->GetFileHandle();
	file->file_system.ReadInPlace(*file, nr_bytes, location);
}

int64_t CachingFileSystemWrapper::Read(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	const idx_t current_position = SeekPosition(handle);
	const idx_t max_read = NumericCast<idx_t>(GetFileSize(handle)) - current_position;
	nr_bytes = MinValue<int64_t>(NumericCast<int64_t>(max_read), nr_bytes);
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle || nr_bytes <= 0 || !caching_handle->CacheAllowed()) {
		Read(handle, buffer, nr_bytes, current_position);
	} else {
		auto &wrapper = handle.Cast<CachingFileHandleWrapper>();
		if (!wrapper.ahead) {
			auto &db = caching_handle->GetDatabase();
			wrapper.ahead_source = std::make_unique<RemoteRowSource>(handle, caching_handle->GetFileSize(), Allocator::Get(db),
			                                                  TaskScheduler::GetScheduler(db));
			wrapper.ahead = wrapper.ahead_source->Cursor();
		}
		wrapper.ahead->Read(static_cast<char *>(buffer), NumericCast<idx_t>(nr_bytes), current_position);
	}
	Seek(handle, current_position + NumericCast<idx_t>(nr_bytes));
	return nr_bytes;
}

//===----------------------------------------------------------------------===//
// File Metadata Operations
//===----------------------------------------------------------------------===//
int64_t CachingFileSystemWrapper::GetFileSize(FileHandle &handle) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.GetFileSize(handle);
	}

	return NumericCast<int64_t>(caching_handle->GetFileSize());
}

timestamp_t CachingFileSystemWrapper::GetLastModifiedTime(FileHandle &handle) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.GetLastModifiedTime(handle);
	}

	return caching_handle->GetLastModifiedTime();
}

std::string CachingFileSystemWrapper::GetVersionTag(FileHandle &handle) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.GetVersionTag(handle);
	}

	return caching_handle->GetVersionTag();
}

FileType CachingFileSystemWrapper::GetFileType(FileHandle &handle) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.GetFileType(handle);
	}

	auto file_handle = caching_handle->GetFileHandle();
	return underlying_file_system.GetFileType(*file_handle);
}

FileMetadata CachingFileSystemWrapper::Stats(FileHandle &handle) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.Stats(handle);
	}

	auto file_handle = caching_handle->GetFileHandle();
	return underlying_file_system.Stats(*file_handle);
}

std::optional<FileMetadata> CachingFileSystemWrapper::GetStatsIfExists(const OpenFileInfo &file,
                                                                  optional_ptr<FileOpener> opener) {
	return underlying_file_system.GetStatsIfExists(file, opener);
}

//===----------------------------------------------------------------------===//
// Directory Operations
//===----------------------------------------------------------------------===//
FileExistence CachingFileSystemWrapper::TryDirectoryExists(const std::string &directory, optional_ptr<FileOpener> opener,
                                                           optional_ptr<ErrorData> error) {
	return underlying_file_system.TryDirectoryExists(directory, opener, error);
}

void CachingFileSystemWrapper::CreateDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	CreateDirectoryExtended(directory, {CreateDirectoryMode::SINGLE}, opener);
}

bool CachingFileSystemWrapper::CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &options,
                                                       optional_ptr<FileOpener> opener) {
	return underlying_file_system.CreateDirectoryExtended(directory, options, opener);
}

void CachingFileSystemWrapper::CreateDirectoriesRecursive(const std::string &path, optional_ptr<FileOpener> opener) {
	CreateDirectoryExtended(path, {CreateDirectoryMode::RECURSIVE}, opener);
}

void CachingFileSystemWrapper::RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	RemoveDirectoryExtended(directory, {RemoveDirectoryMode::RECURSIVE}, opener);
}

bool CachingFileSystemWrapper::RemoveDirectoryExtended(const std::string &directory, const RemoveDirectoryOptions &options,
                                                       optional_ptr<FileOpener> opener) {
	return underlying_file_system.RemoveDirectoryExtended(directory, options, opener);
}

bool CachingFileSystemWrapper::ListFiles(const std::string &directory,
                                         const std::function<void(const std::string &, bool)> &callback,
                                         FileOpener *opener) {
	return underlying_file_system.ListFiles(directory, callback, opener);
}

bool CachingFileSystemWrapper::ListFilesExtended(const std::string &directory,
                                                 const std::function<void(OpenFileInfo &info)> &callback,
                                                 optional_ptr<FileOpener> opener, const ListFilesOptions &options) {
	// Use the public ListFiles API which will internally call `ListFilesExtended` if supported.
	return underlying_file_system.ListFiles(directory, callback, opener, options);
}

bool CachingFileSystemWrapper::SupportsListFilesExtended() const {
	// Cannot delegate to internal filesystem's invocation since it's `protected`.
	return true;
}

void CachingFileSystemWrapper::MoveFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) {
	underlying_file_system.MoveFile(source, target, opener);
}

void CachingFileSystemWrapper::CopyFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) {
	underlying_file_system.CopyFile(source, target, opener);
}

FileExistence CachingFileSystemWrapper::TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener,
                                                      optional_ptr<ErrorData> error) {
	return underlying_file_system.TryFileExists(filename, opener, error);
}

bool CachingFileSystemWrapper::IsPipe(const std::string &filename, optional_ptr<FileOpener> opener) {
	return underlying_file_system.IsPipe(filename, opener);
}

void CachingFileSystemWrapper::RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	underlying_file_system.RemoveFile(filename, opener);
}

bool CachingFileSystemWrapper::TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	return underlying_file_system.TryRemoveFile(filename, opener);
}

//===----------------------------------------------------------------------===//
// Path Operations
//===----------------------------------------------------------------------===//
std::string CachingFileSystemWrapper::GetHomeDirectory() {
	return underlying_file_system.GetHomeDirectory();
}

std::string CachingFileSystemWrapper::ExpandPath(const std::string &path) {
	return underlying_file_system.ExpandPath(path);
}

std::string CachingFileSystemWrapper::PathSeparator(const std::string &path) {
	return underlying_file_system.PathSeparator(path);
}

std::vector<OpenFileInfo> CachingFileSystemWrapper::Glob(const std::string &path, FileOpener *opener) {
	return underlying_file_system.Glob(path, opener);
}

//===----------------------------------------------------------------------===//
// SubSystem Operations
//===----------------------------------------------------------------------===//
void CachingFileSystemWrapper::RegisterSubSystem(std::unique_ptr<FileSystem> sub_fs) {
	underlying_file_system.RegisterSubSystem(std::move(sub_fs));
}

void CachingFileSystemWrapper::RegisterCompressionFilesystem(std::unique_ptr<CompressedFileSystem> fs) {
	underlying_file_system.RegisterCompressionFilesystem(std::move(fs));
}

void CachingFileSystemWrapper::UnregisterSubSystem(const std::string &name) {
	underlying_file_system.UnregisterSubSystem(name);
}

std::unique_ptr<FileSystem> CachingFileSystemWrapper::ExtractSubSystem(const std::string &name) {
	return underlying_file_system.ExtractSubSystem(name);
}

std::vector<std::string> CachingFileSystemWrapper::ListSubSystems() {
	return underlying_file_system.ListSubSystems();
}

bool CachingFileSystemWrapper::CanHandleFile(const std::string &fpath) {
	return underlying_file_system.CanHandleFile(fpath);
}

//===----------------------------------------------------------------------===//
// File Handle Operations
//===----------------------------------------------------------------------===//
void CachingFileSystemWrapper::Seek(FileHandle &handle, idx_t location) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.Seek(handle, location);
	}

	caching_handle->Seek(location);
}

void CachingFileSystemWrapper::Reset(FileHandle &handle) {
	Seek(handle, 0);
}

idx_t CachingFileSystemWrapper::SeekPosition(FileHandle &handle) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.SeekPosition(handle);
	}

	return caching_handle->SeekPosition();
}

bool CachingFileSystemWrapper::IsManuallySet() {
	return underlying_file_system.IsManuallySet();
}

bool CachingFileSystemWrapper::CanSeek() {
	return underlying_file_system.CanSeek();
}

bool CachingFileSystemWrapper::OnDiskFile(FileHandle &handle) {
	auto *caching_handle = GetCachingHandleIfPossible(handle);
	if (!caching_handle) {
		return underlying_file_system.OnDiskFile(handle);
	}

	return caching_handle->OnDiskFile();
}

//===----------------------------------------------------------------------===//
// Other Operations
//===----------------------------------------------------------------------===//
std::unique_ptr<FileHandle> CachingFileSystemWrapper::OpenCompressedFile(QueryContext context, std::unique_ptr<FileHandle> handle,
                                                                    bool write) {
	return underlying_file_system.OpenCompressedFile(context, std::move(handle), write);
}

optional_ptr<CompressedFileSystem>
CachingFileSystemWrapper::GetCompressedFileSystem(const FileCompressionType &compression, const std::string &path) {
	return underlying_file_system.GetCompressedFileSystem(compression, path);
}

void CachingFileSystemWrapper::SetDisabledFileSystems(const std::vector<std::string> &names) {
	underlying_file_system.SetDisabledFileSystems(names);
}

bool CachingFileSystemWrapper::SubSystemIsDisabled(const std::string &name) {
	return underlying_file_system.SubSystemIsDisabled(name);
}

bool CachingFileSystemWrapper::IsDisabledForPath(const std::string &path) {
	return underlying_file_system.IsDisabledForPath(path);
}

} // namespace duckdb
