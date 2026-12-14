#include "iresearch/common/virtual_file_system.hpp"

#include "iresearch/common/compressed_file_system.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/file_name_extensions.hpp"
#include "iresearch/common/memory_mapped_file.hpp"
#include "iresearch/common/gzip_file_system.hpp"
#include "iresearch/common/pipe_file_system.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/main/database.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

namespace duckdb {

VirtualFileSystem::VirtualFileSystem() : VirtualFileSystem(FileSystem::CreateLocal()) {
}

VirtualFileSystem::VirtualFileSystem(std::unique_ptr<FileSystem> &&inner) {
	default_file_system.name = inner->GetName();
	default_file_system.file_system = inner.get();
	default_file_system.owner = std::move(inner);
	VirtualFileSystem::RegisterCompressionFilesystem(std::make_unique<GZipFileSystem>());
}

VirtualFileSystem::~VirtualFileSystem() {
}

std::unique_ptr<MemoryMappedFile> VirtualFileSystem::MemoryMapFile(const OpenFileInfo &path, FileOpenFlags flags,
                                                              const MMapOptions &options,
                                                              optional_ptr<FileOpener> opener) {
	return FindFileSystem(path.path).MemoryMapFile(path, flags, options, opener);
}

std::shared_ptr<InputFile> VirtualFileSystem::OpenBlockFile(const std::string &path) {
	return FindFileSystem(path).OpenBlockFile(path);
}

std::unique_ptr<FileWriter> VirtualFileSystem::OpenFileWriter(const std::string &path, optional_ptr<FileOpener> opener) {
	return FindFileSystem(path).OpenFileWriter(path, opener);
}

void VirtualFileSystem::Compact(const std::vector<std::string> &paths) {
	D_ASSERT(!paths.empty());
	FindFileSystem(paths[0]).Compact(paths);
}

FileSystem &VirtualFileSystem::GetDefaultFileSystem() {
	auto &fs = *default_file_system.file_system.load();
	if (default_file_system.disabled) {
		throw PermissionException("File system %s has been disabled by configuration", fs.GetName());
	}
	return fs;
}

optional_ptr<CompressedFileSystem> VirtualFileSystem::FindCompressionFileSystem(const FileCompressionType &compression,
                                                                                const std::string &filepath,
                                                                                bool temporary_output) {
	const idx_t count = compression_system_count;
	auto resolved = compression;
	// For auto-detection, check whether any registered compression filesystem can handle this file.
	if (resolved.IsAutoDetect()) {
		auto lower_path = absl::AsciiStrToLower(FilePathWithoutQuery(filepath));
		if (temporary_output && absl::EndsWith(lower_path, ".tmp")) {
			// strip .tmp
			lower_path = lower_path.substr(0, lower_path.length() - 4);
		}
		for (idx_t i = 0; i < count; i++) {
			auto file_system = compression_systems[i].file_system.load();
			if (file_system && file_system->CanHandleFile(lower_path)) {
				return file_system;
			}
		}
		if (!IsFileCompressed(lower_path, FileCompressionType::ZSTD)) {
			// no applicable compression filesystem was found - consider the file uncompressed
			return nullptr;
		}
		// the file looks zstd-compressed but zstd is not registered - fall through to raise an error below
		resolved = FileCompressionType::ZSTD;
	}
	if (resolved.IsUncompressed()) {
		return nullptr;
	}

	// An explicit compression type was requested - look it up in the registry.
	for (idx_t i = 0; i < count; i++) {
		auto &compression_system = compression_systems[i];
		auto file_system = compression_system.file_system.load();
		if (file_system && compression_system.compression == resolved.ToString()) {
			return file_system;
		}
	}
	// zstd support is provided by the parquet extension - hint at loading it
	std::string hint;
	if (resolved == FileCompressionType::ZSTD) {
		hint = "\nConsider explicitly \"INSTALL parquet; LOAD parquet;\" to support this compression scheme";
	}
	throw NotImplementedException(
	    "Attempting to open a compressed file, but the compression type is not supported (compression type \"%s\")%s",
	    resolved.ToString(), hint);
}

std::unique_ptr<FileHandle> VirtualFileSystem::OpenFileExtended(const OpenFileInfo &file, FileOpenFlags flags,
                                                           optional_ptr<FileOpener> opener) {
	auto compression = flags.Compression();
	// open the base file handle in UNCOMPRESSED mode
	flags.SetCompression(FileCompressionType::UNCOMPRESSED);

	auto &internal_filesystem = FindFileSystem(file.path);

	// File handle gets created.
	std::unique_ptr<FileHandle> file_handle = nullptr;

	// Handle caching logic.
	if (flags.GetCachingMode() != CachingMode::NO_CACHING) {
		auto caching_filesystem =
		    std::make_shared<CachingFileSystemWrapper>(internal_filesystem, opener, flags.GetCachingMode());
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
		const auto context = !flags.MultiClientAccess() ? FileOpener::TryGetClientContext(opener) : QueryContext();
		if (file_handle->GetType() == FileType::FILE_TYPE_FIFO) {
			file_handle = PipeFileSystem::OpenPipe(context, std::move(file_handle));
		}
		if (!flags.OpenForWriting() && compression.IsAutoDetect()) {
			const bool anonymous = file.path == "/dev/stdin";
			auto candidate = ParseFileNameExtensions(file.path).compression;
			if (anonymous || candidate.IsCompressed()) {
				char prefix[4];
				idx_t size = 0;
				do {
					auto read = file_handle->Read(context, prefix + size, sizeof(prefix) - size);
					size += NumericCast<idx_t>(read);
					compression = DetectFileCompression(std::string_view(prefix, size), !read);
				} while (compression.IsAutoDetect());
				std::string_view bytes(prefix, size);
				if (!anonymous && compression != candidate) {
					compression = FileCompressionType::UNCOMPRESSED;
				}
				if (file_handle->CanSeek()) {
					file_handle->Seek(0);
				} else if (size) {
					file_handle = PipeFileSystem::OpenPipe(context, std::move(file_handle), std::string(bytes));
				}
			}
		}
		auto compression_filesystem = FindCompressionFileSystem(compression, file.path, flags.OpenForWriting());
		if (compression_filesystem) {
			file_handle =
			    compression_filesystem->OpenCompressedFile(context, std::move(file_handle), flags.OpenForWriting());
		}
	} catch (...) {
		auto error = std::current_exception();
		if (flags.OpenForWriting() && file_handle) {
			try {
				file_handle->AbortWrite();
			} catch (...) { // NOLINT
			}
		}
		std::rethrow_exception(error);
	}
	return file_handle;
}

void VirtualFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	handle.file_system.Read(handle, buffer, nr_bytes, location);
}

void VirtualFileSystem::ReadScattered(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location) {
	handle.file_system.ReadScattered(handle, targets, location);
}

void VirtualFileSystem::ReadStreamed(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
                                     FileReadProgress &progress) {
	handle.file_system.ReadStreamed(handle, targets, location, progress);
}

void VirtualFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	handle.file_system.Write(handle, buffer, nr_bytes, location);
}

int64_t VirtualFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	return handle.file_system.Read(handle, buffer, nr_bytes);
}

int64_t VirtualFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	return handle.file_system.Write(handle, buffer, nr_bytes);
}

int64_t VirtualFileSystem::GetFileSize(FileHandle &handle) {
	return handle.file_system.GetFileSize(handle);
}
timestamp_t VirtualFileSystem::GetLastModifiedTime(FileHandle &handle) {
	return handle.file_system.GetLastModifiedTime(handle);
}
std::string VirtualFileSystem::GetVersionTag(FileHandle &handle) {
	return handle.file_system.GetVersionTag(handle);
}
FileType VirtualFileSystem::GetFileType(FileHandle &handle) {
	return handle.file_system.GetFileType(handle);
}
FileMetadata VirtualFileSystem::Stats(FileHandle &handle) {
	return handle.file_system.Stats(handle);
}

std::optional<FileMetadata> VirtualFileSystem::GetStatsIfExists(const OpenFileInfo &file, optional_ptr<FileOpener> opener) {
	return FindFileSystem(file.path).GetStatsIfExists(file, opener);
}

void VirtualFileSystem::Truncate(FileHandle &handle, int64_t new_size) {
	handle.file_system.Truncate(handle, new_size);
}

void VirtualFileSystem::FileSync(FileHandle &handle) {
	handle.file_system.FileSync(handle);
}

void VirtualFileSystem::HintWriteback(FileHandle &handle, idx_t location, idx_t nr_bytes) {
	handle.file_system.HintWriteback(handle, location, nr_bytes);
}

void VirtualFileSystem::SyncDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	FindFileSystem(directory).SyncDirectory(directory, opener);
}

void VirtualFileSystem::SyncFiles(const std::vector<std::string> &paths, optional_ptr<FileOpener> opener) {
	using Batch = std::pair<std::reference_wrapper<FileSystem>, std::vector<std::string>>;
	std::vector<Batch> batches;
	for (auto &path : paths) {
		auto &fs = FindFileSystem(path);
		auto batch =
		    absl::c_find_if(batches, [&](const Batch &entry) { return RefersToSameObject(entry.first.get(), fs); });
		if (batch == batches.end()) {
			batch = batches.emplace(batches.end(), fs, std::vector<std::string>());
		}
		batch->second.push_back(path);
	}
	for (auto &batch : batches) {
		batch.first.get().SyncFiles(batch.second, opener);
	}
}

// need to look up correct fs for this
FileExistence VirtualFileSystem::TryDirectoryExists(const std::string &directory, optional_ptr<FileOpener> opener,
                                                    optional_ptr<ErrorData> error) {
	try {
		return FindFileSystem(directory).TryDirectoryExists(directory, opener, error);
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}
void VirtualFileSystem::CreateDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	CreateDirectoryExtended(directory, {CreateDirectoryMode::SINGLE}, opener);
}

bool VirtualFileSystem::CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &options,
                                                optional_ptr<FileOpener> opener) {
	return FindFileSystem(directory).CreateDirectoryExtended(directory, options, opener);
}

void VirtualFileSystem::CreateDirectoriesRecursive(const std::string &path, optional_ptr<FileOpener> opener) {
	CreateDirectoryExtended(path, {CreateDirectoryMode::RECURSIVE}, opener);
}

void VirtualFileSystem::RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	RemoveDirectoryExtended(directory, {RemoveDirectoryMode::RECURSIVE}, opener);
}

bool VirtualFileSystem::RemoveDirectoryExtended(const std::string &directory, const RemoveDirectoryOptions &options,
                                                optional_ptr<FileOpener> opener) {
	return FindFileSystem(directory).RemoveDirectoryExtended(directory, options, opener);
}

bool VirtualFileSystem::ListFilesExtended(const std::string &directory,
                                          const std::function<void(OpenFileInfo &info)> &callback,
                                          optional_ptr<FileOpener> opener, const ListFilesOptions &options) {
	return FindFileSystem(directory).ListFiles(directory, callback, opener, options);
}

void VirtualFileSystem::MoveFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) {
	FindFileSystem(source).MoveFile(source, target, opener);
}

void VirtualFileSystem::CopyFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) {
	FindFileSystem(source).CopyFile(source, target, opener);
}

FileExistence VirtualFileSystem::TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener,
                                               optional_ptr<ErrorData> error) {
	try {
		return FindFileSystem(filename).TryFileExists(filename, opener, error);
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

bool VirtualFileSystem::IsPipe(const std::string &filename, optional_ptr<FileOpener> opener) {
	return FindFileSystem(filename).IsPipe(filename, opener);
}

void VirtualFileSystem::RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	FindFileSystem(filename).RemoveFile(filename, opener);
}

bool VirtualFileSystem::TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	return FindFileSystem(filename).TryRemoveFile(filename, opener);
}

void VirtualFileSystem::RemoveFiles(const std::vector<std::string> &filenames, optional_ptr<FileOpener> opener) {
	reference_map_t<FileSystem, std::vector<std::string>> files_by_fs;
	for (const auto &filename : filenames) {
		auto &fs = FindFileSystem(filename);
		files_by_fs[fs].push_back(filename);
	}
	for (auto &entry : files_by_fs) {
		entry.first.get().RemoveFiles(entry.second, opener);
	}
}

std::string VirtualFileSystem::PathSeparator(const std::string &path) {
	return FindFileSystem(path).PathSeparator(path);
}

std::string VirtualFileSystem::CanonicalizePath(const std::string &path_p, optional_ptr<FileOpener> opener) {
	return FindFileSystem(path_p).CanonicalizePath(path_p, opener);
}

std::unique_ptr<MultiFileList> VirtualFileSystem::GlobFilesExtended(const std::string &path, const FileGlobInput &input,
                                                               optional_ptr<FileOpener> opener) {
	return FindFileSystem(path).Glob(path, input, opener);
}

void VirtualFileSystem::RegisterSubSystem(std::unique_ptr<FileSystem> fs) {
	absl::MutexLock guard(registry_lock);
	auto name = fs->GetName();
	if (FindRegistered(name)) {
		throw InvalidInputException("Filesystem with name %s has already been registered, cannot re-register!", name);
	}
	const idx_t count = sub_system_count;
	if (count == MAX_SUB_SYSTEMS) {
		throw InvalidInputException("Filesystem %s cannot be registered: at most %d filesystems can be registered",
		                            name, MAX_SUB_SYSTEMS);
	}
	auto &sub_system = sub_systems[count];
	sub_system.disabled = disabled_file_systems.contains(name);
	sub_system.name = std::move(name);
	sub_system.file_system = fs.get();
	sub_system.owner = std::move(fs);
	sub_system_count = count + 1;
}

optional_ptr<CompressedFileSystem> VirtualFileSystem::GetCompressedFileSystem(const FileCompressionType &compression,
                                                                              const std::string &path) {
	return FindCompressionFileSystem(compression, path);
}

void VirtualFileSystem::RegisterCompressionFilesystem(std::unique_ptr<CompressedFileSystem> fs) {
	absl::MutexLock guard(registry_lock);
	auto compression = fs->GetCompressionType().ToString();
	const idx_t count = compression_system_count;
	if (count == MAX_COMPRESSION_SYSTEMS) {
		throw InvalidInputException(
		    "Compression filesystem %s cannot be registered: at most %d compression filesystems can be registered",
		    compression, MAX_COMPRESSION_SYSTEMS);
	}
	auto &compression_system = compression_systems[count];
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

optional_ptr<VirtualFileSystem::SubSystem> VirtualFileSystem::FindRegistered(const std::string &name) {
	const idx_t count = sub_system_count;
	for (idx_t i = 0; i < count; i++) {
		auto &sub_system = sub_systems[i];
		if (sub_system.file_system.load() && sub_system.name == name) {
			return sub_system;
		}
	}
	return nullptr;
}

optional_ptr<VirtualFileSystem::SubSystem> VirtualFileSystem::FindRemovable(const std::string &name) {
	if (disabled_file_systems.contains(name)) {
		return nullptr;
	}
	return FindRegistered(name);
}

void VirtualFileSystem::UnregisterSubSystem(const std::string &name) {
	absl::MutexLock guard(registry_lock);
	auto sub_system = FindRemovable(name);
	if (sub_system) {
		sub_system->file_system = nullptr;
	}
}

std::unique_ptr<FileSystem> VirtualFileSystem::ExtractSubSystem(const std::string &name) {
	absl::MutexLock guard(registry_lock);
	auto sub_system = FindRemovable(name);
	if (!sub_system) {
		return nullptr;
	}
	sub_system->file_system = nullptr;
	return std::move(sub_system->owner);
}

void VirtualFileSystem::SetDisabledFileSystems(const std::vector<std::string> &names) {
	absl::MutexLock guard(registry_lock);
	irs::containers::NodeHashSet<std::string> new_disabled_file_systems;
	for (auto &name : names) {
		if (name.empty()) {
			continue;
		}
		if (!new_disabled_file_systems.insert(name).second) {
			throw InvalidInputException("Duplicate disabled file system \"%s\"", name);
		}
	}
	for (auto &disabled_fs : disabled_file_systems) {
		if (!new_disabled_file_systems.contains(disabled_fs)) {
			throw InvalidInputException("File system \"%s\" has been disabled previously, it cannot be re-enabled",
			                            disabled_fs);
		}
	}
	disabled_file_systems = std::move(new_disabled_file_systems);
	default_file_system.disabled = disabled_file_systems.contains(default_file_system.name);
	const idx_t count = sub_system_count;
	for (idx_t i = 0; i < count; i++) {
		auto &sub_system = sub_systems[i];
		sub_system.disabled = disabled_file_systems.contains(sub_system.name);
	}
	any_disabled = !disabled_file_systems.empty();
}

std::vector<std::string> VirtualFileSystem::ListSubSystems() {
	std::vector<std::string> names;
	const idx_t count = sub_system_count;
	for (idx_t i = 0; i < count; i++) {
		auto &sub_system = sub_systems[i];
		if (sub_system.file_system.load()) {
			names.push_back(sub_system.name);
		}
	}
	return names;
}

std::string VirtualFileSystem::GetName() const {
	return "VirtualFileSystem";
}

bool VirtualFileSystem::SubSystemIsDisabled(const std::string &name) {
	if (!any_disabled) {
		return false;
	}
	if (name == default_file_system.name) {
		return default_file_system.disabled;
	}
	auto sub_system = FindRegistered(name);
	if (sub_system) {
		return sub_system->disabled;
	}
	absl::MutexLock guard(registry_lock);
	return disabled_file_systems.contains(name);
}

bool VirtualFileSystem::IsDisabledForPath(const std::string &path) {
	if (!any_disabled) {
		return false;
	}
	return FindSubSystem(path).sub_system.get().disabled;
}

FileSystem &VirtualFileSystem::FindFileSystem(const std::string &path) {
	auto match = FindSubSystem(path);
	auto &fs = match.file_system.get();
	if (match.sub_system.get().disabled) {
		throw PermissionException("File system %s has been disabled by configuration", fs.GetName());
	}
	return fs;
}

VirtualFileSystem::SubSystemMatch VirtualFileSystem::FindSubSystem(const std::string &path) {
	SubSystemMatch match {default_file_system, *default_file_system.file_system.load()};
	const idx_t count = sub_system_count;
	for (idx_t i = 0; i < count; i++) {
		auto &sub_system = sub_systems[i];
		auto fs = sub_system.file_system.load();
		if (!fs || !fs->CanHandleFile(path)) {
			continue;
		}
		match = {sub_system, *fs};
		if (fs->IsManuallySet()) {
			break;
		}
	}
	return match;
}

} // namespace duckdb
