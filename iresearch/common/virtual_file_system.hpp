//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/virtual_file_system.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <array>
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/file_system.hpp"
#include <map>
#include "iresearch/utils/containers/node_hash_set.hpp"
#include <absl/synchronization/mutex.h>

namespace duckdb {

// bunch of wrappers to allow registering protocol handlers
class VirtualFileSystem : public FileSystem {
public:
	static constexpr idx_t MAX_SUB_SYSTEMS = 64;
	static constexpr idx_t MAX_COMPRESSION_SYSTEMS = 16;

	VirtualFileSystem();
	explicit VirtualFileSystem(std::unique_ptr<FileSystem> &&inner_file_system);
	~VirtualFileSystem() override;

	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void ReadScattered(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location) override;
	void ReadStreamed(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
	                  FileReadProgress &progress) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;

	std::unique_ptr<MemoryMappedFile> MemoryMapFile(const OpenFileInfo &path, FileOpenFlags flags,
	                                           const MMapOptions &options,
	                                           optional_ptr<FileOpener> opener = nullptr) override;
	std::shared_ptr<InputFile> OpenBlockFile(const std::string &path,
	                                    optional_ptr<const WrittenFile> written = nullptr) override;
	std::unique_ptr<FileWriter> OpenFileWriter(const std::string &path, optional_ptr<FileOpener> opener = nullptr) override;
	void Compact(const std::vector<std::string> &paths) override;

	int64_t GetFileSize(FileHandle &handle) override;
	timestamp_t GetLastModifiedTime(FileHandle &handle) override;
	std::string GetVersionTag(FileHandle &handle) override;
	FileType GetFileType(FileHandle &handle) override;
	FileMetadata Stats(FileHandle &handle) override;
	std::optional<FileMetadata> GetStatsIfExists(const OpenFileInfo &file,
	                                        optional_ptr<FileOpener> opener = nullptr) override;

	void Truncate(FileHandle &handle, int64_t new_size) override;

	void FileSync(FileHandle &handle) override;
	void HintWriteback(FileHandle &handle, idx_t location, idx_t nr_bytes) override;
	void SyncDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	void SyncFiles(const std::vector<std::string> &paths, optional_ptr<FileOpener> opener = nullptr) override;

	// need to look up correct fs for this
	FileExistence TryDirectoryExists(const std::string &directory, optional_ptr<FileOpener> opener,
	                                 optional_ptr<ErrorData> error) override;
	void CreateDirectory(const std::string &directory, optional_ptr<FileOpener> opener) override;
	bool CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener = nullptr) override;
	void CreateDirectoriesRecursive(const std::string &path, optional_ptr<FileOpener> opener = nullptr) override;

	void RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener) override;
	bool RemoveDirectoryExtended(const std::string &directory, const RemoveDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener = nullptr) override;

	void MoveFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) override;
	void CopyFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) override;

	FileExistence TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener,
	                            optional_ptr<ErrorData> error) override;

	bool IsPipe(const std::string &filename, optional_ptr<FileOpener> opener) override;
	void RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) override;
	bool TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) override;
	void RemoveFiles(const std::vector<std::string> &filenames, optional_ptr<FileOpener> opener) override;

	void RegisterSubSystem(std::unique_ptr<FileSystem> fs) override;
	void RegisterCompressionFilesystem(std::unique_ptr<CompressedFileSystem> fs) override;
	optional_ptr<CompressedFileSystem> GetCompressedFileSystem(const FileCompressionType &compression,
	                                                           const std::string &path) override;
	void UnregisterSubSystem(const std::string &name) override;
	std::unique_ptr<FileSystem> ExtractSubSystem(const std::string &name) override;

	std::vector<std::string> ListSubSystems() override;

	FileSystem &GetDefaultFileSystem();

	std::string GetName() const override;

	void SetDisabledFileSystems(const std::vector<std::string> &names) override;
	bool SubSystemIsDisabled(const std::string &name) override;
	bool IsDisabledForPath(const std::string &path) override;

	std::string PathSeparator(const std::string &path) override;

	std::string CanonicalizePath(const std::string &path_p, optional_ptr<FileOpener> opener) override;

protected:
	std::unique_ptr<FileHandle> OpenFileExtended(const OpenFileInfo &file, FileOpenFlags flags,
	                                        optional_ptr<FileOpener> opener) override;
	bool SupportsOpenFileExtended() const override {
		return true;
	}

	bool ListFilesExtended(const std::string &directory, const std::function<void(OpenFileInfo &info)> &callback,
	                       optional_ptr<FileOpener> opener, const ListFilesOptions &options) override;

	bool SupportsListFilesExtended() const override {
		return true;
	}

	std::unique_ptr<MultiFileList> GlobFilesExtended(const std::string &path, const FileGlobInput &input,
	                                            optional_ptr<FileOpener> opener) override;
	bool SupportsGlobExtended() const override {
		return true;
	}

private:
	struct SubSystem {
		std::atomic<FileSystem *> file_system {nullptr};
		std::atomic<bool> disabled {false};
		std::string name;
		std::unique_ptr<FileSystem> owner;
	};

	struct CompressionSystem {
		std::atomic<CompressedFileSystem *> file_system {nullptr};
		std::string compression;
		std::unique_ptr<CompressedFileSystem> owner;
	};

	struct SubSystemMatch {
		std::reference_wrapper<SubSystem> sub_system;
		std::reference_wrapper<FileSystem> file_system;
	};

	FileSystem &FindFileSystem(const std::string &path);
	SubSystemMatch FindSubSystem(const std::string &path);
	optional_ptr<SubSystem> FindRegistered(const std::string &name);
	optional_ptr<SubSystem> FindRemovable(const std::string &name) ABSL_EXCLUSIVE_LOCKS_REQUIRED(registry_lock);
	// Return nullptr if compression is not involved, throw exception if compression is requested but no usable
	// filesystem gets registered.
	optional_ptr<CompressedFileSystem> FindCompressionFileSystem(const FileCompressionType &compression,
	                                                             const std::string &path, bool temporary_output = true);

private:
	absl::Mutex registry_lock;
	irs::containers::NodeHashSet<std::string> disabled_file_systems ABSL_GUARDED_BY(registry_lock);
	std::atomic<bool> any_disabled {false};
	SubSystem default_file_system;
	std::array<SubSystem, MAX_SUB_SYSTEMS> sub_systems;
	std::atomic<idx_t> sub_system_count {0};
	std::array<CompressionSystem, MAX_COMPRESSION_SYSTEMS> compression_systems;
	std::atomic<idx_t> compression_system_count {0};
};

} // namespace duckdb
