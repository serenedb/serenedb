//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/file_system.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/enums/file_glob_options.hpp"
#include "iresearch/common/enums/file_write_mode.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/file_buffer.hpp"
#include "iresearch/common/file_open_flags.hpp"
#include "iresearch/common/memory_mapped_file.hpp"
#include "iresearch/common/open_file_info.hpp"
#include <optional>
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include <string>
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/path.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include <vector>

#include <functional>
#include <span>

#undef CreateDirectory
#undef MoveFile
#undef RemoveDirectory

namespace duckdb {

class AttachedDatabase;
class DatabaseInstance;
class FileOpener;
class FileSystem;
class Logger;
class ClientContext;
class CompressedFileSystem;
class QueryContext;
class InputFile;
class MultiFileList;

enum class CreateDirectoryMode : uint8_t {
	//! Create the target directory only; its parent directory must already exist.
	SINGLE,
	//! Create the target directory and any missing parent directories.
	RECURSIVE
};

enum class RemoveDirectoryMode : uint8_t {
	//! Remove the target only; return false if it is missing or non-empty and never remove its contents.
	SINGLE,
	//! Remove the target directory and all files and directories contained in it.
	RECURSIVE
};

struct CreateDirectoryOptions {
	CreateDirectoryMode mode = CreateDirectoryMode::SINGLE;
	bool sync = false;
	bool owner_only = false;
};

struct RemoveDirectoryOptions {
	RemoveDirectoryMode mode = RemoveDirectoryMode::SINGLE;
	//! Fails with the reason when something of the directory cannot be removed, instead of leaving it; a directory
	//! that does not exist is still no failure
	bool strict = false;
};

struct ListFilesOptions {
	bool recursive = false;
	//! Fails with the reason when a directory cannot be read or one of its entries cannot be examined, instead of
	//! listing less; a directory that does not exist still lists nothing
	bool strict = false;
};

enum class FileType {
	//! Regular file
	FILE_TYPE_REGULAR,
	//! Directory
	FILE_TYPE_DIR,
	//! FIFO named pipe
	FILE_TYPE_FIFO,
	//! Socket
	FILE_TYPE_SOCKET,
	//! Symbolic link
	FILE_TYPE_LINK,
	//! Block device
	FILE_TYPE_BLOCKDEV,
	//! Character device
	FILE_TYPE_CHARDEV,
	//! Unknown or invalid file handle
	FILE_TYPE_INVALID,
};

enum class FileSyncParallelism : uint8_t { SERIAL, PARALLEL };

enum class FileExistence : uint8_t { EXISTS, MISSING, FORBIDDEN, UNKNOWN };

struct FileMetadata {
	int64_t file_size = -1;
	timestamp_t last_modification_time = timestamp_t::ninfinity();
	FileType file_type = FileType::FILE_TYPE_INVALID;
	optional_idx device_id;
	optional_idx file_id;
	//! Optional: tag that uniquely identifies the version of the file (e.g., HTTP ETag).
	//! Empty if the storage backend does not provide one.
	std::string version_tag;
	//! Time until which (inclusive) cached data may be served without revalidation.
	//! Unset means the backend provides no freshness information; infinities mean always valid/invalid.
	std::optional<timestamp_t> cache_valid_until;

	// A key-value pair of the extended file metadata, which could store any attributes.
	irs::containers::NodeHashMap<std::string, Value> extended_file_info;
};

//! What the writer of a file knows of it once it is closed: a reader told this opens the file without asking its
//! filesystem for it
struct WrittenFile {
	idx_t size = 0;
	std::string_view version_tag;
	//! The version was read back from a record of the write instead of being told by the file's filesystem: the file
	//! may have been stored again since, with the same bytes, so the first read of it is what confirms the tag
	bool recorded = false;
};

//! Bytes after the end of a file written from start to end, which its writer fills in place
struct FileWriteWindow {
	data_ptr_t data = nullptr;
	idx_t size = 0;
};

//! Writes a new file from start to end in place: the bytes of the file are written straight into the windows it
//! gives. A writer destroyed before it closes aborts
class FileWriter {
public:
	DUCKDB_API virtual ~FileWriter();

	//! The memory the next bytes of the file go to, at least one byte
	DUCKDB_API virtual FileWriteWindow Window() = 0;
	//! Appends the first [nr_bytes] bytes of the last window, whose CRC32C is [crc32c], to the file
	DUCKDB_API virtual void Commit(idx_t nr_bytes, uint32_t crc32c) = 0;
	//! Appends [nr_bytes] bytes of the caller's, after a commit, when the writer takes them that way at least as
	//! cheaply as through its windows. Returns false, having written nothing, when they have to go through a window
	DUCKDB_API virtual bool Append(const_data_ptr_t data, idx_t nr_bytes) = 0;
	//! Finishes the file at the bytes committed. Returns the version tag its filesystem gave the file, empty when it
	//! gave none
	DUCKDB_API virtual std::string Close() = 0;
	//! Drops the file and the bytes committed
	DUCKDB_API virtual void Abort() noexcept = 0;
};

class FileWriteHold {
public:
	DUCKDB_API virtual ~FileWriteHold();
};

//! A buffer one piece of a scattered read fills, or the bytes it skips when it has no data
struct FileReadTarget {
	data_ptr_t data = nullptr;
	idx_t size = 0;

	//! The bytes a scattered read into [targets] reads
	static idx_t TotalSize(std::span<const FileReadTarget> targets) {
		idx_t size = 0;
		for (auto &target : targets) {
			size += target.size;
		}
		return size;
	}
};

//! Told, while a scattered read goes on, how many of its targets hold their bytes for good: a reader of the first
//! bytes of a long read does not wait for its last ones
class FileReadProgress {
public:
	virtual ~FileReadProgress() = default;
	//! The first [count] targets are filled
	virtual void Filled(idx_t count) = 0;
};

class FileReadTargetWriter {
public:
	explicit FileReadTargetWriter(std::span<const FileReadTarget> targets_p,
	                              optional_ptr<FileReadProgress> progress_p = nullptr)
	    : targets(targets_p), capacity(FileReadTarget::TotalSize(targets_p)), progress(progress_p) {
	}

	idx_t Capacity() const {
		return capacity;
	}
	idx_t Written() const {
		return written;
	}

	bool Write(const_data_ptr_t data, idx_t size) {
		if (size > capacity - written) {
			return false;
		}
		written += size;
		while (size > 0) {
			auto &target = targets[index];
			const auto chunk = std::min(size, target.size - offset);
			if (target.data && index >= told) {
				memcpy(target.data + offset, data, chunk);
			}
			data += chunk;
			size -= chunk;
			offset += chunk;
			if (offset == target.size) {
				index++;
				offset = 0;
				if (publishing && index > told) {
					told = index;
					progress->Filled(index);
				}
			}
		}
		return true;
	}

	//! The bytes written from here on are final: the progress is told of every target they fill
	void Publish() {
		publishing = bool(progress);
	}

	//! Starts over, unpublished. The targets the progress was told of keep their bytes: they may be read already
	void Reset() {
		index = 0;
		offset = 0;
		written = 0;
		publishing = false;
	}

private:
	std::span<const FileReadTarget> targets;
	idx_t capacity;
	optional_ptr<FileReadProgress> progress;
	idx_t index = 0;
	idx_t offset = 0;
	idx_t written = 0;
	//! The targets the progress was told of
	idx_t told = 0;
	bool publishing = false;
};

//! Measured network throughput for a (remote) file handle. Used to size prefetch coalescing gaps.
struct NetworkThroughputEstimate {
	//! Round-trip latency + request setup, in seconds
	double latency_seconds = 0;
	//! Single-stream throughput, in bytes per second
	double bandwidth_bytes_per_s = 0;
};

struct FileHandle {
public:
	DUCKDB_API FileHandle(FileSystem &file_system, std::string path, FileOpenFlags flags);
	FileHandle(const FileHandle &) = delete;
	DUCKDB_API virtual ~FileHandle();

	// Read at [nr_bytes] bytes into [buffer], and return the bytes actually read.
	// File offset will be changed, which advances for number of bytes read.
	DUCKDB_API int64_t Read(void *buffer, idx_t nr_bytes);
	DUCKDB_API int64_t Read(QueryContext context, void *buffer, idx_t nr_bytes);
	DUCKDB_API int64_t Write(void *buffer, idx_t nr_bytes);
	DUCKDB_API int64_t Write(QueryContext context, void *buffer, idx_t nr_bytes);
	// Read at [nr_bytes] bytes into [buffer].
	// File offset will not be changed.
	DUCKDB_API void Read(void *buffer, idx_t nr_bytes, idx_t location);
	DUCKDB_API void Read(QueryContext context, void *buffer, idx_t nr_bytes, idx_t location);
	DUCKDB_API bool TryReadWithoutWaiting(QueryContext context, void *buffer, idx_t nr_bytes, idx_t location);
	DUCKDB_API void ReadInPlace(QueryContext context, idx_t nr_bytes, idx_t location);
	DUCKDB_API void Write(QueryContext context, void *buffer, idx_t nr_bytes, idx_t location);
	DUCKDB_API void Seek(idx_t location);
	DUCKDB_API void Reset();
	DUCKDB_API idx_t SeekPosition();
	DUCKDB_API void Sync();
	//! Starts writing back [location, location + nr_bytes), already written, so a later Sync waits less
	DUCKDB_API void HintWriteback(idx_t location, idx_t nr_bytes);
	DUCKDB_API void HintRead(idx_t location, idx_t nr_bytes);
	DUCKDB_API void Truncate(int64_t new_size);
	//! Abandon an incomplete write without publishing any buffered or staged data.
	DUCKDB_API void AbortWrite();
	DUCKDB_API std::string ReadLine();
	DUCKDB_API std::string ReadLine(QueryContext context);
	DUCKDB_API virtual idx_t GetProgress();
	DUCKDB_API virtual FileCompressionType GetFileCompressionType();

	DUCKDB_API virtual bool CanSeek();
	DUCKDB_API FileWriteMode GetWriteMode();
	DUCKDB_API bool WritesMayBlock();
	DUCKDB_API virtual bool IsPipe();
	DUCKDB_API bool OnDiskFile();
	//! Try to obtain a network throughput estimate (Local files return false).
	DUCKDB_API bool TryGetNetworkThroughput(NetworkThroughputEstimate &result);
	DUCKDB_API idx_t GetFileSize();
	DUCKDB_API FileType GetType();
	DUCKDB_API FileMetadata Stats();

	DUCKDB_API void TryAddLogger(FileOpener &opener);

	//! Closes the file handle.
	DUCKDB_API virtual void Close() = 0;

	std::string GetPath() const {
		return path;
	}

	FileOpenFlags GetFlags() const {
		return flags;
	}

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

public:
	FileSystem &file_system;
	std::string path;
	FileOpenFlags flags;

	std::shared_ptr<Logger> logger;
	//! Whether reads/writes through this handle are counted in the query's I/O metrics. Set to false for
	//! wrapper handles (e.g. compressed files) that delegate the real on-disk I/O to a child handle, so that
	//! the bytes are attributed to the child handle (the actual disk I/O) and not double-counted.
	bool track_io = true;
};

class FileSystem {
public:
	DUCKDB_API virtual ~FileSystem();

public:
	DUCKDB_API static FileSystem &GetFileSystem(ClientContext &context);
	DUCKDB_API static FileSystem &GetFileSystem(DatabaseInstance &db);
	DUCKDB_API static FileSystem &GetLocal(DatabaseInstance &db);

	DUCKDB_API virtual std::unique_ptr<FileHandle> OpenFile(const std::string &path, FileOpenFlags flags,
	                                                   optional_ptr<FileOpener> opener = nullptr);
	DUCKDB_API std::unique_ptr<FileHandle> OpenFile(const OpenFileInfo &path, const FileOpenFlags &flags,
	                                           optional_ptr<FileOpener> opener = nullptr);

	//! Open a memory-mapped view of [path]. Throws if not supported by this filesystem.
	DUCKDB_API virtual std::unique_ptr<MemoryMappedFile> MemoryMapFile(const OpenFileInfo &path, FileOpenFlags flags,
	                                                              const MMapOptions &options,
	                                                              optional_ptr<FileOpener> opener = nullptr);
	//! [path] as a file of cache blocks, which a reader pins, when this filesystem reads the file through the
	//! external file cache; null for a file it reads any other way, such as by mapping it. [written] is what the
	//! file's writer knew of it
	DUCKDB_API virtual std::shared_ptr<InputFile> OpenBlockFile(const std::string &path,
	                                                       optional_ptr<const WrittenFile> written = nullptr);
	//! Opens [path] to be read from memory: in cache blocks when this filesystem reads it through the external
	//! file cache, mapped otherwise, with [access] as the way the mapping is read
	DUCKDB_API std::shared_ptr<InputFile> OpenInputFile(const std::string &path,
	                                               MappedFileAccess access = MappedFileAccess::NORMAL,
	                                               optional_ptr<const WrittenFile> written = nullptr);
	//! A writer of a new file at [path], replacing any file there, that fills the file in place. A filesystem that
	//! reads [path] through the external file cache keeps the blocks written there for the file's readers
	DUCKDB_API virtual std::unique_ptr<FileWriter> OpenFileWriter(const std::string &path,
	                                                         optional_ptr<FileOpener> opener = nullptr);
	//! Copies each closed file at [paths] this filesystem keeps in cache blocks into one buffer-managed allocation,
	//! which spills only while nothing maps it; readers that pinned its blocks keep them until they close. Either all
	//! of these files are copied or, when one fails, none. Any other file stays as it is
	DUCKDB_API virtual void Compact(const std::vector<std::string> &paths);

	//! Read exactly nr_bytes from the specified location in the file. Fails if nr_bytes could not be read. This is
	//! equivalent to calling SetFilePointer(location) followed by calling Read().
	DUCKDB_API virtual void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location);
	DUCKDB_API virtual bool TryReadWithoutWaiting(FileHandle &handle, void *buffer, idx_t nr_bytes, idx_t location);
	DUCKDB_API virtual void ReadInPlace(FileHandle &handle, idx_t nr_bytes, idx_t location);
	//! Reads the consecutive bytes at [location] into [targets] in order, as one read, skipping the bytes of a target
	//! without data. Fails if they could not all be read.
	DUCKDB_API virtual void ReadScattered(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location);
	//! ReadScattered that tells [progress] of each target as it fills, when the file system reads the bytes in order
	//! from a response it has checked; one that cannot tells nothing
	DUCKDB_API virtual void ReadStreamed(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
	                                     FileReadProgress &progress);
	//! Write exactly nr_bytes to the specified location in the file. Fails if nr_bytes could not be written. This is
	//! equivalent to calling SetFilePointer(location) followed by calling Write().
	DUCKDB_API virtual void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location);
	DUCKDB_API virtual void WriteHeld(FileHandle &handle, data_ptr_t buffer, idx_t nr_bytes, idx_t location,
	                                  uint32_t crc32c, std::unique_ptr<FileWriteHold> hold);
	//! Read nr_bytes from the specified file into the buffer, moving the file pointer forward by nr_bytes. Returns the
	//! amount of bytes read.
	DUCKDB_API virtual int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes);
	//! Write nr_bytes from the buffer into the file, moving the file pointer forward by nr_bytes.
	DUCKDB_API virtual int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes);
	//! Excise a range of the file. The OS can drop pages from the page-cache, and the file-system is free to deallocate
	//! this range (sparse file support). Reads to the range will succeed but will return undefined data.
	DUCKDB_API virtual bool Trim(FileHandle &handle, idx_t offset_bytes, idx_t length_bytes);

	//! Returns the file size of a file handle, returns -1 on error
	DUCKDB_API virtual int64_t GetFileSize(FileHandle &handle);
	//! Returns the file last modified time of a file handle, returns timespec with zero on all attributes on error
	DUCKDB_API virtual timestamp_t GetLastModifiedTime(FileHandle &handle);
	//! Returns a tag that uniquely identifies the version of the file,
	//! used for checking cache invalidation for CachingFileSystem httpfs files
	DUCKDB_API virtual std::string GetVersionTag(FileHandle &handle);
	//! Returns the current cache freshness deadline, if provided by the file system
	DUCKDB_API virtual std::optional<timestamp_t> GetCacheValidUntil(FileHandle &handle);
	//! Returns the file type of the attached handle
	DUCKDB_API virtual FileType GetFileType(FileHandle &handle);
	//! Returns the file stats of the attached handle.
	DUCKDB_API virtual FileMetadata Stats(FileHandle &handle);
	//! Returns the stats of a file, or nullopt if the file does not exist.
	DUCKDB_API virtual std::optional<FileMetadata> GetStatsIfExists(const OpenFileInfo &file,
	                                                           optional_ptr<FileOpener> opener = nullptr);
	//! Truncate a file to a maximum size of new_size, new_size should be smaller than or equal to the current size of
	//! the file
	DUCKDB_API virtual void Truncate(FileHandle &handle, int64_t new_size);

	//! Check if a directory exists
	DUCKDB_API virtual FileExistence TryDirectoryExists(const std::string &directory,
	                                                    optional_ptr<FileOpener> opener = nullptr,
	                                                    optional_ptr<ErrorData> error = nullptr);
	DUCKDB_API bool DirectoryExists(const std::string &directory, optional_ptr<FileOpener> opener = nullptr);
	//! Create a directory if it does not exist
	DUCKDB_API virtual void CreateDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr);
	//! Create one directory or a directory tree. Returns whether this call is known to have created the target.
	DUCKDB_API virtual bool CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &options,
	                                                optional_ptr<FileOpener> opener = nullptr);
	//! Helper function that uses DirectoryExists and CreateDirectory to ensure all directories in path are created
	DUCKDB_API virtual void CreateDirectoriesRecursive(const std::string &path, optional_ptr<FileOpener> opener = nullptr);
	//! Recursively remove a directory and all files in it
	DUCKDB_API virtual void RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr);
	//! Remove an empty directory or a directory tree. Returns whether the target was removed.
	DUCKDB_API virtual bool RemoveDirectoryExtended(const std::string &directory, const RemoveDirectoryOptions &options,
	                                                optional_ptr<FileOpener> opener = nullptr);

	//! List files in a directory, invoking the callback method for each one with (filename, is_dir)
	DUCKDB_API virtual bool ListFiles(const std::string &directory,
	                                  const std::function<void(const std::string &, bool)> &callback,
	                                  FileOpener *opener = nullptr);
	DUCKDB_API bool ListFiles(const std::string &directory, const std::function<void(OpenFileInfo &info)> &callback,
	                          optional_ptr<FileOpener> opener = nullptr,
	                          const ListFilesOptions &options = ListFilesOptions());

	//! Move a file from source path to the target, as an atomic action
	DUCKDB_API virtual void MoveFile(const std::string &source, const std::string &target,
	                                 optional_ptr<FileOpener> opener = nullptr);
	DUCKDB_API virtual void CopyFile(const std::string &source, const std::string &target,
	                                 optional_ptr<FileOpener> opener = nullptr);
	//! Check if a file exists
	DUCKDB_API virtual FileExistence TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener = nullptr,
	                                               optional_ptr<ErrorData> error = nullptr);
	DUCKDB_API bool FileExists(const std::string &filename, optional_ptr<FileOpener> opener = nullptr);
	DUCKDB_API static FileExistence ClassifyExistenceFailure(const std::exception &ex, optional_ptr<ErrorData> error);
	//! Check if path is a pipe or character device
	DUCKDB_API virtual bool IsPipe(const std::string &filename, optional_ptr<FileOpener> opener = nullptr);
	//! Remove a file from disk
	DUCKDB_API virtual void RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener = nullptr);
	//! Remove a file from disk if it exists - if it does not exist, return false
	DUCKDB_API virtual bool TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener = nullptr);
	//! Remove multiple files from disk - does not error if any file does not exist. A file that cannot be removed
	//! does not keep the others: its failure is thrown once all were tried
	DUCKDB_API virtual void RemoveFiles(const std::vector<std::string> &filenames, optional_ptr<FileOpener> opener = nullptr);
	//! Sync a file handle to disk
	DUCKDB_API virtual void FileSync(FileHandle &handle);
	DUCKDB_API virtual FileSyncParallelism SyncParallelism(FileHandle &handle);
	//! Starts writing back [location, location + nr_bytes) of a file being written; does nothing by default
	DUCKDB_API virtual void HintWriteback(FileHandle &handle, idx_t location, idx_t nr_bytes);
	DUCKDB_API virtual void HintRead(FileHandle &handle, idx_t location, idx_t nr_bytes);
	//! Makes the names of the files created, moved or removed in [directory] durable; a filesystem without
	//! directory entries has nothing to sync
	DUCKDB_API virtual void SyncDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr);
	//! Makes the bytes of the closed files at [paths] durable. A local file system starts writing all of them back
	//! before it waits for any, so their blocks are allocated in one journal transaction
	DUCKDB_API virtual void SyncFiles(const std::vector<std::string> &paths, optional_ptr<FileOpener> opener = nullptr);
	//! Abandon an incomplete write represented by this file handle.
	DUCKDB_API virtual void AbortFileWrite(FileHandle &handle);
	//! Gets the working directory
	DUCKDB_API static std::string GetWorkingDirectory();
	//! Gets the users home directory
	DUCKDB_API static std::string GetHomeDirectory(optional_ptr<FileOpener> opener);
	//! Gets the users home directory
	DUCKDB_API virtual std::string GetHomeDirectory();
	//! Expands a given path, including e.g. expanding the home directory of the user
	DUCKDB_API static std::string ExpandPath(const std::string &path, optional_ptr<FileOpener> opener);
	//! Expands a given path, including e.g. expanding the home directory of the user
	DUCKDB_API virtual std::string ExpandPath(const std::string &path);
	//! Returns the system-available memory in bytes. Returns DConstants::INVALID_INDEX if the system function fails.
	DUCKDB_API static optional_idx GetAvailableMemory();
	//! Returns the space available on the disk. Returns DConstants::INVALID_INDEX if the information was not available.
	DUCKDB_API static optional_idx GetAvailableDiskSpace(const std::string &path);
	//! Path separator for path
	DUCKDB_API virtual std::string PathSeparator(const std::string &path);
	//! Checks if path is is an absolute path
	DUCKDB_API virtual bool IsPathAbsolute(const std::string &path);
	//! Join two paths together. A name joined onto a path that is normalized already is not parsed
	DUCKDB_API static std::string JoinPath(std::string_view a, std::string_view path);
	// Join N paths together
	template <typename... ARGS>
	static std::string JoinPath(std::string_view a, std::string_view b, ARGS... args) {
		return JoinPath(JoinPath(a, b), args...);
	}
	//! Convert separators in a path to the local separators (e.g. convert "/" into \\ on windows)
	DUCKDB_API std::string ConvertSeparators(const std::string &path);
	//! Extract the base name of a file (e.g. if the input is lib/example.dll the base name is 'example')
	DUCKDB_API std::string ExtractBaseName(const std::string &path);
	//! Extract the extension of a file (e.g. if the input is lib/example.dll the extension is 'dll')
	DUCKDB_API std::string ExtractExtension(const std::string &path);
	//! Extract the name of a file (e.g if the input is lib/example.dll the name is 'example.dll')
	DUCKDB_API std::string ExtractName(const std::string &path);

	//! Returns the value of an environment variable - or the empty string if it is not set
	DUCKDB_API static std::string GetEnvVariable(const std::string &name);

	//! Whether there is a glob in the string
	DUCKDB_API static bool HasGlob(const std::string &str);
	//! Runs a glob on the file system, returning a list of matching files
	DUCKDB_API virtual std::vector<OpenFileInfo> Glob(const std::string &path, FileOpener *opener = nullptr);
	DUCKDB_API std::unique_ptr<MultiFileList> Glob(const std::string &path, const FileGlobInput &input,
	                                          optional_ptr<FileOpener> opener);
	DUCKDB_API std::unique_ptr<MultiFileList> GlobFileList(const std::string &path,
	                                                  const FileGlobInput &input = FileGlobOptions::DISALLOW_EMPTY);
	DUCKDB_API std::vector<OpenFileInfo> GlobFiles(const std::string &pattern,
	                                          const FileGlobInput &input = FileGlobOptions::DISALLOW_EMPTY);

	//! registers a sub-file system to handle certain file name prefixes, e.g. http:// etc.
	DUCKDB_API virtual void RegisterSubSystem(std::unique_ptr<FileSystem> sub_fs);
	//! Register a compression filesystem (both built-in and provided by extensions), keyed by its compression type
	DUCKDB_API virtual void RegisterCompressionFilesystem(std::unique_ptr<CompressedFileSystem> fs);

	//! Unregister a sub-filesystem by name
	DUCKDB_API virtual void UnregisterSubSystem(const std::string &name);

	// !Extract a sub-filesystem by name, with ownership transferred, return nullptr if not registered or the subsystem
	// has been disabled.
	DUCKDB_API virtual std::unique_ptr<FileSystem> ExtractSubSystem(const std::string &name);

	//! List registered sub-filesystems, including builtin ones
	DUCKDB_API virtual std::vector<std::string> ListSubSystems();

	//! Whether or not a sub-system can handle a specific file path
	DUCKDB_API virtual bool CanHandleFile(const std::string &fpath);

	//! Set the file pointer of a file handle to a specified location. Reads and writes will happen from this location
	DUCKDB_API virtual void Seek(FileHandle &handle, idx_t location);
	//! Reset a file to the beginning (equivalent to Seek(handle, 0) for simple files)
	DUCKDB_API virtual void Reset(FileHandle &handle);
	DUCKDB_API virtual idx_t SeekPosition(FileHandle &handle);

	//! If FS was manually set by the user
	DUCKDB_API virtual bool IsManuallySet();
	//! Return the write ordering contract for this handle.
	DUCKDB_API virtual FileWriteMode GetWriteMode(FileHandle &handle);
	DUCKDB_API virtual bool WritesMayBlock(FileHandle &handle);
	//! Whether or not we can seek into the file
	DUCKDB_API virtual bool CanSeek();
	//! Whether or not the FS handles plain files on disk. This is relevant for certain optimizations, as random reads
	//! in a file on-disk are much cheaper than e.g. random reads in a file over the network
	DUCKDB_API virtual bool OnDiskFile(FileHandle &handle);
	//! Try to obtain a measured network throughput estimate. Default: not supported (returns false).
	//! Used for file systems
	DUCKDB_API virtual bool TryGetNetworkThroughput(FileHandle &handle, NetworkThroughputEstimate &result);

	DUCKDB_API virtual std::unique_ptr<FileHandle> OpenCompressedFile(QueryContext context, std::unique_ptr<FileHandle> handle,
	                                                             bool write);
	DUCKDB_API virtual optional_ptr<CompressedFileSystem>
	GetCompressedFileSystem(const FileCompressionType &compression, const std::string &path);

	//! Create a LocalFileSystem.
	DUCKDB_API static std::unique_ptr<FileSystem> CreateLocal();

	//! Whether this is a LocalFileSystem instance.
	DUCKDB_API virtual bool IsLocalFileSystem() const;

	//! Return the name of the filesystem. Used for forming diagnosis messages.
	DUCKDB_API virtual std::string GetName() const = 0;

	//! Whether or not a file is remote or local, based only on file path
	DUCKDB_API static bool IsRemoteFile(const std::string &path);

	DUCKDB_API virtual void SetDisabledFileSystems(const std::vector<std::string> &names);
	DUCKDB_API virtual bool SubSystemIsDisabled(const std::string &name);
	//! Check if the filesystem that would handle this path is disabled
	DUCKDB_API virtual bool IsDisabledForPath(const std::string &path);

	DUCKDB_API static bool IsDirectory(const OpenFileInfo &info);

	//! Canonicalize a path
	DUCKDB_API virtual std::string CanonicalizePath(const std::string &path, optional_ptr<FileOpener> opener = nullptr);

protected:
	DUCKDB_API virtual std::unique_ptr<FileHandle> OpenFileExtended(const OpenFileInfo &path, FileOpenFlags flags,
	                                                           optional_ptr<FileOpener> opener);
	DUCKDB_API virtual bool SupportsOpenFileExtended() const;

	DUCKDB_API virtual bool ListFilesExtended(const std::string &directory,
	                                          const std::function<void(OpenFileInfo &info)> &callback,
	                                          optional_ptr<FileOpener> opener, const ListFilesOptions &options);
	DUCKDB_API virtual bool SupportsListFilesExtended() const;
	DUCKDB_API bool WalkFiles(const std::string &directory, const std::function<void(OpenFileInfo &info)> &callback,
	                          optional_ptr<FileOpener> opener, const ListFilesOptions &options);

	DUCKDB_API virtual std::unique_ptr<MultiFileList> GlobFilesExtended(const std::string &path, const FileGlobInput &input,
	                                                               optional_ptr<FileOpener> opener = nullptr);
	DUCKDB_API virtual bool SupportsGlobExtended() const;

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

} // namespace duckdb
