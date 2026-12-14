#pragma once

#include "iresearch/azure/azure_filesystem.hpp"
#include "iresearch/common/file_opener.hpp"
#include <memory>

#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_file_system_client.hpp>
#include <azure/storage/files/datalake/datalake_service_client.hpp>
#include <string>
#include <vector>

namespace duckdb {

class AzureDfsContextState : public AzureContextState {
public:
	AzureDfsContextState(Azure::Storage::Files::DataLake::DataLakeServiceClient client, const AzureOptions &options);
	Azure::Storage::Files::DataLake::DataLakeFileSystemClient
	GetDfsFileSystemClient(const std::string &file_system_name) const;

private:
	Azure::Storage::Files::DataLake::DataLakeServiceClient service_client;
};

class AzureDfsStorageFileSystem;

class AzureDfsStorageFileHandle : public AzureFileHandle {
public:
	AzureDfsStorageFileHandle(AzureDfsStorageFileSystem &fs, const OpenFileInfo &info, FileOpenFlags flags,
	                          const AzureOptions &options, Azure::Storage::Files::DataLake::DataLakeFileClient client,
	                          DatabaseInstance &db);
	~AzureDfsStorageFileHandle() override = default;

	void StageWriteBuffer();
	void Sync(bool close = false);
	void Close() override;
	void Abort() override;
	std::shared_ptr<const Azure::Storage::Files::DataLake::DataLakeFileClient> FileClient() {
		return file_client.Get();
	}
	//! Sends [request] through the file's client, and after a 403 through one of the secret as it is now
	template <class REQUEST>
	auto Send(REQUEST &&request) {
		return file_client.Send(request, [this] { return CurrentFileClient(); });
	}

public:
	std::unique_ptr<data_t[]> write_buffer;
	idx_t write_buffer_offset = 0;
	// Bytes sent to Append (staged on server, committed or not): always <= file_offset,
	// with file_offset - staged_offset == write_buffer_offset.
	idx_t staged_offset = 0;
	uint32_t staged_block_count = 0;
	uint32_t committed_block_count = 0;

private:
	Azure::Storage::Files::DataLake::DataLakeFileClient CurrentFileClient();

	DatabaseInstance &db;
	AzureHandleClient<Azure::Storage::Files::DataLake::DataLakeFileClient> file_client;
};

class AzureDfsStorageFileSystem : public AzureStorageFileSystem {
public:
	std::vector<OpenFileInfo> Glob(const std::string &path, FileOpener *opener = nullptr) override;
	bool ListFilesExtended(const std::string &path_in, const std::function<void(OpenFileInfo &info)> &callback,
	                       optional_ptr<FileOpener> opener, const ListFilesOptions &listing) override;
	bool SupportsListFilesExtended() const override {
		return true;
	}

	bool CanHandleFile(const std::string &fpath) override;
	void CreateDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	bool CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener = nullptr) override;
	FileExistence TryDirectoryExists(const std::string &filename, optional_ptr<FileOpener> opener,
	                                 optional_ptr<ErrorData> error) override;
	FileExistence TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener,
	                            optional_ptr<ErrorData> error) override;
	std::string GetName() const override {
		return "AzureDfsStorageFileSystem";
	}

	// From AzureFilesystem
	void LoadRemoteFileInfo(AzureFileHandle &handle) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void FileSync(FileHandle &handle) override;

	void RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) override;
	virtual bool TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) override;
	void RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	//! A client for the file at [path], made from the secret as it is now
	Azure::Storage::Files::DataLake::DataLakeFileClient ConnectFile(DatabaseInstance &db, const std::string &path);

public:
	static const std::string SCHEME;
	static const std::string PATH_PREFIX;
	static const std::string UNSECURE_SCHEME;
	static const std::string UNSECURE_PATH_PREFIX;

protected:
	// From AzureFilesystem
	const std::string &GetContextPrefix() const override {
		return PATH_PREFIX;
	}
	std::shared_ptr<AzureContextState> CreateStorageContext(optional_ptr<FileOpener> opener, const std::string &path,
	                                                   const AzureParsedUrl &parsed_url) override;
	std::unique_ptr<AzureFileHandle> CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
	                                         optional_ptr<FileOpener> opener) override;

	void ReadRange(AzureFileHandle &handle, idx_t file_offset, std::span<const FileReadTarget> targets,
	               optional_ptr<FileReadProgress> progress) override;
};

} // namespace duckdb
