#pragma once

#include "iresearch/azure/azure_filesystem.hpp"
#include "iresearch/azure/azure_parsed_url.hpp"
#include "iresearch/duckdb.hpp"
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/common/unique_ptr.hpp"
#include "iresearch/main/http/http_util.hpp"
#include "iresearch/parallel/task_executor.hpp"

#include <azure/core/context.hpp>
#include <azure/storage/blobs/blob_client.hpp>
#include <azure/storage/blobs/blob_service_client.hpp>
#include <azure/storage/blobs/block_blob_client.hpp>
#include <span>
#include <string>

namespace duckdb {

class AzureWriteBlock {
public:
	void Hold(const_data_ptr_t data, idx_t count, unique_ptr<FileWriteHold> hold);
	idx_t Copy(irs::TrackedAllocator<> allocator, idx_t block_size, const_data_ptr_t data, idx_t count);
	idx_t Size() const {
		return size;
	}
	std::span<const HTTPBodyPiece> Pieces() const {
		return pieces;
	}

private:
	vector<HTTPBodyPiece> pieces;
	vector<unique_ptr<FileWriteHold>> holds;
	data_ptr_t tail = nullptr;
	idx_t room = 0;
	idx_t size = 0;
};

class AzureBlobContextState : public AzureContextState {
public:
	AzureBlobContextState(Azure::Storage::Blobs::BlobServiceClient client, const AzureOptions &options);
	Azure::Storage::Blobs::BlobContainerClient GetBlobContainerClient(const std::string &blobContainerName) const;
	~AzureBlobContextState() override = default;

private:
	Azure::Storage::Blobs::BlobServiceClient service_client;
};

class AzureBlobStorageFileSystem;

class AzureBlobStorageFileHandle : public AzureFileHandle {
public:
	AzureBlobStorageFileHandle(AzureBlobStorageFileSystem &fs, const OpenFileInfo &info, FileOpenFlags flags,
	                           const AzureOptions &options, Azure::Storage::Blobs::BlockBlobClient blob_client,
	                           DatabaseInstance &db);
	~AzureBlobStorageFileHandle() override;

	void StageWriteBuffer();
	void StageIfFull();
	void Sync();
	void Close() override;
	void Abort() override;
	shared_ptr<const Azure::Storage::Blobs::BlockBlobClient> BlobClient() {
		return blob_client.Get();
	}
	//! Sends [request] through the blob's client, and after a 403 through one of the secret as it is now
	template <class REQUEST>
	auto Send(REQUEST &&request) {
		return blob_client.Send(request, [this] { return CurrentBlobClient(); });
	}
	DatabaseInstance &Database() const {
		return db;
	}

public:
	size_t committed_block_count = 0; // maintain position while open; only used if Sync() called before Close()
	uint32_t staged_block_count = 0;
	AzureWriteBlock write_block;

private:
	void PutBlock(const string &block_id, std::span<const HTTPBodyPiece> body);
	//! Stages a block on behalf of a background task, whose executor keeps the first error for the writer
	void StageBlock(const string &block_id, std::span<const HTTPBodyPiece> body);
	Azure::Storage::Blobs::BlockBlobClient CurrentBlobClient();

	DatabaseInstance &db;
	Azure::Core::Context staging_context;
	AzureHandleClient<Azure::Storage::Blobs::BlockBlobClient> blob_client;
	//! Stages blocks in the background, at most write_blocks_in_flight at once; made by the first of them
	unique_ptr<TaskExecutor> staging;
};

class AzureBlobStorageFileSystem : public AzureStorageFileSystem {
public:
	vector<OpenFileInfo> Glob(const string &path, FileOpener *opener = nullptr) override;
	bool ListFilesExtended(const string &directory, const std::function<void(OpenFileInfo &info)> &callback,
	                       optional_ptr<FileOpener> opener, const ListFilesOptions &options) override;

	bool SupportsListFilesExtended() const override {
		return true;
	}

	// FS methods
	bool CanHandleFile(const string &fpath) override;
	void CreateDirectory(const string &directory, optional_ptr<FileOpener> opener = nullptr) override {
		CreateDirectoryExtended(directory, {CreateDirectoryMode::SINGLE}, opener);
	}
	bool CreateDirectoryExtended(const string &directory, const CreateDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener = nullptr) override;
	FileExistence TryDirectoryExists(const string &dirname, optional_ptr<FileOpener> opener,
	                                 optional_ptr<ErrorData> error) override;
	FileExistence TryFileExists(const string &filename, optional_ptr<FileOpener> opener = nullptr,
	                            optional_ptr<ErrorData> error = nullptr) override;
	string GetName() const override {
		return "AzureBlobStorageFileSystem";
	}

	// From AzureFilesystem
	void LoadRemoteFileInfo(AzureFileHandle &handle) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void WriteHeld(FileHandle &handle, data_ptr_t buffer, idx_t nr_bytes, idx_t location, uint32_t crc32c,
	               unique_ptr<FileWriteHold> hold) override;
	void FileSync(FileHandle &handle) override;

	void RemoveFile(const string &filename, optional_ptr<FileOpener> opener) override;
	virtual bool TryRemoveFile(const string &filename, optional_ptr<FileOpener> opener) override;
	void RemoveFiles(const vector<string> &filenames, optional_ptr<FileOpener> opener = nullptr) override;
	void RemoveDirectory(const string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	//! A client for the blob at [path], made from the secret as it is now
	Azure::Storage::Blobs::BlockBlobClient ConnectBlob(DatabaseInstance &db, const string &path);

public:
	static const string SCHEME;
	static const string SHORT_SCHEME;

	static const string PATH_PREFIX;
	static const string SHORT_PATH_PREFIX;

protected:
	// From AzureFilesystem
	const string &GetContextPrefix() const override {
		return PATH_PREFIX;
	}
	shared_ptr<AzureContextState> CreateStorageContext(optional_ptr<FileOpener> opener, const string &path,
	                                                   const AzureParsedUrl &parsed_url) override;
	unique_ptr<AzureFileHandle> CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
	                                         optional_ptr<FileOpener> opener) override;

	void ReadRange(AzureFileHandle &handle, idx_t file_offset, std::span<const FileReadTarget> targets,
	               optional_ptr<FileReadProgress> progress) override;

private:
	void WriteAt(FileHandle &handle, const_data_ptr_t data, idx_t size, idx_t location, unique_ptr<FileWriteHold> hold);
};

} // namespace duckdb
