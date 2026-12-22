////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <atomic>
#include <memory>
#include <optional>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/open_file_info.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache.hpp"

namespace duckdb {

namespace {

//! The remote files being written and the bytes written to them
std::atomic<idx_t> pending_upload_files {0};
std::atomic<idx_t> pending_upload_bytes {0};

class HeldBlock final : public FileWriteHold {
public:
	explicit HeldBlock(FilePin pin_p) : pin(std::move(pin_p)) {
	}

private:
	FilePin pin;
};

//! Uploads a remote file. With [file] it keeps the bytes in the cache blocks they are written into, which the
//! file's readers read once it closes; a window that gets no block uploads its bytes without the cache, as does the
//! rest of the file
class RemoteFileWriter final : public FileWriter {
public:
	RemoteFileWriter(std::unique_ptr<FileHandle> handle_p, std::shared_ptr<InputFile> file) : handle(std::move(handle_p)) {
		if (file) {
			appender.emplace(std::move(file));
		}
		pending_upload_files.fetch_add(1, std::memory_order_relaxed);
	}
	~RemoteFileWriter() final {
		RemoteFileWriter::Abort();
	}

	FileWriteWindow Window() final {
		if (appender) {
			try {
				SDB_IF_FAILURE("remote_write_cache_block") {
					if (appender->Size() > 0) {
						throw OutOfMemoryException("Injected failure to get an external file cache block");
					}
				}
				window = appender->Window();
				return window;
			} catch (const OutOfMemoryException &) {
				appender->Abandon();
				appender.reset();
			}
		}
		if (!buffer) {
			buffer = std::make_unique_for_overwrite<data_t[]>(ExternalFileCache::DEFAULT_BLOCK_SIZE);
		}
		window = {buffer.get(), ExternalFileCache::DEFAULT_BLOCK_SIZE};
		return window;
	}

	void Commit(idx_t nr_bytes, uint32_t crc32c) final {
		D_ASSERT(nr_bytes <= window.size);
		if (nr_bytes == 0) {
			return;
		}
		if (appender) {
			handle->file_system.WriteHeld(*handle, window.data, nr_bytes, size, crc32c,
			                              std::make_unique<HeldBlock>(appender->ShareWindow(nr_bytes)));
			appender->Commit(nr_bytes);
		} else {
			handle->Write(QueryContext(), window.data, nr_bytes, size);
		}
		Written(nr_bytes);
		window = {window.data + nr_bytes, window.size - nr_bytes};
	}

	bool Append(const_data_ptr_t data, idx_t nr_bytes) final {
		if (appender) {
			return false;
		}
		handle->Write(QueryContext(), const_cast<data_ptr_t>(data), nr_bytes, size); // NOLINT: wrong API in Write
		Written(nr_bytes);
		return true;
	}

	std::string Close() final {
		if (!handle) {
			return {};
		}
		handle->Close();
		auto &fs = handle->file_system;
		auto version_tag = fs.GetVersionTag(*handle);
		if (appender) {
			try {
				appender->Finish(version_tag, fs.GetLastModifiedTime(*handle));
			} catch (std::exception &) {
				appender->Abandon();
			}
			appender.reset();
		}
		Finished();
		return version_tag;
	}

	void Abort() noexcept final {
		if (!handle) {
			return;
		}
		try {
			if (appender) {
				appender->Abandon();
			}
		} catch (std::exception &) { // NOLINT
		}
		appender.reset();
		try {
			handle->AbortWrite();
		} catch (std::exception &) { // NOLINT
		}
		Finished();
	}

private:
	void Written(idx_t nr_bytes) {
		size += nr_bytes;
		pending_upload_bytes.fetch_add(nr_bytes, std::memory_order_relaxed);
	}
	//! The upload ended, completed or not
	void Finished() noexcept {
		handle.reset();
		pending_upload_files.fetch_sub(1, std::memory_order_relaxed);
		pending_upload_bytes.fetch_sub(size, std::memory_order_relaxed);
	}

private:
	std::unique_ptr<FileHandle> handle;
	std::optional<ExternalFileCacheAppender> appender;
	//! The window of a write that got no block
	std::unique_ptr<data_t[]> buffer;
	FileWriteWindow window;
	idx_t size = 0;
};

} // namespace

std::shared_ptr<InputFile> ExternalFileCache::OpenRemoteFile(FileSystem &fs, const std::string &path,
                                                             optional_ptr<const WrittenFile> written) {
	D_ASSERT(IsRemote(path));
	const auto flags = FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS;
	OpenFileInfo file(path);
	file.extended_info = std::make_shared<ExtendedOpenFileInfo>();
	auto &options = file.extended_info->options;
	options.emplace("validate_external_file_cache", Value::BOOLEAN(false));
	ExternalFileCacheFileInfo known;
	bool versioned = TryGetFile(path, known) && !known.validation.version_tag.empty();
	if (!versioned && written && !written->version_tag.empty()) {
		known = ExternalFileCacheFileInfo();
		known.validation.file_size = written->size;
		known.validation.version_tag = written->version_tag;
		known.recorded = written->recorded;
		versioned = true;
	}
	if (versioned) {
		if (known.recorded) {
			options.emplace("recorded_version", Value::BOOLEAN(true));
		}
		file.extended_info->file_size = known.validation.file_size;
		file.extended_info->etag = known.validation.version_tag;
		file.extended_info->last_modified = known.validation.last_modified;
		return OpenFile(path, known, false, fs.OpenFile(file, flags));
	}
	std::shared_ptr<FileHandle> handle = fs.OpenFile(file, flags);
	const auto info = ExternalFileCacheFileInfo::Of(*handle);
	return OpenFile(path, info, false, std::move(handle));
}

std::unique_ptr<FileWriter> ExternalFileCache::OpenRemoteFileWriter(FileSystem &fs, const std::string &path) {
	D_ASSERT(IsRemote(path));
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	return std::make_unique<RemoteFileWriter>(std::move(handle), IsEnabled() ? CreateWrittenFile(path) : nullptr);
}

PendingUploads ExternalFileCache::GetPendingUploads() {
	return {pending_upload_files.load(std::memory_order_relaxed), pending_upload_bytes.load(std::memory_order_relaxed)};
}

} // namespace duckdb
