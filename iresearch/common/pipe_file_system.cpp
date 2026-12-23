#include "iresearch/common/pipe_file_system.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

namespace {
struct PipeFileSystemHolder {
	PipeFileSystem pipe_fs;
};

class PipeFile : private PipeFileSystemHolder, public FileHandle {
public:
	explicit PipeFile(QueryContext context_p, std::unique_ptr<FileHandle> child_handle_p, std::string prefix_p)
	    : FileHandle(pipe_fs, child_handle_p->path, child_handle_p->GetFlags()),
	      child_handle(std::move(child_handle_p)), context(context_p), prefix(std::move(prefix_p)) {
	}

	std::unique_ptr<FileHandle> child_handle;

public:
	int64_t ReadChunk(void *buffer, int64_t nr_bytes);
	int64_t WriteChunk(void *buffer, int64_t nr_bytes);

	void Close() override {
	}

private:
	QueryContext context;
	std::string prefix;
};

int64_t PipeFile::ReadChunk(void *buffer, int64_t nr_bytes) {
	if (!prefix.empty()) {
		auto count = std::min<idx_t>(prefix.size(), NumericCast<idx_t>(nr_bytes));
		memcpy(buffer, prefix.data(), count);
		prefix.erase(0, count);
		return NumericCast<int64_t>(count);
	}
	return child_handle->Read(context, buffer, UnsafeNumericCast<idx_t>(nr_bytes));
}
int64_t PipeFile::WriteChunk(void *buffer, int64_t nr_bytes) {
	return child_handle->Write(context, buffer, UnsafeNumericCast<idx_t>(nr_bytes));
}
} // namespace

void PipeFileSystem::Reset(FileHandle &handle) {
	throw InternalException("Cannot reset pipe file system");
}

int64_t PipeFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &pipe = handle.Cast<PipeFile>();
	return pipe.ReadChunk(buffer, nr_bytes);
}

int64_t PipeFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &pipe = handle.Cast<PipeFile>();
	return pipe.WriteChunk(buffer, nr_bytes);
}

int64_t PipeFileSystem::GetFileSize(FileHandle &handle) {
	return 0;
}

timestamp_t PipeFileSystem::GetLastModifiedTime(FileHandle &handle) {
	auto &child_handle = *handle.Cast<PipeFile>().child_handle;
	return child_handle.file_system.GetLastModifiedTime(child_handle);
}

bool PipeFileSystem::WritesMayBlock(FileHandle &handle) {
	return handle.Cast<PipeFile>().child_handle->WritesMayBlock();
}

void PipeFileSystem::FileSync(FileHandle &handle) {
}

std::unique_ptr<FileHandle> PipeFileSystem::OpenPipe(QueryContext context, std::unique_ptr<FileHandle> handle, std::string prefix) {
	return std::make_unique<PipeFile>(context, std::move(handle), std::move(prefix));
}

} // namespace duckdb
