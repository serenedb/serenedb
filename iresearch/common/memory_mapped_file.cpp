#include "iresearch/common/memory_mapped_file.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"

namespace duckdb {

// Platform-specific MemoryMappedFile subclasses and the LocalFileSystem::MemoryMapFile
// factory live in src/common/local_file_system.cpp.
MemoryMappedFile::MemoryMappedFile(std::string path_p, FileOpenFlags flags_p, data_ptr_t data_p, idx_t size_p)
    : path(std::move(path_p)), flags(std::move(flags_p)), data(data_p), size(size_p) {
}

MemoryMappedFile::~MemoryMappedFile() {
}

void MemoryMappedFile::Advise(MappedFileAccess access) {
}

void MemoryMappedFile::Prefetch(idx_t location, idx_t nr_bytes) {
}

void MemoryMappedFile::Populate(idx_t location, idx_t nr_bytes) {
	Prefetch(location, nr_bytes);
}

void MemoryMappedFile::Evict(idx_t location, idx_t nr_bytes) {
}

void MemoryMappedFile::Release(idx_t location, idx_t nr_bytes) {
}

bool MemoryMappedFile::IsCached(idx_t location, idx_t nr_bytes) {
	return false;
}

void MemoryMappedFile::PrefetchMissing(idx_t location, idx_t nr_bytes) {
	if (!IsCached(location, nr_bytes)) {
		Prefetch(location, nr_bytes);
	}
}

MappedRange::MappedRange(std::shared_ptr<MemoryMappedFile> mapping_p, idx_t begin_p, idx_t end_p)
    : mapping(std::move(mapping_p)), begin(begin_p), end(end_p) {
}

MappedRange::~MappedRange() {
	mapping->Release(begin, end - begin);
}

const_data_ptr_t MemoryMappedFile::GetData(idx_t location, idx_t nr_bytes) const {
	if (location + nr_bytes > size) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("MemoryMappedFile::GetData: out-of-bounds access in file \"", path,
		                        "\" (location=", location, ", nr_bytes=", nr_bytes, ", size=", size, ")"));
	}
	return data + location;
}

data_ptr_t MemoryMappedFile::GetDataMutable(idx_t location, idx_t nr_bytes) {
	if (location + nr_bytes > size) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("MemoryMappedFile::GetDataMutable: out-of-bounds access in file \"", path,
		                        "\" (location=", location, ", nr_bytes=", nr_bytes, ", size=", size, ")"));
	}
	return data + location;
}

std::unique_ptr<MemoryMappedFile> FileSystem::MemoryMapFile(const OpenFileInfo &path,
                                                       FileOpenFlags flags, // NOLINT: signature fixed by virtual API
                                                       const MMapOptions &options, optional_ptr<FileOpener> opener) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Memory-mapped file access is not supported by this file system (", GetName(),
	                        ") for path \"", path.path, "\""));
}

} // namespace duckdb
