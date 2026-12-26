////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/memory_mapped_file.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"

namespace duckdb {

// Platform-specific MemoryMappedFile subclasses and the LocalFileSystem::MemoryMapFile
// factory live in src/common/local_file_system.cpp.
MemoryMappedFile::MemoryMappedFile(std::string path_p, FileOpenFlags flags_p, data_ptr_t data_p, idx_t size_p)
    : path(std::move(path_p)), flags(std::move(flags_p)), data(data_p), size(size_p) {
}

MemoryMappedFile::~MemoryMappedFile() = default;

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
		throw IOException("MemoryMappedFile::GetData: out-of-bounds access in file \"%s\" "
		                  "(location=%llu, nr_bytes=%llu, size=%llu)",
		                  path, location, nr_bytes, size);
	}
	return data + location;
}

data_ptr_t MemoryMappedFile::GetDataMutable(idx_t location, idx_t nr_bytes) {
	if (location + nr_bytes > size) {
		throw IOException("MemoryMappedFile::GetDataMutable: out-of-bounds access in file \"%s\" "
		                  "(location=%llu, nr_bytes=%llu, size=%llu)",
		                  path, location, nr_bytes, size);
	}
	return data + location;
}

std::unique_ptr<MemoryMappedFile> FileSystem::MemoryMapFile(const OpenFileInfo &path,
                                                       FileOpenFlags flags, // NOLINT: signature fixed by virtual API
                                                       const MMapOptions &options, optional_ptr<FileOpener> opener) {
	throw NotImplementedException("Memory-mapped file access is not supported by this file system (%s) for path \"%s\"",
	                              GetName(), path.path);
}

} // namespace duckdb
