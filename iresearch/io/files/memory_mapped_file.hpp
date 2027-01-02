////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <string>

#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

//! How the mapping is read, which sets the kernel's read-ahead on page faults
enum class MappedFileAccess : uint8_t {
  NORMAL,
  SEQUENTIAL,
  RANDOM,
};

struct MMapOptions {
  //! Size of the virtual mapping. Writable mappings sparsely extend the file up
  //! to this size at open time so the region never has to be remapped. Ignored
  //! for read-only.
  idx_t reserve_size = 0;
  idx_t tail = 0;
};

//! A fixed-size memory-mapped view of a file. The mapping pointer is stable for
//! the lifetime of the object, so callers may share it across threads without
//! synchronization.
class MemoryMappedFile {
 public:
  MemoryMappedFile(std::string path_p, FileOpenFlags flags_p, data_ptr_t data_p,
                   idx_t size_p)
    : path(std::move(path_p)),
      flags(std::move(flags_p)),
      data(data_p),
      size(size_p) {}
  MemoryMappedFile(const MemoryMappedFile&) = delete;
  virtual ~MemoryMappedFile() = default;

  //! Bounds-checked pointer to [location, location + nr_bytes) within the
  //! mapping.
  const_data_ptr_t GetData(idx_t location, idx_t nr_bytes) const;
  //! Bounds-checked mutable pointer; throws if the mapping was opened
  //! read-only.
  data_ptr_t GetDataMutable(idx_t location, idx_t nr_bytes) {
    return const_cast<data_ptr_t>(GetData(location, nr_bytes));
  }

  virtual void Sync() = 0;
  //! Punch a hole at [offset, offset + length), releasing backing disk space.
  //! Returns false if the platform does not support hole punching.
  virtual bool Trim(idx_t offset, idx_t length) = 0;
  virtual bool OnDiskFile() const { return true; }
  virtual void Close() = 0;

  virtual void Advise(MappedFileAccess access) {}
  //! Starts reading [location, location + nr_bytes) of the file into the page
  //! cache
  virtual void Prefetch(idx_t location, idx_t nr_bytes) {}
  virtual void Populate(idx_t location, idx_t nr_bytes) {
    Prefetch(location, nr_bytes);
  }
  //! Drops the whole pages of [location, location + nr_bytes) from the mapping
  //! and the page cache
  virtual void Evict(idx_t location, idx_t nr_bytes) {}
  virtual void Release(idx_t location, idx_t nr_bytes) {}
  virtual bool IsCached(idx_t location, idx_t nr_bytes) { return false; }
  virtual bool CountsCachedPages() { return false; }
  void PrefetchMissing(idx_t location, idx_t nr_bytes);

  idx_t Size() const { return size; }
  idx_t Tail() const { return tail; }
  const std::string& GetPath() const { return path; }
  FileOpenFlags GetFlags() const { return flags; }

 public:
  std::string path;
  FileOpenFlags flags;

 protected:
  data_ptr_t data = nullptr;
  idx_t size = 0;
  idx_t tail = 0;
};

class MappedRange {
 public:
  MappedRange(std::shared_ptr<MemoryMappedFile> mapping_p, idx_t begin_p,
              idx_t end_p)
    : mapping(std::move(mapping_p)), begin(begin_p), end(end_p) {}
  MappedRange(const MappedRange&) = delete;
  MappedRange& operator=(const MappedRange&) = delete;
  ~MappedRange();

 private:
  std::shared_ptr<MemoryMappedFile> mapping;
  idx_t begin;
  idx_t end;
};

}  // namespace duckdb
