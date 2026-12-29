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

#pragma once

#include "iresearch/common/typedefs.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache.hpp"
#include "iresearch/utils/tracked.hpp"

namespace duckdb {

// A group of FilePins that together represent contiguous file content.
// For example, ZSTD supports stream-based decompression, which doesn't require
// to prepare a contiguous buffer; instead users are able to iterate all handles
// and decompress them on the fly.
class FileBufferHandleGroup {
 public:
  FileBufferHandleGroup() = default;
  explicit FileBufferHandleGroup(irs::TrackedVector<FilePin> handles_p);

  // Read-only access to the underlying handles.
  const irs::TrackedVector<FilePin>& GetHandles() const;

  //! Another pin of the [size] bytes at [offset] of pin [index]; empty where
  //! that pin does not own its bytes
  FilePin Share(idx_t index, idx_t offset, idx_t size);

  // Util function to copy from the start of the group to the destination
  // address for the requested number of bytes
  void CopyTo(data_ptr_t dest, idx_t nr_bytes) const;

 private:
  irs::TrackedVector<FilePin> handles;
};

}  // namespace duckdb
