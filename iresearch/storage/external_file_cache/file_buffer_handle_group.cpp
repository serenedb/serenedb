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

#include "iresearch/storage/external_file_cache/file_buffer_handle_group.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"

namespace duckdb {

FileBufferHandleGroup::FileBufferHandleGroup(
  irs::TrackedVector<FilePin> handles_p)
  : handles(std::move(handles_p)) {}

const irs::TrackedVector<FilePin>& FileBufferHandleGroup::GetHandles() const {
  return handles;
}

FilePin FileBufferHandleGroup::Share(idx_t index, idx_t offset, idx_t size) {
  D_ASSERT(index < handles.size());
  return handles[index].Share(offset, size);
}

void FileBufferHandleGroup::CopyTo(data_ptr_t dest, idx_t nr_bytes) const {
  idx_t copied = 0;
  for (auto& pin : handles) {
    if (copied >= nr_bytes) {
      break;
    }
    const idx_t to_copy = std::min(pin.Size(), nr_bytes - copied);
    if (to_copy == 0) {
      continue;
    }
    memcpy(dest + copied, pin.Ptr(), to_copy);
    copied += to_copy;
  }
  if (copied != nr_bytes) {
    throw InternalException(
      "FileBufferHandleGroup::CopyTo: handles contain %llu bytes but %llu were "
      "requested",
      copied, nr_bytes);
  }
}

}  // namespace duckdb
