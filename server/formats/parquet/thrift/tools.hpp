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

//===----------------------------------------------------------------------===//
//                         DuckDB
//
// thrift_tools.hpp
//
//
//===----------------------------------------------------------------------===/

#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/io/cache/file_buffer_handle_group.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

// A ReadHead for prefetching data in a specific range
struct ReadHead {
  ReadHead(idx_t location, uint64_t size) : location(location), size(size) {}
  // Hint info
  idx_t location;
  uint64_t size;

  // Current info: the pins that hold the head's bytes, in order
  FileBufferHandleGroup handle_group;
  bool data_isset = false;

  idx_t GetEnd() const { return size + location; }

  void Fetch(CachingFileHandle& file_handle) {
    CheckBounds(file_handle);
    SetData(file_handle.Read(size, location));
  }

  bool TryFetchResident(CachingFileHandle& file_handle) {
    CheckBounds(file_handle);
    auto resident = file_handle.TryReadResident(size, location);
    if (!resident) {
      return false;
    }
    SetData(std::move(*resident));
    return true;
  }

  void CheckBounds(CachingFileHandle& file_handle) const {
    if (GetEnd() > file_handle.GetFileSize()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Prefetch registered requested for bytes outside file"));
    }
  }

  void SetData(FileBufferHandleGroup group) {
    handle_group = std::move(group);
    pin = 0;
    pin_start = 0;
    data_isset = true;
  }

  //! The [len] bytes at [offset] of the head where one pin holds them all,
  //! nullptr where they span pins
  const_data_ptr_t Borrow(idx_t offset, idx_t len) {
    D_ASSERT(data_isset && offset + len <= size);
    auto& current = Seek(offset);
    const auto at = offset - pin_start;
    return at + len <= current.Size() ? current.Ptr() + at : nullptr;
  }

  //! The bytes from [offset] to the end of the pin that holds it, their count
  //! in [len]
  const_data_ptr_t BorrowRest(idx_t offset, idx_t& len) {
    D_ASSERT(data_isset && offset < size);
    auto& current = Seek(offset);
    const auto at = offset - pin_start;
    len = current.Size() - at;
    return current.Ptr() + at;
  }

  //! Another pin of the [len] bytes at [offset] of the head where one of its
  //! pins holds them all and they fill at least half of it, so keeping them
  //! does not keep a larger block; empty where they span pins, fill less, or
  //! that pin does not own its bytes
  FilePin ShareRange(idx_t offset, idx_t len) {
    D_ASSERT(data_isset && offset + len <= size);
    auto& current = Seek(offset);
    const auto at = offset - pin_start;
    if (at + len > current.Size() || len * 2 < current.Size()) {
      return {};
    }
    return handle_group.Share(pin, at, len);
  }

  //! Copies the [len] bytes at [offset] of the head, across its pins
  void CopyTo(data_ptr_t dest, idx_t offset, idx_t len) {
    D_ASSERT(data_isset && offset + len <= size);
    while (len != 0) {
      auto& current = Seek(offset);
      const auto at = offset - pin_start;
      const auto count = std::min<idx_t>(len, current.Size() - at);
      memcpy(dest, current.Ptr() + at, count);
      dest += count;
      offset += count;
      len -= count;
    }
  }

 private:
  //! The pin that holds [offset]; reads of a head mostly move forward, so the
  //! search starts at the last one
  const FilePin& Seek(idx_t offset) {
    auto& pins = handle_group.GetHandles();
    while (offset < pin_start) {
      pin--;
      pin_start -= pins[pin].Size();
    }
    while (offset >= pin_start + pins[pin].Size()) {
      if (pin + 1 == pins.size()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("ReadHead: offset ", offset, " is outside the ",
                                size, " bytes read"));
      }
      pin_start += pins[pin].Size();
      pin++;
    }
    return pins[pin];
  }

  idx_t pin = 0;
  idx_t pin_start = 0;
};

struct ReadHeadComparator {
  static constexpr uint64_t DEFAULT_ACCEPTED_COLUMN_GAP = 1 << 14;  // 16 KiB

  ReadHeadComparator() = default;
  explicit ReadHeadComparator(uint64_t accepted_column_gap_p)
    : accepted_column_gap(accepted_column_gap_p) {}

  uint64_t accepted_column_gap = DEFAULT_ACCEPTED_COLUMN_GAP;

  bool operator()(const ReadHead* a, const ReadHead* b) const {
    auto a_start = a->location;
    auto a_end = a->location + a->size;
    auto b_start = b->location;

    if (a_end <= std::numeric_limits<idx_t>::max() - accepted_column_gap) {
      a_end += accepted_column_gap;
    }

    return a_start < b_start && a_end < b_start;
  }
};

// Two-step read ahead buffer
// 1: register all ranges that will be read, merging ranges that are consecutive
// 2: prefetch all registered ranges
struct ReadAheadBuffer {
  explicit ReadAheadBuffer(CachingFileHandle& file_handle_p,
                           uint64_t accepted_column_gap =
                             ReadHeadComparator::DEFAULT_ACCEPTED_COLUMN_GAP)
    : merge_set(ReadHeadComparator(accepted_column_gap)),
      file_handle(file_handle_p) {}

  // The list of read heads.
  std::vector<std::shared_ptr<ReadHead>> read_heads;
  // Set for merging consecutive ranges
  std::set<ReadHead*, ReadHeadComparator> merge_set;

  CachingFileHandle& file_handle;

  idx_t total_size = 0;

  void SetAcceptedColumnGap(uint64_t accepted_column_gap) {
    D_ASSERT(merge_set.empty());
    merge_set = std::set<ReadHead*, ReadHeadComparator>(
      ReadHeadComparator(accepted_column_gap));
  }

  // Add a read head to the prefetching list
  void AddReadHead(idx_t pos, uint64_t len, bool merge_buffers = true) {
    // Attempt to merge with existing
    if (merge_buffers) {
      ReadHead new_read_head{pos, len};
      auto lookup_set = merge_set.find(&new_read_head);
      if (lookup_set != merge_set.end()) {
        auto existing_head = *lookup_set;
        auto new_start =
          std::min<idx_t>(existing_head->location, new_read_head.location);
        auto new_length =
          std::max<idx_t>(existing_head->GetEnd(), new_read_head.GetEnd()) -
          new_start;
        existing_head->location = new_start;
        existing_head->size = new_length;
        return;
      }
    }

    read_heads.insert(read_heads.begin(), std::make_shared<ReadHead>(pos, len));
    total_size += len;
    auto& read_head = *read_heads.front();

    if (merge_buffers) {
      merge_set.insert(&read_head);
    }

    if (read_head.GetEnd() > file_handle.GetFileSize()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Prefetch registered for bytes outside file: ",
                              file_handle.GetPath(), ", attempted range: [",
                              pos, ", ", read_head.GetEnd(),
                              "), file size: ", file_handle.GetFileSize()));
    }
  }

  // Returns the relevant read head
  ReadHead* GetReadHead(idx_t pos) {
    for (auto& read_head : read_heads) {
      if (pos >= read_head->location && pos < read_head->GetEnd()) {
        return read_head.get();
      }
    }
    return nullptr;
  }

  // Prefetch all read heads
  void Prefetch() {
    for (auto& read_head : read_heads) {
      if (!read_head->data_isset) {
        read_head->Fetch(file_handle);
      }
    }
  }
};

class ThriftFileTransport {
 public:
  static constexpr uint64_t PREFETCH_FALLBACK_BUFFERSIZE = 1000000;

  ThriftFileTransport(QueryContext context_p, CachingFileHandle& file_handle_p,
                      bool prefetch_mode_p,
                      uint64_t accepted_column_gap =
                        ReadHeadComparator::DEFAULT_ACCEPTED_COLUMN_GAP)
    : context(context_p),
      file_handle(file_handle_p),
      location(0),
      size(file_handle.GetFileSize()),
      ra_buffer(ReadAheadBuffer(file_handle, accepted_column_gap)),
      prefetch_mode(prefetch_mode_p) {}

  void SetAcceptedColumnGap(uint64_t accepted_column_gap) {
    ra_buffer.SetAcceptedColumnGap(accepted_column_gap);
  }

  // The accepted column gap currently used to coalesce adjacent ranges.
  uint64_t GetAcceptedColumnGap() const {
    return ra_buffer.merge_set.key_comp().accepted_column_gap;
  }

  //! The next [len] bytes where a prefetched head holds them in one pin,
  //! without moving past them; nullptr otherwise
  const_data_ptr_t Borrow(uint32_t len) {
    auto head = ra_buffer.GetReadHead(location);
    if (!head || location - head->location + len > head->size) {
      return nullptr;
    }
    if (!head->data_isset) {
      head->Fetch(file_handle);
    }
    return head->Borrow(location - head->location, len);
  }

  //! The bytes from the location on that a prefetched head holds in one pin,
  //! without moving past them, their count in [len]; nullptr without a head
  //! there
  const_data_ptr_t BorrowAhead(idx_t& len) {
    auto head = ra_buffer.GetReadHead(location);
    if (!head || location - head->location >= head->size) {
      return nullptr;
    }
    if (!head->data_isset) {
      head->Fetch(file_handle);
    }
    const auto data = head->BorrowRest(location - head->location, len);
    len = std::min<idx_t>(len, head->GetEnd() - location);
    return data;
  }

  uint32_t read(uint8_t* buf, uint32_t len) {
    auto prefetch_buffer = ra_buffer.GetReadHead(location);
    if (prefetch_buffer != nullptr &&
        location - prefetch_buffer->location + len <= prefetch_buffer->size) {
      D_ASSERT(location - prefetch_buffer->location + len <=
               prefetch_buffer->size);

      if (!prefetch_buffer->data_isset) {
        prefetch_buffer->Fetch(file_handle);
      }
      prefetch_buffer->CopyTo(buf, location - prefetch_buffer->location, len);
    } else if (prefetch_mode && len < PREFETCH_FALLBACK_BUFFERSIZE && len > 0) {
      auto file_size = file_handle.GetFileSize();
      if (location >= file_size) {
        file_handle.GetFileHandle()->Read(context, buf, len, location);
        location += len;
        return len;
      }
      Prefetch(location, std::min<uint64_t>(PREFETCH_FALLBACK_BUFFERSIZE,
                                            file_size - location));
      auto prefetch_buffer_fallback = ra_buffer.GetReadHead(location);
      if (!prefetch_buffer_fallback ||
          location - prefetch_buffer_fallback->location + len >
            prefetch_buffer_fallback->size) {
        file_handle.GetFileHandle()->Read(context, buf, len, location);
        location += len;
        return len;
      }
      prefetch_buffer_fallback->CopyTo(
        buf, location - prefetch_buffer_fallback->location, len);
    } else if (prefetch_mode && len > 0 && file_handle.IsRemoteFile()) {
      file_handle.Read(len, location).CopyTo(buf, len);
    } else {
      // No prefetch, do a regular (non-caching) read
      file_handle.GetFileHandle()->Read(context, buf, len, location);
    }

    location += len;
    return len;
  }

  // Prefetch a single buffer
  void Prefetch(idx_t pos, uint64_t len) {
    RegisterPrefetch(pos, len, false);
    FinalizeRegistration();
    PrefetchRegistered();
  }

  // Register a buffer for prefixing
  void RegisterPrefetch(idx_t pos, uint64_t len, bool can_merge = true) {
    ra_buffer.AddReadHead(pos, len, can_merge);
  }

  // Prevents any further merges, should be called before PrefetchRegistered
  void FinalizeRegistration() { ra_buffer.merge_set.clear(); }

  // Prefetch all previously registered ranges
  void PrefetchRegistered() { ra_buffer.Prefetch(); }

  void ClearPrefetch() {
    ra_buffer.read_heads.clear();
    ra_buffer.merge_set.clear();
  }

  void Skip(idx_t skip_count) { location += skip_count; }

  bool HasPrefetch() const {
    return !ra_buffer.read_heads.empty() || !ra_buffer.merge_set.empty();
  }

  void SetLocation(idx_t location_p) { location = location_p; }

  idx_t GetLocation() const { return location; }

  optional_ptr<ReadHead> GetReadHead(idx_t pos) {
    return ra_buffer.GetReadHead(pos);
  }

  std::vector<std::shared_ptr<ReadHead>>& GetReadHeads() {
    return ra_buffer.read_heads;
  }

  CachingFileHandle& GetCachingFileHandle() const { return file_handle; }

  idx_t GetSize() const { return size; }

 private:
  QueryContext context;

  CachingFileHandle& file_handle;
  idx_t location;
  idx_t size;

  // Multi-buffer prefetch
  ReadAheadBuffer ra_buffer;

  // Whether the prefetch mode is enabled. In this mode the DirectIO flag of the
  // handle will be set and the parquet reader will manage the read buffering.
  bool prefetch_mode;
};

//! Decodes a view from [size] bytes; false where they end inside it and more
//! bytes may follow
template<typename T>
bool TryReadThrift(const_data_ptr_t data, idx_t size, bool more,
                   ArenaAllocator& arena, T& object, idx_t& consumed) {
  ThriftCompactReader reader(data, size);
  try {
    ThriftRead(reader, arena, object);
  } catch (const irs::BadCopyFileFormat&) {
    if (!more || !reader.RanOut()) {
      throw;
    }
    object = T();
    return false;
  }
  consumed = reader.Position();
  return true;
}

//! Reads a view at the transport's location from a copy of the bytes that
//! follow, grown until it holds the view, and moves past it; the view points
//! into the copy
template<typename T>
void ReadThriftCopy(ThriftFileTransport& transport, ArenaAllocator& arena,
                    Allocator& allocator, ResizeableBuffer& copy, T& object) {
  const auto location = transport.GetLocation();
  const auto remaining = transport.GetSize() - location;
  idx_t consumed;
  for (idx_t size = std::min<idx_t>(remaining, 4096);;
       size = std::min<idx_t>(remaining, size * 2)) {
    copy.resize(allocator, size);
    transport.read(copy.ptr, UnsafeNumericCast<uint32_t>(size));
    transport.SetLocation(location);
    if (TryReadThrift(copy.ptr, size, size < remaining, arena, object,
                      consumed)) {
      transport.SetLocation(location + consumed);
      return;
    }
  }
}

//! Reads a view at the transport's location and moves past it: where the
//! prefetched bytes hold it, in place, and otherwise from a copy; the view
//! points into those bytes
template<typename T>
void ReadThrift(ThriftFileTransport& transport, ArenaAllocator& arena,
                Allocator& allocator, ResizeableBuffer& copy, T& object) {
  idx_t available;
  const auto data = transport.BorrowAhead(available);
  idx_t consumed;
  if (data &&
      TryReadThrift(data, available,
                    available < transport.GetSize() - transport.GetLocation(),
                    arena, object, consumed)) {
    transport.Skip(consumed);
    return;
  }
  ReadThriftCopy(transport, arena, allocator, copy, object);
}

}  // namespace duckdb
