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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/io/cache/file_buffer_handle_group.hpp"
#include "iresearch/io/files/file_range.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/errcodes.hpp"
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

class ReadAheadBuffer {
 public:
  static constexpr uint64_t kDefaultGap = 1 << 14;

  ReadAheadBuffer(CachingFileHandle& file_handle, uint64_t gap)
    : _file_handle{file_handle}, _gap{gap} {}

  uint64_t Gap() const { return _gap; }
  void SetGap(uint64_t gap) {
    D_ASSERT(_registered.empty());
    _gap = gap;
  }

  void Register(FileRange range) {
    Check(range);
    _registered.push_back(range);
  }

  void FinishRegistration() {
    JoinRanges(_registered, _gap);
    AddHeads(_registered);
    _registered.clear();
  }

  void Add(FileRange range) {
    Check(range);
    AddHeads({&range, 1});
  }

  ReadHead* Find(idx_t begin, idx_t size = 1) {
    if (_last >= _places.size() || begin < _places[_last].begin ||
        (_last + 1 < _places.size() && _places[_last + 1].begin <= begin)) {
      const auto after = absl::c_upper_bound(
        _places, begin,
        [](idx_t at, const Place& place) { return at < place.begin; });
      if (after == _places.begin()) {
        return nullptr;
      }
      _last = after - _places.begin() - 1;
    }
    for (auto i = _last + 1; i-- != 0 && begin < _places[i].reach;) {
      if (begin + size <= _places[i].end) {
        return _heads[_places[i].head].get();
      }
    }
    return nullptr;
  }

  void Fetch() {
    for (auto& head : _heads) {
      if (!head->data_isset) {
        head->Fetch(_file_handle);
      }
    }
  }

  void Clear() {
    _registered.clear();
    _heads.clear();
    _places.clear();
  }

  bool Empty() const { return _registered.empty() && _heads.empty(); }

  const std::vector<std::shared_ptr<ReadHead>>& Heads() const { return _heads; }

 private:
  struct Place {
    idx_t begin;
    idx_t end;
    idx_t reach;
    idx_t head;
  };

  void Check(FileRange range) const {
    const auto file_size = _file_handle.GetFileSize();
    if (range.size > file_size || range.offset > file_size - range.size) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Prefetch registered for bytes outside file: ",
                _file_handle.GetPath(), ", attempted range: ", range.size,
                " bytes at ", range.offset, ", file size: ", file_size));
    }
  }

  void AddHeads(std::span<const FileRange> ranges) {
    const auto old = _places.size();
    for (const auto& range : ranges) {
      _places.emplace_back(range.offset, range.End(), range.End(),
                           _heads.size());
      _heads.push_back(std::make_shared<ReadHead>(range.offset, range.size));
    }
    absl::c_inplace_merge(
      _places, _places.begin() + old,
      [](const Place& a, const Place& b) { return a.begin < b.begin; });
    for (size_t i = 1; i < _places.size(); ++i) {
      _places[i].reach = std::max(_places[i].end, _places[i - 1].reach);
    }
  }

  CachingFileHandle& _file_handle;
  uint64_t _gap;
  std::vector<FileRange> _registered;
  std::vector<std::shared_ptr<ReadHead>> _heads;
  std::vector<Place> _places;
  size_t _last = 0;
};

class ThriftFileTransport {
 public:
  static constexpr uint64_t PREFETCH_FALLBACK_BUFFERSIZE = 1000000;

  ThriftFileTransport(
    QueryContext context_p, CachingFileHandle& file_handle_p,
    bool prefetch_mode_p,
    uint64_t accepted_column_gap = ReadAheadBuffer::kDefaultGap)
    : context(context_p),
      file_handle(file_handle_p),
      size(file_handle.GetFileSize()),
      ra_buffer(file_handle, accepted_column_gap),
      prefetch_mode(prefetch_mode_p) {}

  void SetAcceptedColumnGap(uint64_t accepted_column_gap) {
    ra_buffer.SetGap(accepted_column_gap);
  }

  // The accepted column gap currently used to coalesce adjacent ranges.
  uint64_t GetAcceptedColumnGap() const { return ra_buffer.Gap(); }

  //! The next [len] bytes where a prefetched head holds them in one pin,
  //! without moving past them; nullptr otherwise
  const_data_ptr_t Borrow(uint32_t len) {
    auto head = ra_buffer.Find(location, len);
    if (!head) {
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
    auto head = ra_buffer.Find(location);
    if (!head) {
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
    if (auto prefetch_buffer = ra_buffer.Find(location, len)) {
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
      auto prefetch_buffer_fallback = ra_buffer.Find(location, len);
      if (!prefetch_buffer_fallback) {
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
    ra_buffer.Fetch();
  }

  // Register a buffer for prefixing
  void RegisterPrefetch(idx_t pos, uint64_t len, bool can_merge = true) {
    if (can_merge) {
      ra_buffer.Register({pos, len});
    } else {
      ra_buffer.Add({pos, len});
    }
  }

  // Prevents any further merges
  void FinalizeRegistration() { ra_buffer.FinishRegistration(); }

  void ClearPrefetch() { ra_buffer.Clear(); }

  void Skip(idx_t skip_count) { location += skip_count; }

  bool HasPrefetch() const { return !ra_buffer.Empty(); }

  void SetLocation(idx_t location_p) { location = location_p; }

  idx_t GetLocation() const { return location; }

  optional_ptr<ReadHead> GetReadHead(idx_t pos) { return ra_buffer.Find(pos); }

  const std::vector<std::shared_ptr<ReadHead>>& GetReadHeads() const {
    return ra_buffer.Heads();
  }

  idx_t GetSize() const { return size; }

 private:
  QueryContext context;

  CachingFileHandle& file_handle;
  idx_t location{0};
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
