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

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/numeric_utils.hpp>
#include <duckdb/common/query_context.hpp>
#include <duckdb/main/database.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/noncopyable.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ReleasedSegmentList {
 public:
  ReleasedSegmentList() noexcept
    : _names{GlobalAccount()}, _kinds{GlobalAccount()} {}

  size_t size() const noexcept { return _kinds.size(); }
  bool empty() const noexcept { return _kinds.empty(); }
  std::string_view Name(size_t i) const noexcept { return _names[i].AsView(); }
  uint8_t Kinds(size_t i) const noexcept { return _kinds[i]; }

  void Push(containers::OwnedString name, uint8_t kinds);
  void Append(ReleasedSegmentList&& other);
  void EraseIf(
    absl::FunctionRef<bool(std::string_view name, uint8_t kinds)> erase);

 private:
  containers::TrackedStrings _names;
  TrackedVector<uint8_t> _kinds;
};

class ReleasedSegments {
 public:
  using Released = absl::AnyInvocable<void() const noexcept>;
  using Dropped = absl::AnyInvocable<void(ReleasedSegmentList) noexcept>;

  void Acquire() noexcept { _held.fetch_add(1, std::memory_order_relaxed); }
  void Release(containers::OwnedString name, uint8_t kinds);

  ReleasedSegmentList Take();
  void Return(ReleasedSegmentList segments);
  bool Empty() const;
  void Close();
  void Drop(Dropped dropped);
  void OnRelease(Released released);

 private:
  std::atomic<uint64_t> _held{0};
  mutable absl::Mutex _mutex;
  ReleasedSegmentList _segments ABSL_GUARDED_BY(_mutex);
  std::shared_ptr<const Released> _released ABSL_GUARDED_BY(_mutex);
  Dropped _dropped ABSL_GUARDED_BY(_mutex);
  bool _closed ABSL_GUARDED_BY(_mutex) = false;
};

class FileTracker : private util::Noncopyable {
 public:
  explicit FileTracker(duckdb::FileSystem& fs, std::string_view root,
                       std::string_view name, uint8_t kinds = 0,
                       std::shared_ptr<ReleasedSegments> released = nullptr);
  ~FileTracker();

  duckdb::FileSystem& Fs() const noexcept { return _fs; }
  std::string_view Root() const noexcept { return _root; }
  std::string_view Name() const noexcept { return _name.View(); }
  uint8_t Kinds() const noexcept { return _kinds; }
  uint64_t Bytes() const noexcept { return _bytes; }
  const SegmentFileSizes& Files() const noexcept { return _files; }

  void Add(uint8_t kind) noexcept { _kinds |= kind; }
  void Closed(uint8_t kind, FileSizes sizes) noexcept {
    _files[KindIndex(kind)] = sizes;
    _bytes += sizes.file;
  }
  void Remove() noexcept;
  void Disown() noexcept { _kinds = 0; }

 private:
  duckdb::FileSystem& _fs;
  std::string _root;
  containers::OwnedString _name;
  std::shared_ptr<ReleasedSegments> _released;
  SegmentFileSizes _files;
  uint64_t _bytes = 0;
  uint8_t _kinds = 0;
};

duckdb::unique_ptr<duckdb::FileHandle> OpenWhole(duckdb::FileSystem& fs,
                                                 const std::string& path);

template<typename Bytes>
Bytes ReadWhole(duckdb::QueryContext context, duckdb::FileSystem& fs,
                const std::string& path,
                typename Bytes::allocator_type alloc = {}) {
  const auto handle = OpenWhole(fs, path);
  Bytes bytes(duckdb::NumericCast<size_t>(handle->GetFileSize()),
              typename Bytes::value_type{}, alloc);
  if (!bytes.empty()) {
    handle->Read(context, bytes.data(), bytes.size(), 0);
    return bytes;
  }
  typename Bytes::value_type buffer[4096];
  while (const auto read = handle->Read(context, buffer, sizeof(buffer))) {
    bytes.append(buffer, static_cast<size_t>(read));
  }
  return bytes;
}

inline constexpr std::string_view kReplacingSuffix = ".tmp";

void WriteWhole(duckdb::FileSystem& fs, const std::string& path,
                std::string_view content, bool durable);
void WriteWhole(duckdb::FileSystem& fs, const std::string& path,
                absl::FunctionRef<void(duckdb::FileHandle&)> write,
                bool durable);

bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      std::span<const std::string> names);
bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      const containers::TrackedStrings& names);

void RemoveReleased(duckdb::FileSystem& fs, std::string_view root,
                    ReleasedSegments& released);

}  // namespace irs
