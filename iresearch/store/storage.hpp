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
#include <bit>
#include <cstdint>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/numeric_utils.hpp>
#include <iresearch/common/query_context.hpp>
#include <iresearch/main/database.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/noncopyable.hpp"

namespace irs {

struct ReleasedSegment {
  std::string name;
  uint8_t kinds = 0;
};

class ReleasedSegments {
 public:
  using Released = absl::AnyInvocable<void() const noexcept>;
  using Dropped = absl::AnyInvocable<void() noexcept>;

  void Acquire() noexcept { _held.fetch_add(1, std::memory_order_relaxed); }
  void Release(std::string name, uint8_t kinds);

  std::vector<ReleasedSegment> Take();
  void Return(std::vector<ReleasedSegment> segments);
  bool Empty() const;
  bool Closed() const;
  void Close();
  void Drop(Dropped dropped);
  void OnRelease(Released released);

 private:
  std::atomic<uint64_t> _held{0};
  mutable absl::Mutex _mutex;
  std::vector<ReleasedSegment> _segments ABSL_GUARDED_BY(_mutex);
  std::shared_ptr<const Released> _released ABSL_GUARDED_BY(_mutex);
  Dropped _dropped ABSL_GUARDED_BY(_mutex);
  bool _closed ABSL_GUARDED_BY(_mutex) = false;
};

class SegmentRegistry;

class SharedSegment : private util::Noncopyable {
 public:
  SharedSegment(std::shared_ptr<SegmentRegistry> registry, uint64_t number,
                uint8_t kinds)
    : _registry{std::move(registry)}, _number{number}, _kinds{kinds} {}
  ~SharedSegment();

  uint64_t Number() const noexcept { return _number; }
  uint8_t Kinds() const noexcept { return _kinds; }
  void Keep() noexcept { _keep.store(true, std::memory_order_relaxed); }
  uint64_t CacheId(uint64_t opened) noexcept {
    uint64_t adopted = 0;
    return _cache_id.compare_exchange_strong(adopted, opened,
                                             std::memory_order_relaxed)
             ? opened
             : adopted;
  }

 private:
  std::shared_ptr<SegmentRegistry> _registry;
  uint64_t _number;
  uint8_t _kinds;
  std::atomic_bool _keep{false};
  std::atomic<uint64_t> _cache_id{0};
};

class SegmentRegistry final
  : public std::enable_shared_from_this<SegmentRegistry>,
    private util::Noncopyable {
 public:
  using Released = absl::AnyInvocable<void() const noexcept>;

  std::shared_ptr<SharedSegment> Acquire(uint64_t number, uint8_t kinds);
  void Release(const SharedSegment& segment, uint8_t kinds) noexcept;

  std::vector<ReleasedSegment> Take();
  void Return(std::vector<ReleasedSegment> segments);
  bool Empty() const;
  void OnRelease(Released released);

 private:
  struct Live {
    const SharedSegment* segment = nullptr;
    std::weak_ptr<SharedSegment> weak;
  };

  static uint64_t PartKey(uint64_t number, uint8_t kinds) noexcept {
    return (number << 3) | static_cast<uint64_t>(std::countr_zero(kinds));
  }

  mutable absl::Mutex _mutex;
  containers::FlatHashMap<uint64_t, Live> _live ABSL_GUARDED_BY(_mutex);
  std::vector<ReleasedSegment> _segments ABSL_GUARDED_BY(_mutex);
  std::shared_ptr<const Released> _released ABSL_GUARDED_BY(_mutex);
};

class FileTracker : private util::Noncopyable {
 public:
  explicit FileTracker(duckdb::FileSystem& fs, std::string_view root,
                       std::string_view name, uint8_t kinds = 0,
                       std::shared_ptr<ReleasedSegments> released = nullptr,
                       std::shared_ptr<SegmentRegistry> registry = nullptr);
  ~FileTracker();

  duckdb::FileSystem& Fs() const noexcept { return _fs; }
  std::string_view Root() const noexcept { return _root; }
  std::string_view Name() const noexcept { return _name; }
  uint8_t Kinds() const noexcept {
    return _kinds.load(std::memory_order_relaxed);
  }
  uint64_t Bytes() const noexcept {
    return _bytes.load(std::memory_order_relaxed);
  }
  SegmentFiles Written(uint64_t id) const;

  void Add(uint8_t kind) noexcept {
    _kinds.fetch_or(kind, std::memory_order_relaxed);
  }
  void Closed(uint8_t kind, uint64_t size, std::string tag) noexcept {
    _files[KindIndex(kind)] = size;
    _tags[KindIndex(kind)] = std::move(tag);
    _bytes.fetch_add(size, std::memory_order_relaxed);
  }
  void Remove() noexcept;
  void Disown() noexcept { _kinds.store(0, std::memory_order_relaxed); }

 private:
  duckdb::FileSystem& _fs;
  std::string _root;
  std::string _name;
  std::shared_ptr<ReleasedSegments> _released;
  std::shared_ptr<SegmentRegistry> _registry;
  SegmentFileSizes _files{};
  SegmentFileTags _tags{};
  std::atomic<uint64_t> _bytes{0};
  std::atomic<uint8_t> _kinds{0};
};

std::unique_ptr<duckdb::FileHandle> OpenWhole(duckdb::FileSystem& fs,
                                              const std::string& path,
                                              bool missing_ok = false);

template<typename Bytes>
Bytes ReadWhole(duckdb::QueryContext context, duckdb::FileHandle& handle) {
  Bytes bytes(duckdb::NumericCast<size_t>(handle.GetFileSize()),
              typename Bytes::value_type{});
  if (!bytes.empty()) {
    handle.Read(context, bytes.data(), bytes.size(), 0);
    return bytes;
  }
  typename Bytes::value_type buffer[4096];
  while (const auto read = handle.Read(context, buffer, sizeof(buffer))) {
    bytes.append(buffer, static_cast<size_t>(read));
  }
  return bytes;
}

template<typename Bytes>
Bytes ReadWhole(duckdb::QueryContext context, duckdb::FileSystem& fs,
                const std::string& path) {
  return ReadWhole<Bytes>(context, *OpenWhole(fs, path));
}

template<typename Bytes>
std::optional<Bytes> TryReadWhole(duckdb::QueryContext context,
                                  duckdb::FileSystem& fs,
                                  const std::string& path) {
  const auto handle = OpenWhole(fs, path, true);
  if (!handle) {
    return std::nullopt;
  }
  return ReadWhole<Bytes>(context, *handle);
}

inline constexpr std::string_view kReplacingSuffix = ".tmp";

void WriteWhole(duckdb::FileSystem& fs, const std::string& path,
                std::string_view content, bool durable);
void WriteWhole(duckdb::FileSystem& fs, const std::string& path,
                absl::FunctionRef<void(duckdb::FileHandle&)> write,
                bool durable);

bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      std::span<const std::string> names);

void RemoveReleased(duckdb::FileSystem& fs, std::string_view root,
                    ReleasedSegments& released);

}  // namespace irs
