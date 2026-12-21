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

#include <array>
#include <atomic>
#include <bit>
#include <iresearch/common/file_system.hpp>
#include <iresearch/main/database.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"

namespace irs {

class SegmentDirectory {
 public:
  SegmentDirectory(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                   std::string root, std::shared_ptr<ReleasedSegments> released,
                   std::shared_ptr<HnswBases> hnsw, bool pack,
                   std::shared_ptr<SegmentRegistry> registry = nullptr)
    : _db{db},
      _fs{fs},
      _root{std::move(root)},
      _released{std::move(released)},
      _registry{std::move(registry)},
      _hnsw{std::move(hnsw)},
      _pack{pack} {
    SDB_ASSERT(_hnsw);
    SDB_ASSERT(!_registry || _released);
  }
  SegmentDirectory(const SegmentDirectory&) = delete;
  SegmentDirectory& operator=(const SegmentDirectory&) = delete;

  duckdb::DatabaseInstance& Db() const noexcept { return _db; }
  duckdb::FileSystem& Fs() const noexcept { return _fs; }
  std::string_view Root() const noexcept { return _root; }
  bool Pack() const noexcept { return _pack; }
  HnswBases& Hnsw() const noexcept { return *_hnsw; }
  const std::shared_ptr<ReleasedSegments>& Released() const noexcept {
    return _released;
  }
  const std::shared_ptr<SegmentRegistry>& Registry() const noexcept {
    return _registry;
  }

 private:
  duckdb::DatabaseInstance& _db;
  duckdb::FileSystem& _fs;
  std::string _root;
  std::shared_ptr<ReleasedSegments> _released;
  std::shared_ptr<SegmentRegistry> _registry;
  std::shared_ptr<HnswBases> _hnsw;
  bool _pack;
};

class SegmentPartRefs {
 public:
  explicit SegmentPartRefs(uint8_t parts) noexcept
    : _parts{static_cast<uint32_t>(std::popcount(parts))} {
    ForEachSetBit(parts, [&](uint32_t part) {
      _refs[part].store(1, std::memory_order_relaxed);
    });
  }
  SegmentPartRefs(const SegmentPartRefs&) = delete;
  SegmentPartRefs& operator=(const SegmentPartRefs&) = delete;

  struct Released {
    bool last = false;
    std::shared_ptr<SharedSegment> shared;
  };

  void Share(size_t part, std::shared_ptr<SharedSegment> shared) noexcept {
    _shared[part] = std::move(shared);
  }

  void Hold(size_t part) noexcept {
    [[maybe_unused]] const auto refs =
      _refs[part].fetch_add(1, std::memory_order_relaxed);
    SDB_ASSERT(refs != 0);
  }

  [[nodiscard]] Released Release(size_t part) noexcept {
    if (_refs[part].fetch_sub(1, std::memory_order_acq_rel) != 1) {
      return {};
    }
    Released released{.last = true, .shared = std::move(_shared[part])};
    if (_parts.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      delete this;
    }
    return released;
  }

  uint64_t CacheId(size_t part, uint64_t opened) const noexcept {
    return _shared[part] ? _shared[part]->CacheId(opened) : opened;
  }

 private:
  std::array<std::atomic<uint32_t>, kFileParts.size()> _refs{};
  std::atomic<uint32_t> _parts;
  std::array<std::shared_ptr<SharedSegment>, kFileParts.size()> _shared;
};

}  // namespace irs
