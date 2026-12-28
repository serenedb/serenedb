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

#include <absl/functional/any_invocable.h>

#include <array>
#include <atomic>
#include <bit>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/hnsw/bases.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/oid.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"

namespace irs {

class SegmentDirectory {
 public:
  using RenumberType =
    absl::AnyInvocable<sdb::catalog::Oid(sdb::catalog::Oid) const>;

  SegmentDirectory(duckdb::FileSystem& fs, std::string root,
                   std::shared_ptr<ReleasedSegments> released,
                   std::shared_ptr<HnswBases> hnsw, bool pack,
                   RenumberType renumber = nullptr)
    : _fs{fs},
      _root{std::move(root)},
      _released{std::move(released)},
      _hnsw{std::move(hnsw)},
      _renumber{std::move(renumber)},
      _pack{pack} {
    SDB_ASSERT(_hnsw);
  }
  SegmentDirectory(const SegmentDirectory&) = delete;
  SegmentDirectory& operator=(const SegmentDirectory&) = delete;

  duckdb::FileSystem& Fs() const noexcept { return _fs; }
  std::string_view Root() const noexcept { return _root; }
  bool Pack() const noexcept { return _pack; }
  HnswBases& Hnsw() const noexcept { return *_hnsw; }
  const std::shared_ptr<ReleasedSegments>& Released() const noexcept {
    return _released;
  }
  std::optional<duckdb::RenumberType> Renumber() const noexcept {
    return _renumber ? std::optional<duckdb::RenumberType>{_renumber}
                     : std::nullopt;
  }

 private:
  duckdb::FileSystem& _fs;
  std::string _root;
  std::shared_ptr<ReleasedSegments> _released;
  std::shared_ptr<HnswBases> _hnsw;
  RenumberType _renumber;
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

  void Hold(size_t part) noexcept {
    [[maybe_unused]] const auto refs =
      _refs[part].fetch_add(1, std::memory_order_relaxed);
    SDB_ASSERT(refs != 0);
  }

  [[nodiscard]] bool Release(size_t part) noexcept {
    if (_refs[part].fetch_sub(1, std::memory_order_acq_rel) != 1) {
      return false;
    }
    if (_parts.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      delete this;
    }
    return true;
  }

 private:
  std::array<std::atomic<uint32_t>, kFileParts.size()> _refs{};
  std::atomic<uint32_t> _parts;
};

}  // namespace irs
