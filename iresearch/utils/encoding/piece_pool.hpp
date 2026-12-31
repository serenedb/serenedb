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

#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/encoding/pieces.hpp"

namespace irs::encoding {

class PiecePool {
 public:
  PiecePool() = default;
  PiecePool(const PiecePool&) = delete;
  PiecePool& operator=(const PiecePool&) = delete;

  size_t Size() const noexcept { return _sizes.size(); }

  size_t Uses() const noexcept { return _uses; }

  uint64_t Fingerprint() const noexcept { return _fingerprint; }

  void Add(const PieceList& pieces, std::span<uint32_t> ids);

  void SetLatest(PieceList pieces, std::vector<uint32_t> ids) {
    _latest = std::move(pieces);
    _latest_ids = std::move(ids);
    ++_uses;
  }

  const PieceList& Latest() const noexcept { return _latest; }
  std::span<const uint32_t> LatestIds() const noexcept { return _latest_ids; }

  void Write(Buffer& out) const;

 private:
  struct Key {
    const Piece& bytes;
    uint32_t size;
  };

  struct Group {
    uint32_t count;
    uint8_t size;
  };

  struct Hash {
    using is_transparent = void;

    size_t operator()(const Key& key) const noexcept;
    size_t operator()(uint32_t id) const noexcept;

    const PiecePool* pool;
  };

  struct Eq {
    using is_transparent = void;

    bool operator()(uint32_t a, uint32_t b) const noexcept { return a == b; }
    bool operator()(uint32_t id, const Key& key) const noexcept;

    const PiecePool* pool;
  };

  Buffer _bytes;
  std::vector<uint32_t> _starts;
  std::vector<uint8_t> _sizes;
  std::vector<Group> _groups;
  PieceList _latest;
  std::vector<uint32_t> _latest_ids;
  size_t _uses = 0;
  uint64_t _fingerprint = 0;
  containers::FlatHashSet<uint32_t, Hash, Eq> _ids{0, Hash{this}, Eq{this}};
};

class PoolView {
 public:
  struct Group {
    uint32_t first;
    uint32_t end;
    uint32_t start;
    uint8_t size;
  };

  void Open(PartCursor& in);

  size_t Size() const noexcept {
    return _groups.empty() ? 0 : _groups.back().end;
  }

  std::span<const Group> Groups() const noexcept { return _groups; }

  const byte_type* Bytes() const noexcept { return _bytes; }

 private:
  std::vector<Group> _groups;
  const byte_type* _bytes = nullptr;
};

}  // namespace irs::encoding
