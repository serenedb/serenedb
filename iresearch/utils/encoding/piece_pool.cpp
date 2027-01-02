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

#include "iresearch/utils/encoding/piece_pool.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/hash/stable_hash.h>

#include <algorithm>
#include <cstring>
#include <string_view>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::encoding {
namespace {

std::string_view ViewOf(const Piece& piece, size_t size) noexcept {
  return {reinterpret_cast<const char*>(&piece), size};
}

}  // namespace

size_t PiecePool::Hash::operator()(const Key& key) const noexcept {
  return absl::HashOf(ViewOf(key.bytes, key.size));
}

size_t PiecePool::Hash::operator()(uint32_t id) const noexcept {
  return absl::HashOf(std::string_view{
    reinterpret_cast<const char*>(pool->_bytes.data()) + pool->_starts[id],
    pool->_sizes[id]});
}

bool PiecePool::Eq::operator()(uint32_t id, const Key& key) const noexcept {
  return pool->_sizes[id] == key.size &&
         std::memcmp(pool->_bytes.data() + pool->_starts[id], &key.bytes,
                     key.size) == 0;
}

void PiecePool::Add(const PieceList& pieces, std::span<uint32_t> ids) {
  SDB_ASSERT(ids.size() == pieces.Size());
  std::vector<uint32_t> fresh;
  for (uint32_t i = 0; i != ids.size(); ++i) {
    const auto found = _ids.find(Key{pieces.bytes[i], pieces.sizes[i]});
    if (found != _ids.end()) {
      ids[i] = *found;
    } else {
      fresh.push_back(i);
    }
  }
  absl::c_sort(fresh, [&](uint32_t a, uint32_t b) {
    const uint32_t size = pieces.sizes[a];
    return size != pieces.sizes[b]
             ? size < pieces.sizes[b]
             : std::memcmp(&pieces.bytes[a], &pieces.bytes[b], size) < 0;
  });
  const size_t known = _bytes.size();
  for (size_t from = 0; from != fresh.size();) {
    const uint8_t size = pieces.sizes[fresh[from]];
    size_t to = from;
    for (; to != fresh.size() && pieces.sizes[fresh[to]] == size; ++to) {
      const uint32_t i = fresh[to];
      const auto id = static_cast<uint32_t>(_sizes.size());
      _starts.push_back(static_cast<uint32_t>(_bytes.size()));
      _sizes.push_back(size);
      std::memcpy(Grow(_bytes, size), &pieces.bytes[i], size);
      _ids.insert(id);
      ids[i] = id;
    }
    _groups.push_back({static_cast<uint32_t>(to - from), size});
    from = to;
  }
  if (!fresh.empty()) {
    _fingerprint = absl::StableHash(
      _fingerprint, _sizes.size(),
      std::string_view{reinterpret_cast<const char*>(_bytes.data()) + known,
                       _bytes.size() - known});
  }
}

void PiecePool::Write(Buffer& out) const {
  const auto put = [&](byte_type byte) { out.push_back(byte); };
  WriteVarint(_groups.size(), put);
  for (const auto& group : _groups) {
    put(group.size);
    WriteVarint(group.count, put);
  }
  out.insert(out.end(), _bytes.begin(), _bytes.end());
}

void PoolView::Open(PartCursor& in) {
  _groups.resize(in.CheckCount(in.ReadVarint()));
  uint32_t id = 0;
  uint64_t start = 0;
  for (auto& group : _groups) {
    group.size = in.ReadByte();
    group.first = id;
    group.start = static_cast<uint32_t>(start);
    const uint64_t count = in.ReadVarint();
    start += in.CheckCount(count) * group.size;
    CheckPart(group.size != 0 && start <= in.Remaining());
    id += static_cast<uint32_t>(count);
    group.end = id;
  }
  _bytes = in.Take(start);
}

}  // namespace irs::encoding
