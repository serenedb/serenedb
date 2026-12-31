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

Piece PiecePool::PieceAt(uint32_t id) const noexcept {
  Piece piece{};
  std::memcpy(&piece, _bytes.data() + _starts[id], _sizes[id]);
  return piece;
}

PieceList PiecePool::Latest() const {
  PieceList pieces;
  pieces.bytes.reserve(_latest.size());
  pieces.sizes.reserve(_latest.size());
  for (const uint32_t id : _latest) {
    pieces.Add(PieceAt(id), _sizes[id]);
  }
  return pieces;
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

void PoolView::Open(const byte_type* in) {
  _groups.resize(vread<uint64_t>(in));
  uint32_t id = 0;
  uint32_t start = 0;
  for (auto& group : _groups) {
    group.size = *in++;
    const auto count = vread<uint32_t>(in);
    group.first = id;
    group.start = start;
    id += count;
    start += count * group.size;
    group.end = id;
  }
  _bytes = in;
}

}  // namespace irs::encoding
