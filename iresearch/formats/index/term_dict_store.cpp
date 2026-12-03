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

#include "iresearch/formats/index/term_dict_store.hpp"

#include <limits>
#include <utility>

namespace irs::term_dict {

BlockStore::~BlockStore() {
  if (_reserved != 0) {
    _buffers->FreeReservedMemory(_reserved);
  }
}

void BlockStore::Open(const duckdb::InputFile* in,
                      duckdb::BufferManager& buffers) {
  _in = in;
  _buffers = &buffers;
  if (_in) {
    _base = _in->Data();
  }
}

const byte_type* BlockStore::CopyBlock(uint32_t block) const noexcept {
  const auto it = absl::c_lower_bound(
    _copies, block,
    [](const BlockCopy& copy, uint32_t value) { return copy.block < value; });
  if (it == _copies.end() || it->block != block) {
    return nullptr;
  }
  return reinterpret_cast<const byte_type*>(it->bytes.data());
}

void BlockStore::Finish() {
  if (!_base && _block_count != 0) {
    _in->Prefetch(BlockOffset(0), BlockOffset(_block_count) - BlockOffset(0));
  }
}

void BlockStore::Bind(TermsMeta& terms) {
  _block_count = terms.blocks;
  _first_page = terms.first_page;
  _blocks_end = terms.blocks_end;
  const auto blocks = _block_count;
  SDB_ASSERT(_in ? _blocks_end <= _in->GetSize() : _blocks_end == 0);
  if (terms.spans.size() > blocks) {
    Corrupted("block directory");
  }
  if (!terms.spans.empty()) {
    _pages.resize(size_t{blocks} + 1);
    uint64_t extra = 0;
    uint32_t next = 0;
    for (const auto& span : terms.spans) {
      if (span.extra == 0 || span.block >= blocks || span.block < next) {
        Corrupted("block directory");
      }
      for (; next <= span.block; ++next) {
        _pages[next] = static_cast<uint32_t>(next + extra);
      }
      extra += span.extra;
      if (extra + blocks > std::numeric_limits<uint32_t>::max()) {
        Corrupted("block directory");
      }
    }
    for (; next <= blocks; ++next) {
      _pages[next] = static_cast<uint32_t>(next + extra);
    }
  }
  if (blocks != 0 && (_first_page > _blocks_end / kPage ||
                      BlockOffset(blocks - 1) >= _blocks_end)) {
    Corrupted("block directory");
  }
  _copies = std::move(terms.copies);
  uint64_t copied = 0;
  for (const auto& copy : _copies) {
    if (copy.bytes.size() !=
        BlockOffset(copy.block + 1) - BlockOffset(copy.block)) {
      Corrupted("block copies");
    }
    copied += copy.bytes.capacity();
  }
  Account(_pages.capacity() * sizeof(uint32_t) +
          _copies.capacity() * sizeof(BlockCopy) + copied);
}

}  // namespace irs::term_dict
