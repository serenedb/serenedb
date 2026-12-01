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

#include "iresearch/formats/column/codecs/bytes/zxc.hpp"

#include <zxc_buffer.h>
#include <zxc_constants.h>
#include <zxc_error.h>

#include <duckdb/common/exception.hpp>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::codecs {
namespace {

std::string_view ZxcDictionary(std::string_view dictionary) noexcept {
  return dictionary.size() > ZXC_DICT_SIZE_MAX
           ? dictionary.substr(dictionary.size() - ZXC_DICT_SIZE_MAX)
           : dictionary;
}

zxc_allocator_t ZxcMemory(TrackedAllocator<> alloc) noexcept {
  return {
    .alloc =
      [](void* opaque, size_t size, size_t alignment) {
        const TrackedAllocator<> alloc{*static_cast<LocalBudget*>(opaque)};
        return alignment ? TrackedAlignedMalloc(alloc, size, alignment)
                         : TrackedMalloc(alloc, size);
      },
    .free =
      [](void* opaque, void* p) {
        TrackedFree(TrackedAllocator<>{*static_cast<LocalBudget*>(opaque)}, p);
      },
    .opaque = &alloc.Budget(),
  };
}

[[noreturn]] void ThrowOutOfMemory(const char* what) {
  throw duckdb::OutOfMemoryException("zxc: cannot allocate %s", what);
}

template<typename T>
T* Created(T* created, const char* what) {
  if (!created) {
    ThrowOutOfMemory(what);
  }
  return created;
}

template<typename T>
T Checked(T rc) {
  if (rc == ZXC_ERROR_MEMORY) {
    ThrowOutOfMemory("its working memory");
  }
  return rc;
}

std::unique_ptr<zxc_cctx, ZxcFree> NewContext(TrackedAllocator<> alloc,
                                              uint8_t level) {
  level = EffectiveLevel<Zxc>(level);
  const auto memory = ZxcMemory(alloc);
  std::unique_ptr<zxc_cctx, ZxcFree> ctx{
    Created(zxc_create_cctx_advanced(&memory), "a compression context")};
  const auto rc = zxc_cctx_set_param(ctx.get(), ZXC_C_LEVEL, level);
  SDB_ENSURE(rc == ZXC_OK, "zxc: cannot set level ", level, ": ", rc);
  return ctx;
}

zxc_dctx* NewDecoder(TrackedAllocator<> alloc) {
  const auto memory = ZxcMemory(alloc);
  return Created(zxc_create_dctx_advanced(&memory), "a decompression context");
}

}  // namespace

Zxc::Compressor::Compressor(TrackedAllocator<> alloc, uint8_t level)
  : DictionaryCompressor{alloc, kDictionaryCap},
    _level{level},
    _ctx{NewContext(alloc, level)} {}

void Zxc::Compressor::Attach() {
  const auto bytes = ZxcDictionary(Dictionary());
  _attached = NewContext(Allocator(), _level);
  const auto rc = Checked(
    zxc_cctx_set_dict(_attached.get(), bytes.data(), bytes.size(), nullptr));
  SDB_ENSURE(rc == ZXC_OK, "zxc: cannot load a dictionary: ", rc);
}

size_t Zxc::Compressor::Compress(const char* src, size_t size, char* dst,
                                 size_t capacity) {
  if (Dictionary().empty() || size == 0 || size > ZXC_BLOCK_SIZE_MAX) {
    return Plain(src, size, dst, capacity);
  }
  const auto n =
    Checked(zxc_compress_block(_attached.get(), src, size, dst, capacity));
  SDB_ENSURE(n > 0, "zxc compression failed: ", n);
  return static_cast<size_t>(n);
}

size_t Zxc::Compressor::Plain(const char* src, size_t size, char* dst,
                              size_t capacity) {
  const auto n =
    Checked(zxc_compress_cctx(_ctx.get(), src, size, dst, capacity));
  SDB_ENSURE(n > 0, "zxc compression failed: ", n);
  return static_cast<size_t>(n);
}

Zxc::Decompressor::Decompressor(TrackedAllocator<> alloc)
  : DictionaryDecompressor{alloc}, _ctx{NewDecoder(alloc)} {}

bool Zxc::Decompressor::Decompress(const char* src, size_t size, char* dst,
                                   size_t raw_size) {
  const auto n =
    Checked(zxc_decompress_dctx(_ctx.get(), src, size, dst, raw_size));
  return n >= 0 && static_cast<size_t>(n) == raw_size;
}

std::string_view Zxc::Decompressor::Inflate(const char* src, size_t size,
                                            char* dst, size_t,
                                            size_t raw_size) {
  if (!HasDictionary() || raw_size == 0 || raw_size > ZXC_BLOCK_SIZE_MAX) {
    return Decompress(src, size, dst, raw_size)
             ? std::string_view{dst, raw_size}
             : std::string_view{};
  }
  if (!_blocks) {
    _blocks.reset(NewDecoder(Allocator()));
  }
  const auto capacity = zxc_decompress_block_bound(raw_size);
  auto* out = FrameAfterDictionary(capacity);
  const auto dictionary = ZxcDictionary(Dictionary());
  const auto referenced =
    zxc_dctx_ref_dict(_blocks.get(), dictionary.data(), dictionary.size());
  SDB_ASSERT(referenced == ZXC_OK);
  const auto n =
    Checked(zxc_decompress_block(_blocks.get(), src, size, out, capacity));
  return n >= 0 && static_cast<size_t>(n) == raw_size
           ? std::string_view{out, raw_size}
           : std::string_view{};
}

}  // namespace irs::codecs
