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

#include <absl/synchronization/mutex.h>

#include <climits>
#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"

struct z_stream_s;
struct ZSTD_DCtx_s;
struct ZSTD_CCtx_s;
struct LZ4F_dctx_s;
struct LZ4F_cctx_s;
struct BrotliDecoderStateStruct;
struct BrotliEncoderStateStruct;

namespace duckdb {
namespace message {

class Writer;

}  // namespace message

class BlockStreamDecoder;

enum class BlockCodec : uint8_t {
  DEFLATE,
  GZIP,
  SNAPPY,
  ZSTD,
  LZ4,
  LZ4_FRAME,
  BROTLI,
  LZ4_HADOOP,
  ZLIB,
};

std::string_view BlockCodecName(BlockCodec codec);
std::optional<BlockCodec> ParseBlockCodecOption(
  const std::string& value, std::initializer_list<BlockCodec> allowed,
  std::string_view format);
int ParseBlockLevelOption(std::optional<BlockCodec> codec,
                          std::optional<int64_t> level);

constexpr idx_t MaxUncompressedLength(BlockCodec codec, idx_t compressed_size) {
  constexpr idx_t SNAPPY_COPY_BYTES = 3;
  constexpr idx_t SNAPPY_MAX_COPY = 64;
  constexpr idx_t ZSTD_BLOCK_BYTES = 4;
  constexpr idx_t ZSTD_MAX_BLOCK = 128 * 1024;
  constexpr idx_t DEFLATE_MAX_EXPANSION = 1032;
  constexpr idx_t LZ4_MAX_EXPANSION = 255;
  switch (codec) {
    case BlockCodec::SNAPPY:
      return (compressed_size / SNAPPY_COPY_BYTES + 1) * SNAPPY_MAX_COPY;
    case BlockCodec::ZSTD:
      return (compressed_size / ZSTD_BLOCK_BYTES + 1) * ZSTD_MAX_BLOCK;
    case BlockCodec::DEFLATE:
    case BlockCodec::GZIP:
    case BlockCodec::ZLIB:
      return compressed_size * DEFLATE_MAX_EXPANSION;
    case BlockCodec::LZ4:
    case BlockCodec::LZ4_FRAME:
    case BlockCodec::LZ4_HADOOP:
      return compressed_size * LZ4_MAX_EXPANSION;
    case BlockCodec::BROTLI:
      return NumericLimits<idx_t>::Maximum();
  }
  std::unreachable();
}

data_ptr_t GrowAllocatedData(Allocator& allocator, AllocatedData& data,
                             idx_t used, idx_t size, idx_t padding = 0);

struct ZstdFrame {
  idx_t compressed = 0;
  idx_t content = 0;
};

bool TryGetZstdFrame(const_data_ptr_t data, idx_t size, ZstdFrame& frame);
idx_t ZstdStreamInSize();
idx_t ZstdStreamOutSize();

class BlockDecompressor {
 public:
  bool TryDecompress(BlockCodec codec, const_data_ptr_t src, idx_t src_size,
                     data_ptr_t dst, idx_t dst_size, std::string& error);
  bool TryDecompress(BlockCodec codec, const_data_ptr_t src, idx_t src_size,
                     Allocator& allocator, idx_t padding, AllocatedData& out,
                     idx_t& size, std::string& error);

 private:
  class Output;

  bool Decompress(BlockCodec codec, const_data_ptr_t src, idx_t src_size,
                  Output& out, std::string& error);
  bool Stream(BlockCodec codec, const_data_ptr_t src, idx_t src_size,
              Output& out, std::string& error);
  bool Snappy(const_data_ptr_t src, idx_t src_size, Output& out,
              std::string& error);
  bool Zstd(const_data_ptr_t src, idx_t src_size, Output& out,
            std::string& error);
  bool Lz4(const_data_ptr_t src, idx_t src_size, Output& out,
           std::string& error);
  bool Lz4Hadoop(const_data_ptr_t src, idx_t src_size, Output& out,
                 std::string& error);
};

class BlockCompressor {
 public:
  static constexpr int DEFAULT_LEVEL = INT_MIN;

  static bool TakesLevel(BlockCodec codec);
  static int CheckLevel(BlockCodec codec, std::optional<int64_t> level);

  explicit BlockCompressor(BlockCodec codec, int level = DEFAULT_LEVEL);
  ~BlockCompressor();
  BlockCompressor(const BlockCompressor&) = delete;
  BlockCompressor& operator=(const BlockCompressor&) = delete;

  idx_t MaxCompressedSize(idx_t size);
  idx_t Compress(const_data_ptr_t src, idx_t size, data_ptr_t dst,
                 idx_t capacity);
  idx_t Compress(std::span<const std::span<const data_t>> inputs, bool finish,
                 data_ptr_t dst, idx_t capacity);
  idx_t CompressOrStore(const_data_ptr_t src, idx_t size, data_ptr_t dst,
                        idx_t capacity);

 private:
  z_stream_s& Zlib();
  void Deflate(std::span<const data_t> input, int flush, data_ptr_t dst,
               idx_t capacity, idx_t& written);
  idx_t TryCompressOne(std::span<const data_t> input, data_ptr_t dst,
                       idx_t capacity);
  idx_t Lz4Block(std::span<const data_t> input, data_ptr_t dst, idx_t capacity);

  friend class BlockStreamEncoder;

 private:
  const BlockCodec codec;
  const int level;
  std::unique_ptr<z_stream_s> zlib;
  ZSTD_CCtx_s* zstd = nullptr;
  LZ4F_cctx_s* lz4f = nullptr;
  irs::TrackedArray<data_t> lz4_state;
};

template<typename T>
class BlockCodecPool {
 public:
  class Lease {
   public:
    Lease(BlockCodecPool& pool_p, std::unique_ptr<T> item_p)
      : pool(pool_p), item(std::move(item_p)) {}
    ~Lease() { pool.Return(std::move(item)); }
    Lease(const Lease&) = delete;
    Lease& operator=(const Lease&) = delete;

    T& operator*() { return *item; }
    T* operator->() { return item.get(); }

   private:
    BlockCodecPool& pool;
    std::unique_ptr<T> item;
  };

  template<typename... ARGS>
  Lease Take(ARGS&&... args) {
    return TakeOr(
      [&] { return std::make_unique<T>(std::forward<ARGS>(args)...); });
  }

  template<typename CREATE>
  Lease TakeOr(CREATE&& create) {
    {
      absl::MutexLock guard(lock);
      if (!idle.empty()) {
        auto item = std::move(idle.back());
        idle.pop_back();
        return Lease(*this, std::move(item));
      }
    }
    return Lease(*this, create());
  }

 private:
  void Return(std::unique_ptr<T> item) {
    if (!item) {
      return;
    }
    absl::MutexLock guard(lock);
    idle.push_back(std::move(item));
  }

  absl::Mutex lock;
  std::vector<std::unique_ptr<T>> idle;
};

using BlockDecompressorPool = BlockCodecPool<BlockDecompressor>;

class BlockCompressorPool : public BlockCodecPool<BlockCompressor> {
 public:
  BlockCompressorPool(BlockCodec codec_p, int level_p)
    : codec(codec_p), level(level_p) {}

  BlockCodec Codec() const { return codec; }
  int Level() const { return level; }
  Lease Take() { return BlockCodecPool::Take(codec, level); }

 private:
  const BlockCodec codec;
  const int level;
};

class BlockStreamDecoder {
 public:
  explicit BlockStreamDecoder(BlockCodec codec);
  ~BlockStreamDecoder();
  BlockStreamDecoder(const BlockStreamDecoder&) = delete;
  BlockStreamDecoder& operator=(const BlockStreamDecoder&) = delete;

  void Reset();
  void IgnoreChecksums();
  void LimitWindow(int window_log);
  bool Decode(const_data_ptr_t& in, idx_t& in_size, data_ptr_t& out,
              idx_t& out_size, std::string& error);
  bool Started() const { return started; }
  bool InStream() const { return in_stream; }
  bool Ended() const { return ended; }

 private:
  bool Inflate(const_data_ptr_t& in, idx_t& in_size, data_ptr_t& out,
               idx_t& out_size, std::string& error);
  bool Zstd(const_data_ptr_t& in, idx_t& in_size, data_ptr_t& out,
            idx_t& out_size, std::string& error);
  bool Lz4Frame(const_data_ptr_t& in, idx_t& in_size, data_ptr_t& out,
                idx_t& out_size, std::string& error);
  bool Brotli(const_data_ptr_t& in, idx_t& in_size, data_ptr_t& out,
              idx_t& out_size, std::string& error);

 private:
  const BlockCodec codec;
  bool validate = true;
  bool started = false;
  bool in_stream = false;
  bool ended = false;
  std::unique_ptr<z_stream_s> zlib;
  ZSTD_DCtx_s* zstd = nullptr;
  LZ4F_dctx_s* lz4f = nullptr;
  BrotliDecoderStateStruct* brotli = nullptr;
};

class BlockStreamEncoder {
 public:
  BlockStreamEncoder(BlockCodec codec, int level);
  ~BlockStreamEncoder();
  BlockStreamEncoder(const BlockStreamEncoder&) = delete;
  BlockStreamEncoder& operator=(const BlockStreamEncoder&) = delete;

  void Encode(std::span<const data_t> input, bool finish, message::Writer& out);
  void EncodeAll(std::span<const data_t> input, message::Writer& out);

 private:
  void Deflate(std::span<const data_t> input, bool finish,
               message::Writer& out);
  void ZstdStream(std::span<const data_t> input, bool finish,
                  message::Writer& out);
  void BrotliStream(std::span<const data_t> input, bool finish,
                    message::Writer& out);
  void Lz4Stream(std::span<const data_t> input, bool finish,
                 message::Writer& out);
  void Lz4Update(std::span<const data_t> slice, bool stable,
                 message::Writer& out);

 private:
  const BlockCodec codec;
  bool lz4_started = false;
  const int level;
  BlockCompressor compressor;
  BrotliEncoderStateStruct* brotli = nullptr;
  idx_t lz4_out_size = 0;
  irs::TrackedArray<data_t> lz4_pending;
  idx_t lz4_pending_half = 0;
  idx_t lz4_pending_size = 0;
  irs::TrackedVector<data_t> snappy_pending;
};

}  // namespace duckdb
