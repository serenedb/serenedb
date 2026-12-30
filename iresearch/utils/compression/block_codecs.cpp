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

#include "iresearch/utils/compression/block_codecs.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "brotli/decode.h"
#include "brotli/encode.h"
#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#define LZ4_STATIC_LINKING_ONLY
#define LZ4F_STATIC_LINKING_ONLY
#define LZ4_HC_STATIC_LINKING_ONLY
#include <zlib.h>

#include <limits>

#include "lz4.h"
#include "lz4frame.h"
#include "lz4hc.h"
#include "snappy.h"
#include "zstd.h"

namespace duckdb {
namespace {

constexpr idx_t MIN_GROWN_BYTES = 64 * 1024;
constexpr idx_t DEFLATE_FLUSH_BYTES = 16;
constexpr int GZIP_WINDOW_BITS = MAX_WBITS + 16;
constexpr int DEFLATE_MEMORY_LEVEL = 8;
constexpr int BROTLI_WRITE_QUALITY = 8;

uInt StreamStep(idx_t size) {
  return UnsafeNumericCast<uInt>(
    std::min<idx_t>(size, std::numeric_limits<uInt>::max()));
}

struct LevelRange {
  const char* codec;
  int minimum;
  int maximum;
};

bool TryGetLevelRange(BlockCodec codec, LevelRange& range) {
  switch (codec) {
    case BlockCodec::DEFLATE:
      range = {"deflate", Z_NO_COMPRESSION, Z_BEST_COMPRESSION};
      return true;
    case BlockCodec::GZIP:
      range = {"gzip", Z_NO_COMPRESSION, Z_BEST_COMPRESSION};
      return true;
    case BlockCodec::ZLIB:
      range = {"zlib", Z_NO_COMPRESSION, Z_BEST_COMPRESSION};
      return true;
    case BlockCodec::ZSTD:
      range = {"zstd", ZSTD_minCLevel(), ZSTD_maxCLevel()};
      return true;
    case BlockCodec::LZ4:
    case BlockCodec::LZ4_FRAME:
      range = {"lz4", 1 - LZ4_ACCELERATION_MAX, LZ4HC_CLEVEL_MAX};
      return true;
    case BlockCodec::BROTLI:
      range = {"brotli", BROTLI_MIN_QUALITY, BROTLI_MAX_QUALITY};
      return true;
    default:
      return false;
  }
}

int ZlibWindowBits(BlockCodec codec) {
  return codec == BlockCodec::GZIP   ? GZIP_WINDOW_BITS
         : codec == BlockCodec::ZLIB ? MAX_WBITS
                                     : -MAX_WBITS;
}

LZ4F_preferences_t Lz4FramePreferences(int level) {
  LZ4F_preferences_t preferences;
  memset(&preferences, 0, sizeof(preferences));
  preferences.compressionLevel =
    level == BlockCompressor::DEFAULT_LEVEL ? 0 : level;
  return preferences;
}

bool TryLz4HadoopFrames(const_data_ptr_t src, idx_t src_size, data_ptr_t dst,
                        idx_t room, idx_t& produced) {
  produced = 0;
  while (src_size >= 2 * sizeof(uint32_t)) {
    const uint32_t decompressed = absl::big_endian::Load32(src);
    const uint32_t compressed =
      absl::big_endian::Load32(src + sizeof(uint32_t));
    src += 2 * sizeof(uint32_t);
    src_size -= 2 * sizeof(uint32_t);
    if (compressed > src_size || decompressed > room - produced ||
        std::max(compressed, decompressed) >
          static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
      return false;
    }
    if (LZ4_decompress_safe(
          const_char_ptr_cast(src), char_ptr_cast(dst + produced),
          static_cast<int>(compressed),
          static_cast<int>(decompressed)) != static_cast<int>(decompressed)) {
      return false;
    }
    src += compressed;
    src_size -= compressed;
    produced += decompressed;
  }
  return src_size == 0;
}

}  // namespace

data_ptr_t GrowAllocatedData(Allocator& allocator, AllocatedData& data,
                             idx_t used, idx_t size, idx_t padding) {
  size += padding;
  if (data.GetSize() < size) {
    if (used) {
      data.Reallocate(size);
    } else {
      data.Reset();
      data = allocator.Allocate(size);
    }
  }
  return data.get();
}

bool TryGetZstdFrame(const_data_ptr_t data, idx_t size, ZstdFrame& frame) {
  const auto content = ZSTD_getFrameContentSize(data, size);
  if (content == ZSTD_CONTENTSIZE_UNKNOWN ||
      content == ZSTD_CONTENTSIZE_ERROR) {
    return false;
  }
  const auto compressed = ZSTD_findFrameCompressedSize(data, size);
  if (ZSTD_isError(compressed)) {
    return false;
  }
  frame.compressed = compressed;
  frame.content = content;
  return true;
}

idx_t ZstdStreamInSize() { return ZSTD_DStreamInSize(); }

idx_t ZstdStreamOutSize() { return ZSTD_DStreamOutSize(); }

class BlockDecompressor::Output {
 public:
  Output(data_ptr_t data_p, idx_t capacity_p)
    : data(data_p), capacity(capacity_p) {}
  Output(Allocator& allocator_p, AllocatedData& owned_p, idx_t padding_p)
    : allocator(&allocator_p), owned(&owned_p), padding(padding_p) {}

  bool Fixed() const { return !allocator; }
  data_ptr_t Position() const { return data + used; }
  idx_t Room() const { return capacity - used; }
  idx_t Used() const { return used; }
  void Advance(idx_t count) { used += count; }
  void Expect(idx_t size) {
    if (allocator) {
      Reserve(size);
    }
  }
  bool Grow() {
    if (!allocator) {
      return false;
    }
    Reserve(std::max(capacity, MIN_GROWN_BYTES));
    return true;
  }
  void Finish() {
    Reserve(0);
    memset(data + used, 0, padding);
  }

 private:
  void Reserve(idx_t more) {
    data = GrowAllocatedData(*allocator, *owned, used, used + more, padding);
    capacity = owned->GetSize() - padding;
  }

 private:
  Allocator* allocator = nullptr;
  AllocatedData* owned = nullptr;
  idx_t padding = 0;
  data_ptr_t data = nullptr;
  idx_t capacity = 0;
  idx_t used = 0;
};

namespace {

struct ThreadDecompressor {
  ~ThreadDecompressor() {
    if (zstd) {
      ZSTD_freeDCtx(zstd);
    }
  }

  ZSTD_DCtx* zstd = nullptr;
  std::unique_ptr<BlockStreamDecoder> stream;
  BlockCodec stream_codec = BlockCodec::GZIP;
};

ThreadDecompressor& DecompressorState() {
  thread_local ThreadDecompressor state;
  return state;
}

}  // namespace

bool BlockDecompressor::TryDecompress(BlockCodec codec, const_data_ptr_t src,
                                      idx_t src_size, data_ptr_t dst,
                                      idx_t dst_size, std::string& error) {
  Output out(dst, dst_size);
  if (!Decompress(codec, src, src_size, out, error)) {
    return false;
  }
  if (out.Used() != dst_size) {
    error = absl::StrCat("the data decompresses to ", out.Used(),
                         " bytes instead of ", dst_size);
    return false;
  }
  return true;
}

bool BlockDecompressor::TryDecompress(BlockCodec codec, const_data_ptr_t src,
                                      idx_t src_size, Allocator& allocator,
                                      idx_t padding, AllocatedData& out_data,
                                      idx_t& size, std::string& error) {
  Output out(allocator, out_data, padding);
  if (!Decompress(codec, src, src_size, out, error)) {
    return false;
  }
  out.Finish();
  size = out.Used();
  return true;
}

bool BlockDecompressor::Decompress(BlockCodec codec, const_data_ptr_t src,
                                   idx_t src_size, Output& out,
                                   std::string& error) {
  switch (codec) {
    case BlockCodec::SNAPPY:
      return Snappy(src, src_size, out, error);
    case BlockCodec::ZSTD:
      return Zstd(src, src_size, out, error);
    case BlockCodec::LZ4:
      return Lz4(src, src_size, out, error);
    case BlockCodec::LZ4_HADOOP:
      return Lz4Hadoop(src, src_size, out, error);
    case BlockCodec::DEFLATE:
    case BlockCodec::GZIP:
    case BlockCodec::ZLIB:
    case BlockCodec::LZ4_FRAME:
    case BlockCodec::BROTLI:
      return Stream(codec, src, src_size, out, error);
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Unknown block codec"));
}

bool BlockDecompressor::Stream(BlockCodec codec, const_data_ptr_t src,
                               idx_t src_size, Output& out,
                               std::string& error) {
  auto& state = DecompressorState();
  if (!state.stream || state.stream_codec != codec) {
    state.stream = std::make_unique<BlockStreamDecoder>(codec);
    state.stream_codec = codec;
  } else {
    state.stream->Reset();
  }
  auto& stream = *state.stream;
  out.Expect(std::max(src_size * 4, MIN_GROWN_BYTES));
  while (true) {
    auto position = out.Position();
    const auto room = out.Room();
    auto left = room;
    if (!stream.Decode(src, src_size, position, left, error)) {
      return false;
    }
    out.Advance(room - left);
    if (stream.Ended() || (src_size == 0 && !stream.InStream())) {
      return true;
    }
    if (left != 0 || (src_size == 0 && out.Fixed())) {
      error = "the compressed data ends early";
      return false;
    }
    if (!out.Grow()) {
      error = absl::StrCat("the data decompresses to more than ", out.Used(),
                           " bytes");
      return false;
    }
  }
}

bool BlockDecompressor::Snappy(const_data_ptr_t src, idx_t src_size,
                               Output& out, std::string& error) {
  size_t length;
  if (!snappy::GetUncompressedLength(const_char_ptr_cast(src), src_size,
                                     &length) ||
      length > MaxUncompressedLength(BlockCodec::SNAPPY, src_size)) {
    error = "invalid uncompressed length";
    return false;
  }
  out.Expect(length);
  if (out.Room() < length) {
    error = absl::StrCat("the data decompresses to ", length,
                         " bytes instead of ", out.Room());
    return false;
  }
  if (!snappy::RawUncompress(const_char_ptr_cast(src), src_size,
                             char_ptr_cast(out.Position()))) {
    error = "invalid compressed data";
    return false;
  }
  out.Advance(length);
  return true;
}

bool BlockDecompressor::Zstd(const_data_ptr_t src, idx_t src_size, Output& out,
                             std::string& error) {
  auto& state = DecompressorState();
  if (!state.zstd) {
    state.zstd = ZSTD_createDCtx();
    if (!state.zstd) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                      ERR_MSG("Failed to allocate the zstd decoder",
                              irs::pg::kOutOfMemoryAdvice));
    }
  }
  if (out.Fixed()) {
    const auto ret = ZSTD_decompressDCtx(state.zstd, out.Position(), out.Room(),
                                         src, src_size);
    if (ZSTD_isError(ret)) {
      error = ZSTD_getErrorName(ret);
      return false;
    }
    out.Advance(ret);
    return true;
  }
  const auto known = ZSTD_getFrameContentSize(src, src_size);
  if (known <= MaxUncompressedLength(BlockCodec::ZSTD, src_size)) {
    out.Expect(std::max<idx_t>(known, 1));
  }
  return Stream(BlockCodec::ZSTD, src, src_size, out, error);
}

bool BlockDecompressor::Lz4(const_data_ptr_t src, idx_t src_size, Output& out,
                            std::string& error) {
  if (!out.Fixed()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "An LZ4 block decompresses only into a buffer of its known size"));
  }
  if (src_size > std::numeric_limits<int32_t>::max() ||
      out.Room() > std::numeric_limits<int32_t>::max()) {
    error = "the block is larger than LZ4 supports";
    return false;
  }
  const auto ret = LZ4_decompress_safe(
    const_char_ptr_cast(src), char_ptr_cast(out.Position()),
    NumericCast<int>(src_size), NumericCast<int>(out.Room()));
  if (ret < 0) {
    error = "invalid compressed data";
    return false;
  }
  out.Advance(NumericCast<idx_t>(ret));
  return true;
}

bool BlockDecompressor::Lz4Hadoop(const_data_ptr_t src, idx_t src_size,
                                  Output& out, std::string& error) {
  idx_t produced;
  if (out.Fixed() &&
      TryLz4HadoopFrames(src, src_size, out.Position(), out.Room(), produced)) {
    out.Advance(produced);
    return true;
  }
  return Lz4(src, src_size, out, error);
}

namespace {

struct BlockCodecName {
  const char* name;
  BlockCodec codec;
};

constexpr BlockCodecName BLOCK_CODEC_NAMES[] = {
  {"gzip", BlockCodec::GZIP},           {"deflate", BlockCodec::DEFLATE},
  {"snappy", BlockCodec::SNAPPY},       {"zstd", BlockCodec::ZSTD},
  {"zstandard", BlockCodec::ZSTD},      {"lz4_raw", BlockCodec::LZ4},
  {"lz4_frame", BlockCodec::LZ4_FRAME}, {"lz4", BlockCodec::LZ4},
  {"lz4", BlockCodec::LZ4_FRAME},       {"brotli", BlockCodec::BROTLI}};

}  // namespace

std::optional<BlockCodec> ParseBlockCodecOption(
  const std::string& value, std::initializer_list<BlockCodec> allowed,
  std::string_view format) {
  const FileCompressionType compression(value);
  if (compression.IsUncompressed()) {
    return std::nullopt;
  }
  const auto& name = compression.ToString();
  for (const auto& entry : BLOCK_CODEC_NAMES) {
    if (name == entry.name && absl::c_linear_search(allowed, entry.codec)) {
      return entry.codec;
    }
  }
  std::vector<std::string_view> names{"uncompressed"};
  for (const auto codec : allowed) {
    for (const auto& entry : BLOCK_CODEC_NAMES) {
      if (entry.codec == codec && !absl::c_linear_search(names, entry.name)) {
        names.emplace_back(entry.name);
      }
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Unsupported COMPRESSION '", value, "' for ", format,
                          ", expected one of: ", absl::StrJoin(names, ", ")));
}

int ParseBlockLevelOption(std::optional<BlockCodec> codec,
                          std::optional<int64_t> level) {
  if (!level) {
    return BlockCompressor::DEFAULT_LEVEL;
  }
  if (!codec || !BlockCompressor::TakesLevel(*codec)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("COMPRESSION_LEVEL is only supported for the deflate, gzip, "
              "zstd, lz4 and brotli compressions"));
  }
  return BlockCompressor::CheckLevel(*codec, level);
}

bool BlockCompressor::TakesLevel(BlockCodec codec) {
  LevelRange range;
  return TryGetLevelRange(codec, range);
}

int BlockCompressor::CheckLevel(BlockCodec codec,
                                std::optional<int64_t> level) {
  if (!level) {
    return DEFAULT_LEVEL;
  }
  LevelRange range;
  if (!TryGetLevelRange(codec, range)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("This block codec takes no compression level"));
  }
  if (*level < range.minimum || *level > range.maximum) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Compression level for ", range.codec, " must be between ",
              range.minimum, " and ", range.maximum));
  }
  return static_cast<int>(*level);
}

namespace {

std::unique_ptr<z_stream> CreateDeflater(BlockCodec codec, int level) {
  auto stream = std::make_unique<z_stream>();
  memset(stream.get(), 0, sizeof(z_stream));
  if (deflateInit2(
        stream.get(),
        level == BlockCompressor::DEFAULT_LEVEL ? Z_DEFAULT_COMPRESSION : level,
        Z_DEFLATED, ZlibWindowBits(codec), DEFLATE_MEMORY_LEVEL,
        Z_DEFAULT_STRATEGY) != Z_OK) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to initialize the zlib encoder at level ", level));
  }
  return stream;
}

ZSTD_CCtx_s* CreateZstdEncoder(int level) {
  auto context = ZSTD_createCCtx();
  if (!context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                    ERR_MSG("Failed to allocate the zstd encoder",
                            irs::pg::kOutOfMemoryAdvice));
  }
  ZSTD_CCtx_setParameter(
    context, ZSTD_c_compressionLevel,
    level == BlockCompressor::DEFAULT_LEVEL ? ZSTD_CLEVEL_DEFAULT : level);
  return context;
}

LZ4F_cctx_s* CreateLz4FrameEncoder() {
  LZ4F_cctx_s* context = nullptr;
  if (LZ4F_isError(LZ4F_createCompressionContext(&context, LZ4F_VERSION))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                    ERR_MSG("Failed to allocate the LZ4 frame encoder",
                            irs::pg::kOutOfMemoryAdvice));
  }
  return context;
}

void FreeEncoders(std::unique_ptr<z_stream>& zlib, ZSTD_CCtx_s* zstd,
                  LZ4F_cctx_s* lz4f) {
  if (zlib) {
    deflateEnd(zlib.get());
  }
  if (zstd) {
    ZSTD_freeCCtx(zstd);
  }
  if (lz4f) {
    LZ4F_freeCompressionContext(lz4f);
  }
}

}  // namespace

BlockCompressor::BlockCompressor(BlockCodec codec_p, int level_p)
  : codec(codec_p), level(level_p) {
  switch (codec) {
    case BlockCodec::ZSTD:
      zstd = CreateZstdEncoder(level);
      break;
    case BlockCodec::LZ4_FRAME:
      lz4f = CreateLz4FrameEncoder();
      break;
    default:
      break;
  }
}

BlockCompressor::~BlockCompressor() { FreeEncoders(zlib, zstd, lz4f); }

z_stream& BlockCompressor::Zlib() {
  if (!zlib) {
    zlib = CreateDeflater(codec, level);
  }
  return *zlib;
}

idx_t BlockCompressor::MaxCompressedSize(idx_t size) {
  switch (codec) {
    case BlockCodec::DEFLATE:
    case BlockCodec::GZIP:
    case BlockCodec::ZLIB:
      return deflateBound(&Zlib(), UnsafeNumericCast<uLong>(size)) +
             DEFLATE_FLUSH_BYTES;
    case BlockCodec::SNAPPY:
      return snappy::MaxCompressedLength(size);
    case BlockCodec::ZSTD:
      return ZSTD_compressBound(size);
    case BlockCodec::LZ4:
      if (size > LZ4_MAX_INPUT_SIZE) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
          ERR_MSG("A block of ", size, " bytes is larger than LZ4 compresses"));
      }
      return NumericCast<idx_t>(LZ4_compressBound(NumericCast<int>(size)));
    case BlockCodec::LZ4_FRAME: {
      const auto preferences = Lz4FramePreferences(level);
      return LZ4F_compressFrameBound(size, &preferences);
    }
    case BlockCodec::BROTLI: {
      const auto bound = BrotliEncoderMaxCompressedSize(size);
      if (bound == 0 && size > 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        ERR_MSG("A block of ", size,
                                " bytes is larger than Brotli compresses"));
      }
      return bound;
    }
    case BlockCodec::LZ4_HADOOP:
      break;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Unknown block codec"));
}

idx_t BlockCompressor::Compress(const_data_ptr_t src, idx_t size,
                                data_ptr_t dst, idx_t capacity) {
  const std::span<const data_t> input(src, size);
  return Compress(std::span<const std::span<const data_t>>(&input, 1), true,
                  dst, capacity);
}

idx_t BlockCompressor::Compress(std::span<const std::span<const data_t>> inputs,
                                bool finish, data_ptr_t dst, idx_t capacity) {
  if (codec == BlockCodec::DEFLATE || codec == BlockCodec::GZIP ||
      codec == BlockCodec::ZLIB) {
    auto& stream = Zlib();
    if (deflateReset(&stream) != Z_OK) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to reset the zlib encoder"));
    }
    const auto flush = finish ? Z_FINISH : Z_SYNC_FLUSH;
    idx_t written = 0;
    for (idx_t i = 0; i < inputs.size(); i++) {
      Deflate(inputs[i], i + 1 == inputs.size() ? flush : Z_NO_FLUSH, dst,
              capacity, written);
    }
    if (inputs.empty()) {
      Deflate({}, flush, dst, capacity, written);
    }
    return written;
  }
  if (!finish) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Only a deflate block can end without finishing its stream"));
  }
  if (inputs.size() <= 1) {
    const auto written = TryCompressOne(
      inputs.empty() ? std::span<const data_t>() : inputs[0], dst, capacity);
    if (written == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("A block exceeds its compressed size bound"));
    }
    return written;
  }
  if (codec != BlockCodec::ZSTD) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("This block codec compresses one input at a time"));
  }
  idx_t total = 0;
  for (auto& input : inputs) {
    total += input.size();
  }
  ZSTD_CCtx_reset(zstd, ZSTD_reset_session_only);
  ZSTD_CCtx_setPledgedSrcSize(zstd, total);
  ZSTD_outBuffer output{dst, capacity, 0};
  for (idx_t i = 0; i < inputs.size(); i++) {
    ZSTD_inBuffer input{inputs[i].data(), inputs[i].size(), 0};
    const auto mode = i + 1 == inputs.size() ? ZSTD_e_end : ZSTD_e_continue;
    while (true) {
      const auto remaining = ZSTD_compressStream2(zstd, &output, &input, mode);
      if (ZSTD_isError(remaining)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to compress a zstd block: ",
                                ZSTD_getErrorName(remaining)));
      }
      if (mode == ZSTD_e_end ? remaining == 0 : input.pos == input.size) {
        break;
      }
      if (output.pos == output.size) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("A zstd block exceeds its compressed size bound"));
      }
    }
  }
  return output.pos;
}

void BlockCompressor::Deflate(std::span<const data_t> input, int flush,
                              data_ptr_t dst, idx_t capacity, idx_t& written) {
  auto& stream = *zlib;
  auto data = input.data();
  auto remaining = input.size();
  while (true) {
    const auto step =
      std::min<idx_t>(remaining, std::numeric_limits<uInt>::max());
    const auto last = step == remaining;
    stream.next_in = data;
    stream.avail_in = UnsafeNumericCast<uInt>(step);
    do {
      const auto room = StreamStep(capacity - written);
      if (room == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("A deflate block exceeds its compressed size bound"));
      }
      stream.next_out = dst + written;
      stream.avail_out = room;
      const auto result = deflate(&stream, last ? flush : Z_NO_FLUSH);
      if (result != Z_OK && result != Z_BUF_ERROR && result != Z_STREAM_END) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to compress a deflate block"));
      }
      written += room - stream.avail_out;
    } while (stream.avail_in > 0 || stream.avail_out == 0);
    data += step;
    remaining -= step;
    if (last) {
      return;
    }
  }
}

idx_t BlockCompressor::CompressOrStore(const_data_ptr_t src, idx_t size,
                                       data_ptr_t dst, idx_t capacity) {
  D_ASSERT(capacity >= size);
  idx_t written;
  if (codec == BlockCodec::DEFLATE || codec == BlockCodec::GZIP ||
      codec == BlockCodec::ZLIB) {
    written = capacity >= MaxCompressedSize(size)
                ? Compress(src, size, dst, capacity)
                : 0;
  } else {
    written = TryCompressOne({src, size}, dst, capacity);
  }
  if (written == 0 || written >= size) {
    memcpy(dst, src, size);
    return size;
  }
  return written;
}

idx_t BlockCompressor::Lz4Block(std::span<const data_t> input, data_ptr_t dst,
                                idx_t capacity) {
  const auto source = const_char_ptr_cast(input.data());
  const auto source_size = NumericCast<int>(input.size());
  const auto room = NumericCast<int>(
    std::min<idx_t>(capacity, std::numeric_limits<int32_t>::max()));
  const int lz4_level = level == DEFAULT_LEVEL ? 0 : level;
  const bool high = lz4_level >= LZ4HC_CLEVEL_MIN;
  if (!lz4_state) {
    const idx_t size =
      high ? LZ4_STREAMHC_EXTSIZE : NumericCast<idx_t>(LZ4_sizeofState());
    lz4_state = irs::MakeTrackedArrayForOverwrite<data_t>(size);
    const auto initialized =
      high ? static_cast<void*>(LZ4_initStreamHC(lz4_state.get(), size))
           : static_cast<void*>(LZ4_initStream(lz4_state.get(), size));
    if (!initialized) {
      lz4_state.reset();
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to initialize the LZ4 encoder"));
    }
  }
  const auto written =
    high ? LZ4_compress_HC_extStateHC_fastReset(lz4_state.get(), source,
                                                char_ptr_cast(dst), source_size,
                                                room, lz4_level)
         : LZ4_compress_fast_extState_fastReset(
             lz4_state.get(), source, char_ptr_cast(dst), source_size, room,
             lz4_level < 0 ? 1 - lz4_level : 1);
  return written > 0 ? NumericCast<idx_t>(written) : 0;
}

idx_t BlockCompressor::TryCompressOne(std::span<const data_t> input,
                                      data_ptr_t dst, idx_t capacity) {
  switch (codec) {
    case BlockCodec::SNAPPY: {
      if (capacity < snappy::MaxCompressedLength(input.size())) {
        return 0;
      }
      size_t length;
      snappy::RawCompress(const_char_ptr_cast(input.data()), input.size(),
                          char_ptr_cast(dst), &length);
      return length;
    }
    case BlockCodec::ZSTD: {
      const auto written =
        ZSTD_compress2(zstd, dst, capacity, input.data(), input.size());
      if (ZSTD_isError(written)) {
        if (ZSTD_getErrorCode(written) == ZSTD_error_dstSize_tooSmall) {
          return 0;
        }
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to compress a zstd block: ",
                                ZSTD_getErrorName(written)));
      }
      return written;
    }
    case BlockCodec::LZ4:
      if (input.size() > LZ4_MAX_INPUT_SIZE) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        ERR_MSG("A block of ", input.size(),
                                " bytes is larger than LZ4 compresses"));
      }
      return Lz4Block(input, dst, capacity);
    case BlockCodec::LZ4_FRAME: {
      const auto preferences = Lz4FramePreferences(level);
      const auto written = LZ4F_compressFrame_usingCDict(
        lz4f, dst, capacity, input.data(), input.size(), nullptr, &preferences);
      if (LZ4F_isError(written)) {
        if (LZ4F_getErrorCode(written) == LZ4F_ERROR_dstMaxSize_tooSmall) {
          return 0;
        }
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to compress an LZ4 frame: ",
                                LZ4F_getErrorName(written)));
      }
      return written;
    }
    case BlockCodec::BROTLI: {
      size_t length = capacity;
      if (!BrotliEncoderCompress(
            level == DEFAULT_LEVEL ? BROTLI_WRITE_QUALITY : level,
            BROTLI_DEFAULT_WINDOW, BROTLI_DEFAULT_MODE, input.size(),
            input.data(), &length, dst)) {
        return 0;
      }
      return length;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown block codec"));
  }
}

namespace {

constexpr idx_t STREAM_OUT_BLOCK = 16 * 1024;
constexpr idx_t LZ4_MAX_WRITE = 64 * 1024;
constexpr idx_t LZ4_BLOCK_HEADER = 4;
constexpr idx_t LZ4_END_MARK = 4;
constexpr idx_t LZ4_SLICE = LZ4_MAX_WRITE - LZ4_BLOCK_HEADER - LZ4_END_MARK;

bool IsZlibHeader(const_data_ptr_t in, idx_t size) {
  const auto cmf = in[0];
  if ((cmf & 0x0F) != Z_DEFLATED || (cmf >> 4) > 7) {
    return false;
  }
  return size < 2 || (cmf * 256 + in[1]) % 31 == 0;
}

const char* CodecName(BlockCodec codec) {
  switch (codec) {
    case BlockCodec::GZIP:
      return "gzip";
    case BlockCodec::ZLIB:
    case BlockCodec::DEFLATE:
      return "deflate";
    case BlockCodec::ZSTD:
      return "zstd";
    case BlockCodec::BROTLI:
      return "brotli";
    case BlockCodec::LZ4_FRAME:
      return "lz4";
    case BlockCodec::SNAPPY:
      return "snappy";
    default:
      return "block";
  }
}

size_t CheckLz4(size_t ret) {
  if (LZ4F_isError(ret)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Failed to compress an LZ4 frame: ", LZ4F_getErrorName(ret)));
  }
  return ret;
}

LZ4F_preferences_t StreamLz4Preferences(int level) {
  auto preferences = Lz4FramePreferences(level);
  preferences.autoFlush = 1;
  return preferences;
}

}  // namespace

BlockStreamDecoder::BlockStreamDecoder(BlockCodec codec_p) : codec(codec_p) {
  switch (codec) {
    case BlockCodec::GZIP:
    case BlockCodec::ZLIB:
    case BlockCodec::DEFLATE:
      zlib = std::make_unique<z_stream>();
      memset(zlib.get(), 0, sizeof(z_stream));
      if (inflateInit2(zlib.get(), ZlibWindowBits(codec)) != Z_OK) {
        zlib.reset();
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to initialize the zlib decoder"));
      }
      break;
    case BlockCodec::ZSTD:
      zstd = ZSTD_createDCtx();
      if (!zstd) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                        ERR_MSG("Failed to allocate the zstd decoder",
                                irs::pg::kOutOfMemoryAdvice));
      }
      break;
    case BlockCodec::LZ4_FRAME:
      if (LZ4F_isError(LZ4F_createDecompressionContext(&lz4f, LZ4F_VERSION))) {
        lz4f = nullptr;
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                        ERR_MSG("Failed to allocate the LZ4 frame decoder",
                                irs::pg::kOutOfMemoryAdvice));
      }
      break;
    case BlockCodec::BROTLI:
      brotli = BrotliDecoderCreateInstance(nullptr, nullptr, nullptr);
      if (!brotli) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                        ERR_MSG("Failed to allocate the Brotli decoder",
                                irs::pg::kOutOfMemoryAdvice));
      }
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("The ", CodecName(codec), " codec has no stream decoder"));
  }
}

BlockStreamDecoder::~BlockStreamDecoder() {
  if (zlib) {
    inflateEnd(zlib.get());
  }
  if (zstd) {
    ZSTD_freeDCtx(zstd);
  }
  if (lz4f) {
    LZ4F_freeDecompressionContext(lz4f);
  }
  if (brotli) {
    BrotliDecoderDestroyInstance(brotli);
  }
}

void BlockStreamDecoder::Reset() {
  started = false;
  in_stream = false;
  ended = false;
  if (zlib) {
    if (inflateReset2(zlib.get(), ZlibWindowBits(codec)) != Z_OK) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to reset the zlib decoder"));
    }
    if (!validate) {
      inflateValidate(zlib.get(), 0);
    }
  } else if (zstd) {
    ZSTD_DCtx_reset(zstd, ZSTD_reset_session_only);
  } else if (lz4f) {
    LZ4F_resetDecompressionContext(lz4f);
  } else if (brotli) {
    BrotliDecoderDestroyInstance(brotli);
    brotli = BrotliDecoderCreateInstance(nullptr, nullptr, nullptr);
    if (!brotli) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                      ERR_MSG("Failed to allocate the Brotli decoder",
                              irs::pg::kOutOfMemoryAdvice));
    }
  }
}

void BlockStreamDecoder::IgnoreChecksums() {
  validate = false;
  if (zlib) {
    inflateValidate(zlib.get(), 0);
  }
}

void BlockStreamDecoder::LimitWindow(int window_log) {
  if (zstd) {
    ZSTD_DCtx_setParameter(zstd, ZSTD_d_windowLogMax, window_log);
  }
}

bool BlockStreamDecoder::Decode(const_data_ptr_t& in, idx_t& in_size,
                                data_ptr_t& out, idx_t& out_size,
                                std::string& error) {
  switch (codec) {
    case BlockCodec::ZSTD:
      return Zstd(in, in_size, out, out_size, error);
    case BlockCodec::LZ4_FRAME:
      return Lz4Frame(in, in_size, out, out_size, error);
    case BlockCodec::BROTLI:
      return Brotli(in, in_size, out, out_size, error);
    default:
      return Inflate(in, in_size, out, out_size, error);
  }
}

bool BlockStreamDecoder::Inflate(const_data_ptr_t& in, idx_t& in_size,
                                 data_ptr_t& out, idx_t& out_size,
                                 std::string& error) {
  auto& stream = *zlib;
  if (codec == BlockCodec::ZLIB && !started && in_size != 0) {
    started = true;
    if (!IsZlibHeader(in, in_size) &&
        inflateReset2(&stream, -MAX_WBITS) != Z_OK) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to reset the zlib decoder"));
    }
  }
  while (true) {
    if (ended) {
      if (codec != BlockCodec::GZIP || in_size == 0) {
        return true;
      }
      if (inflateReset(&stream) != Z_OK) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to reset the zlib decoder"));
      }
      if (!validate) {
        inflateValidate(&stream, 0);
      }
      ended = false;
    }
    const auto in_step = StreamStep(in_size);
    const auto out_step = StreamStep(out_size);
    stream.next_in = in;
    stream.avail_in = in_step;
    stream.next_out = out;
    stream.avail_out = out_step;
    const auto ret = inflate(&stream, Z_NO_FLUSH);
    const auto consumed = in_step - stream.avail_in;
    const auto produced = out_step - stream.avail_out;
    in += consumed;
    in_size -= consumed;
    out += produced;
    out_size -= produced;
    if (consumed != 0) {
      started = true;
    }
    if (ret == Z_STREAM_END) {
      in_stream = false;
      ended = true;
      continue;
    }
    if (ret == Z_BUF_ERROR) {
      return true;
    }
    if (ret != Z_OK) {
      error = stream.msg ? stream.msg : zError(ret);
      return false;
    }
    in_stream = true;
    if (in_size == 0 && out_size != 0) {
      return true;
    }
  }
}

bool BlockStreamDecoder::Zstd(const_data_ptr_t& in, idx_t& in_size,
                              data_ptr_t& out, idx_t& out_size,
                              std::string& error) {
  ZSTD_inBuffer input{in, in_size, 0};
  ZSTD_outBuffer output{out, out_size, 0};
  while (true) {
    const auto consumed = input.pos;
    const auto produced = output.pos;
    const auto ret = ZSTD_decompressStream(zstd, &output, &input);
    if (ZSTD_isError(ret)) {
      error = ZSTD_getErrorName(ret);
      return false;
    }
    if (input.pos != consumed || output.pos != produced) {
      started = true;
      in_stream = ret != 0;
    }
    if (output.pos == output.size ||
        (input.pos == input.size && output.pos < output.size)) {
      break;
    }
  }
  in += input.pos;
  in_size -= input.pos;
  out += output.pos;
  out_size -= output.pos;
  return true;
}

bool BlockStreamDecoder::Lz4Frame(const_data_ptr_t& in, idx_t& in_size,
                                  data_ptr_t& out, idx_t& out_size,
                                  std::string& error) {
  while (true) {
    size_t consumed = in_size;
    size_t produced = out_size;
    const auto ret =
      LZ4F_decompress(lz4f, out, &produced, in, &consumed, nullptr);
    if (LZ4F_isError(ret)) {
      error = LZ4F_getErrorName(ret);
      return false;
    }
    in += consumed;
    in_size -= consumed;
    out += produced;
    out_size -= produced;
    if (consumed != 0 || produced != 0) {
      started = true;
      in_stream = ret != 0;
    }
    if (out_size == 0 || (consumed == 0 && produced == 0) ||
        (in_size == 0 && produced == 0)) {
      return true;
    }
  }
}

bool BlockStreamDecoder::Brotli(const_data_ptr_t& in, idx_t& in_size,
                                data_ptr_t& out, idx_t& out_size,
                                std::string& error) {
  if (ended) {
    return true;
  }
  size_t available_in = in_size;
  size_t available_out = out_size;
  const auto result = BrotliDecoderDecompressStream(
    brotli, &available_in, &in, &available_out, &out, nullptr);
  in_size = available_in;
  out_size = available_out;
  switch (result) {
    case BROTLI_DECODER_RESULT_SUCCESS:
      started = true;
      in_stream = false;
      ended = true;
      return true;
    case BROTLI_DECODER_RESULT_NEEDS_MORE_INPUT:
    case BROTLI_DECODER_RESULT_NEEDS_MORE_OUTPUT:
      started = true;
      in_stream = true;
      return true;
    default:
      error = BrotliDecoderErrorString(BrotliDecoderGetErrorCode(brotli));
      return false;
  }
}

BlockStreamEncoder::BlockStreamEncoder(BlockCodec codec_p, int level_p)
  : codec(codec_p), level(level_p), compressor(codec_p, level_p) {
  switch (codec) {
    case BlockCodec::GZIP:
    case BlockCodec::ZLIB:
    case BlockCodec::DEFLATE:
      compressor.Zlib();
      break;
    case BlockCodec::ZSTD:
      break;
    case BlockCodec::BROTLI:
      brotli = BrotliEncoderCreateInstance(nullptr, nullptr, nullptr);
      if (!brotli) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                        ERR_MSG("Failed to allocate the Brotli encoder",
                                irs::pg::kOutOfMemoryAdvice));
      }
      if (level != BlockCompressor::DEFAULT_LEVEL) {
        BrotliEncoderSetParameter(brotli, BROTLI_PARAM_QUALITY,
                                  static_cast<uint32_t>(level));
      }
      break;
    case BlockCodec::LZ4_FRAME: {
      const auto preferences = StreamLz4Preferences(level);
      lz4_out_size = std::max(LZ4F_compressBound(LZ4_SLICE, &preferences),
                              LZ4F_compressBound(0, &preferences));
      break;
    }
    case BlockCodec::SNAPPY:
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("The ", CodecName(codec), " codec has no stream encoder"));
  }
}

BlockStreamEncoder::~BlockStreamEncoder() {
  if (brotli) {
    BrotliEncoderDestroyInstance(brotli);
  }
}

void BlockStreamEncoder::Encode(std::span<const data_t> input, bool finish,
                                message::Writer& out) {
  switch (codec) {
    case BlockCodec::ZSTD:
      return ZstdStream(input, finish, out);
    case BlockCodec::BROTLI:
      return BrotliStream(input, finish, out);
    case BlockCodec::LZ4_FRAME:
      return Lz4Stream(input, finish, out);
    case BlockCodec::SNAPPY:
      if (finish && snappy_pending.empty()) {
        return EncodeAll(input, out);
      }
      snappy_pending.append_range(input);
      if (finish) {
        EncodeAll(snappy_pending, out);
        snappy_pending.clear();
      }
      return;
    default:
      return Deflate(input, finish, out);
  }
}

void BlockStreamEncoder::EncodeAll(std::span<const data_t> input,
                                   message::Writer& out) {
  if (codec == BlockCodec::BROTLI &&
      BrotliEncoderMaxCompressedSize(input.size()) == 0) {
    return BrotliStream(input, true, out);
  }
  const auto bound = compressor.MaxCompressedSize(input.size());
  out.Write(bound, [&](uint8_t* dst) {
    return compressor.Compress(input.data(), input.size(), dst, bound);
  });
}

void BlockStreamEncoder::Deflate(std::span<const data_t> input, bool finish,
                                 message::Writer& out) {
  auto& stream = compressor.Zlib();
  stream.next_in = input.data();
  stream.avail_in = StreamStep(input.size());
  const int flush = finish ? Z_FINISH : Z_NO_FLUSH;
  int ret = Z_OK;
  do {
    out.Write(STREAM_OUT_BLOCK, [&](uint8_t* dst) {
      stream.next_out = dst;
      stream.avail_out = StreamStep(STREAM_OUT_BLOCK);
      ret = deflate(&stream, flush);
      if (ret != Z_OK && ret != Z_STREAM_END && ret != Z_BUF_ERROR) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to compress a ", CodecName(codec),
                                " stream: ", zError(ret)));
      }
      return STREAM_OUT_BLOCK - stream.avail_out;
    });
  } while (ret != Z_BUF_ERROR && stream.avail_out == 0);
  if (stream.avail_in != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("A ", CodecName(codec), " stream did not consume its input"));
  }
}

void BlockStreamEncoder::ZstdStream(std::span<const data_t> input, bool finish,
                                    message::Writer& out) {
  ZSTD_inBuffer in{input.data(), input.size(), 0};
  const auto mode = finish ? ZSTD_e_end : ZSTD_e_continue;
  size_t remaining = 0;
  do {
    out.Write(STREAM_OUT_BLOCK, [&](uint8_t* dst) {
      ZSTD_outBuffer output{dst, STREAM_OUT_BLOCK, 0};
      remaining = ZSTD_compressStream2(compressor.zstd, &output, &in, mode);
      if (ZSTD_isError(remaining)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to compress a zstd stream: ",
                                ZSTD_getErrorName(remaining)));
      }
      return output.pos;
    });
  } while (finish ? remaining != 0 : in.pos != in.size);
}

void BlockStreamEncoder::BrotliStream(std::span<const data_t> input,
                                      bool finish, message::Writer& out) {
  size_t available_in = input.size();
  const uint8_t* next_in = input.data();
  const auto operation =
    finish ? BROTLI_OPERATION_FINISH : BROTLI_OPERATION_PROCESS;
  while (true) {
    out.Write(STREAM_OUT_BLOCK, [&](uint8_t* dst) {
      size_t available_out = STREAM_OUT_BLOCK;
      uint8_t* next_out = dst;
      if (!BrotliEncoderCompressStream(brotli, operation, &available_in,
                                       &next_in, &available_out, &next_out,
                                       nullptr)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to compress a Brotli stream"));
      }
      return STREAM_OUT_BLOCK - available_out;
    });
    if (available_in == 0 && !BrotliEncoderHasMoreOutput(brotli) &&
        (!finish || BrotliEncoderIsFinished(brotli))) {
      return;
    }
  }
}

void BlockStreamEncoder::Lz4Update(std::span<const data_t> slice, bool stable,
                                   message::Writer& out) {
  LZ4F_compressOptions_t options;
  memset(&options, 0, sizeof(options));
  options.stableSrc = stable ? 1U : 0U;
  out.Write(lz4_out_size, [&](uint8_t* dst) {
    return CheckLz4(LZ4F_compressUpdate(compressor.lz4f, dst, lz4_out_size,
                                        slice.data(), slice.size(), &options));
  });
}

void BlockStreamEncoder::Lz4Stream(std::span<const data_t> input, bool finish,
                                   message::Writer& out) {
  if (!lz4_started) {
    const auto preferences = StreamLz4Preferences(level);
    out.Write(LZ4F_HEADER_SIZE_MAX, [&](uint8_t* dst) {
      return CheckLz4(LZ4F_compressBegin(compressor.lz4f, dst,
                                         LZ4F_HEADER_SIZE_MAX, &preferences));
    });
    lz4_started = true;
  }
  while (!input.empty()) {
    if (lz4_pending_size == 0 && input.size() >= LZ4_SLICE) {
      Lz4Update(input.first(LZ4_SLICE), input.size() >= 2 * LZ4_SLICE, out);
      input = input.subspan(LZ4_SLICE);
      continue;
    }
    if (!lz4_pending) {
      lz4_pending = irs::MakeTrackedArrayForOverwrite<data_t>(2 * LZ4_SLICE);
    }
    const auto pending = lz4_pending.get() + lz4_pending_half * LZ4_SLICE;
    const auto take =
      std::min<idx_t>(LZ4_SLICE - lz4_pending_size, input.size());
    memcpy(pending + lz4_pending_size, input.data(), take);
    lz4_pending_size += take;
    input = input.subspan(take);
    if (lz4_pending_size == LZ4_SLICE) {
      Lz4Update({pending, lz4_pending_size}, true, out);
      lz4_pending_half ^= 1;
      lz4_pending_size = 0;
    }
  }
  if (finish) {
    if (lz4_pending_size != 0) {
      Lz4Update(
        {lz4_pending.get() + lz4_pending_half * LZ4_SLICE, lz4_pending_size},
        false, out);
      lz4_pending_size = 0;
    }
    out.Write(lz4_out_size, [&](uint8_t* dst) {
      return CheckLz4(
        LZ4F_compressEnd(compressor.lz4f, dst, lz4_out_size, nullptr));
    });
  }
}

}  // namespace duckdb
