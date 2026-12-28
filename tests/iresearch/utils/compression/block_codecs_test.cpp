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

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::BlockCodec;
using duckdb::BlockCompressor;
using duckdb::BlockDecompressor;
using duckdb::BlockStreamDecoder;
using duckdb::BlockStreamEncoder;
using duckdb::data_t;
using duckdb::idx_t;
using irs::ScratchVector;

constexpr BlockCodec kBlockCodecs[] = {
  BlockCodec::DEFLATE, BlockCodec::GZIP, BlockCodec::SNAPPY,
  BlockCodec::ZSTD,    BlockCodec::LZ4,  BlockCodec::LZ4_FRAME,
  BlockCodec::BROTLI,
};

constexpr BlockCodec kStreamCodecs[] = {
  BlockCodec::GZIP, BlockCodec::ZLIB,      BlockCodec::DEFLATE,
  BlockCodec::ZSTD, BlockCodec::LZ4_FRAME, BlockCodec::BROTLI,
};

std::string_view BlockInput() {
  static const auto input = [] {
    std::string bytes;
    bytes.reserve(50'000 * 6);
    for (size_t i = 0; i < 50'000; ++i) {
      absl::StrAppend(&bytes, i * 7919 % 100003, i % 5 == 0 ? "\n" : ",");
    }
    return bytes;
  }();
  return input;
}

ScratchVector<char> Compress(BlockCompressor& compressor,
                             std::span<const std::span<const data_t>> inputs,
                             bool finish) {
  size_t total = 0;
  for (const auto input : inputs) {
    total += input.size();
  }
  ScratchVector<char> output(compressor.MaxCompressedSize(total));
  output.resize(compressor.Compress(
    inputs, finish, duckdb::data_ptr_cast(output.data()), output.size()));
  return output;
}

ScratchVector<char> Compress(BlockCodec codec, std::string_view input,
                             int32_t level = BlockCompressor::DEFAULT_LEVEL) {
  BlockCompressor compressor{codec, level};
  const std::span<const data_t> whole{duckdb::const_data_ptr_cast(input.data()),
                                      input.size()};
  return Compress(compressor, {&whole, 1}, true);
}

bool Decompress(BlockDecompressor& decompressor, BlockCodec codec,
                std::span<const char> compressed, std::span<char> output,
                std::string& error) {
  return decompressor.TryDecompress(
    codec, duckdb::const_data_ptr_cast(compressed.data()), compressed.size(),
    duckdb::data_ptr_cast(output.data()), output.size(), error);
}

struct GrowingOutput {
  duckdb::AllocatedData data;
  idx_t size = 0;

  std::string_view Bytes() const {
    return {duckdb::const_char_ptr_cast(data.get()), size};
  }
};

bool DecompressGrowing(BlockDecompressor& decompressor, BlockCodec codec,
                       std::span<const char> compressed, GrowingOutput& output,
                       std::string& error, idx_t padding = 0) {
  return decompressor.TryDecompress(
    codec, duckdb::const_data_ptr_cast(compressed.data()), compressed.size(),
    duckdb::Allocator::DefaultAllocator(), padding, output.data, output.size,
    error);
}

std::string HadoopLz4Frame(size_t decompressed, std::string_view input) {
  const auto block = Compress(BlockCodec::LZ4, input);
  const uint32_t sizes[] = {
    absl::big_endian::FromHost(duckdb::NumericCast<uint32_t>(decompressed)),
    absl::big_endian::FromHost(duckdb::NumericCast<uint32_t>(block.size())),
  };
  return absl::StrCat(
    std::string_view{duckdb::const_char_ptr_cast(sizes), sizeof(sizes)},
    std::string_view{block});
}

TEST(BlockCodecsTest, RequiresExactOutputSizeAndRecoversAfterTruncation) {
  const auto input = BlockInput();
  for (const auto codec : kBlockCodecs) {
    SCOPED_TRACE(magic_enum::enum_name(codec));
    const auto compressed = Compress(codec, input);
    ASSERT_LT(compressed.size(), input.size());

    BlockDecompressor decompressor;
    std::string error;
    ScratchVector<char> output(input.size());
    ASSERT_TRUE(Decompress(decompressor, codec, compressed, output, error))
      << error;
    ASSERT_EQ(std::string_view{output}, input);

    for (const auto size : {input.size() - 1, input.size() + 1}) {
      ScratchVector<char> wrong_size(size);
      ASSERT_FALSE(
        Decompress(decompressor, codec, compressed, wrong_size, error));
      ASSERT_FALSE(error.empty());
      error.clear();
    }

    ASSERT_FALSE(Decompress(decompressor, codec,
                            std::span{compressed}.first(compressed.size() / 2),
                            output, error));
    ASSERT_FALSE(error.empty());
    ASSERT_TRUE(Decompress(decompressor, codec, compressed, output, error))
      << error;
    ASSERT_EQ(std::string_view{output}, input);
  }
}

TEST(BlockCodecsTest, AcceptsLevelEndpointsAndRejectsLevelsOutsideTheRange) {
  struct LevelRange {
    BlockCodec codec;
    int64_t fastest;
    int64_t smallest;
  };
  constexpr LevelRange kRanges[] = {
    {.codec = BlockCodec::DEFLATE, .fastest = 0, .smallest = 9},
    {.codec = BlockCodec::GZIP, .fastest = 0, .smallest = 9},
    {.codec = BlockCodec::ZSTD, .fastest = -131072, .smallest = 22},
    {.codec = BlockCodec::LZ4, .fastest = -65536, .smallest = 12},
    {.codec = BlockCodec::LZ4_FRAME, .fastest = -65536, .smallest = 12},
    {.codec = BlockCodec::BROTLI, .fastest = 0, .smallest = 11},
  };
  const auto input = BlockInput();
  for (const auto& [codec, fastest, smallest] : kRanges) {
    SCOPED_TRACE(magic_enum::enum_name(codec));
    ASSERT_TRUE(BlockCompressor::TakesLevel(codec));
    ASSERT_EQ(BlockCompressor::CheckLevel(codec, std::nullopt),
              BlockCompressor::DEFAULT_LEVEL);
    ASSERT_THROW(BlockCompressor::CheckLevel(codec, fastest - 1),
                 duckdb::InvalidInputException);
    ASSERT_THROW(BlockCompressor::CheckLevel(codec, smallest + 1),
                 duckdb::InvalidInputException);
    std::array<size_t, 2> sizes;
    for (size_t i = 0; i < sizes.size(); ++i) {
      const auto level =
        BlockCompressor::CheckLevel(codec, i == 0 ? fastest : smallest);
      const auto compressed = Compress(codec, input, level);
      BlockDecompressor decompressor;
      std::string error;
      ScratchVector<char> output(input.size());
      ASSERT_TRUE(Decompress(decompressor, codec, compressed, output, error))
        << error;
      ASSERT_EQ(std::string_view{output}, input);
      sizes[i] = compressed.size();
    }
    ASSERT_GT(sizes[0], sizes[1]);
  }
  ASSERT_FALSE(BlockCompressor::TakesLevel(BlockCodec::SNAPPY));
  ASSERT_FALSE(BlockCompressor::TakesLevel(BlockCodec::LZ4_HADOOP));
}

TEST(BlockCodecsTest, GrowsOutputAndZeroesPadding) {
  const auto input = BlockInput();
  for (const auto codec : kBlockCodecs) {
    SCOPED_TRACE(magic_enum::enum_name(codec));
    const auto compressed = Compress(codec, input);
    BlockDecompressor decompressor;
    GrowingOutput output;
    std::string error;
    if (codec == BlockCodec::LZ4) {
      ASSERT_THROW(
        DecompressGrowing(decompressor, codec, compressed, output, error, 8),
        duckdb::InternalException);
      continue;
    }
    for (const size_t padding : {0, 8}) {
      ASSERT_TRUE(DecompressGrowing(decompressor, codec, compressed, output,
                                    error, padding))
        << error;
      ASSERT_EQ(output.Bytes(), input);
      ASSERT_GE(output.data.GetSize(), output.size + padding);
      for (size_t i = 0; i < padding; ++i) {
        ASSERT_EQ(output.data.get()[output.size + i], 0);
      }
    }
    ASSERT_FALSE(DecompressGrowing(
      decompressor, codec, std::span{compressed}.first(compressed.size() / 2),
      output, error));
    ASSERT_FALSE(error.empty());
  }
}

TEST(BlockCodecsTest, CompressesPiecesAndLeavesDeflateOpen) {
  const auto input = BlockInput();
  const std::span<const data_t> bytes{duckdb::const_data_ptr_cast(input.data()),
                                      input.size()};
  const std::span<const data_t> pieces[] = {bytes.first(1000),
                                            bytes.subspan(1000)};
  for (const auto codec :
       {BlockCodec::DEFLATE, BlockCodec::GZIP, BlockCodec::ZSTD}) {
    SCOPED_TRACE(magic_enum::enum_name(codec));
    BlockCompressor compressor{codec};
    const auto compressed = Compress(compressor, pieces, true);
    BlockDecompressor decompressor;
    std::string error;
    ScratchVector<char> output(input.size());
    ASSERT_TRUE(Decompress(decompressor, codec, compressed, output, error))
      << error;
    ASSERT_EQ(std::string_view{output}, input);
    const auto empty = Compress(compressor, {}, true);
    std::string nothing;
    ASSERT_TRUE(Decompress(decompressor, codec, empty, nothing, error))
      << error;
  }

  BlockCompressor deflate{BlockCodec::DEFLATE};
  const auto open = Compress(deflate, pieces, false);
  BlockDecompressor decompressor;
  std::string error;
  ScratchVector<char> output(input.size());
  ASSERT_FALSE(
    Decompress(decompressor, BlockCodec::DEFLATE, open, output, error));
  ASSERT_EQ(error, "the compressed data ends early");

  BlockCompressor snappy{BlockCodec::SNAPPY};
  ScratchVector<data_t> unused(snappy.MaxCompressedSize(input.size()));
  for (const bool finish : {true, false}) {
    ASSERT_THROW(snappy.Compress(pieces, finish, unused.data(), unused.size()),
                 duckdb::InternalException);
  }
}

TEST(BlockCodecsTest, RejectsInvalidInput) {
  std::string garbage(64, '\xFF');
  garbage[0] = '\x11';
  for (const auto codec : kBlockCodecs) {
    SCOPED_TRACE(magic_enum::enum_name(codec));
    BlockDecompressor decompressor;
    std::string error;
    ScratchVector<char> output(1000);
    ASSERT_FALSE(Decompress(decompressor, codec, garbage, output, error));
    ASSERT_FALSE(error.empty());
    if (codec != BlockCodec::LZ4) {
      error.clear();
      GrowingOutput grown;
      ASSERT_FALSE(
        DecompressGrowing(decompressor, codec, garbage, grown, error));
      ASSERT_FALSE(error.empty());
    }
  }
}

TEST(BlockCodecsTest, ReadsConcatenatedFramesAndGzipMembers) {
  const auto input = BlockInput();
  const auto half = input.size() / 2;
  for (const auto codec :
       {BlockCodec::GZIP, BlockCodec::ZSTD, BlockCodec::LZ4_FRAME}) {
    SCOPED_TRACE(magic_enum::enum_name(codec));
    const auto compressed =
      absl::StrCat(std::string_view{Compress(codec, input.substr(0, half))},
                   std::string_view{Compress(codec, input.substr(half))});
    BlockDecompressor decompressor;
    std::string error;
    ScratchVector<char> output(input.size());
    ASSERT_TRUE(Decompress(decompressor, codec, compressed, output, error))
      << error;
    ASSERT_EQ(std::string_view{output}, input);
    GrowingOutput grown;
    for (size_t round = 0; round < 2; ++round) {
      ASSERT_TRUE(
        DecompressGrowing(decompressor, codec, compressed, grown, error))
        << error;
      ASSERT_EQ(grown.Bytes(), input);
    }
  }
}

TEST(BlockCodecsTest, HadoopLz4ReadsFramedAndRawBlocks) {
  constexpr auto kCodec = BlockCodec::LZ4_HADOOP;
  const auto input = BlockInput();
  const auto first = input.substr(0, input.size() / 2);
  const auto second = input.substr(first.size());
  const auto second_frame = HadoopLz4Frame(second.size(), second);
  const auto framed =
    absl::StrCat(HadoopLz4Frame(first.size(), first), second_frame);
  const auto raw = Compress(BlockCodec::LZ4, input);
  BlockDecompressor decompressor;
  std::string error;
  for (const auto compressed :
       std::array<std::span<const char>, 2>{framed, raw}) {
    ScratchVector<char> output(input.size());
    ASSERT_TRUE(Decompress(decompressor, kCodec, compressed, output, error))
      << error;
    ASSERT_EQ(std::string_view{output}, input);

    ScratchVector<char> shorter(input.size() - 1);
    ASSERT_FALSE(Decompress(decompressor, kCodec, compressed, shorter, error));
    ASSERT_FALSE(error.empty());
    error.clear();
    ASSERT_FALSE(Decompress(decompressor, kCodec,
                            compressed.first(compressed.size() - 1), output,
                            error));
    ASSERT_FALSE(error.empty());
    error.clear();
  }

  const auto understated =
    absl::StrCat(HadoopLz4Frame(first.size() - 1, first), second_frame);
  ScratchVector<char> output(input.size());
  ASSERT_FALSE(Decompress(decompressor, kCodec, understated, output, error));
  ASSERT_FALSE(error.empty());

  std::string nothing;
  ASSERT_TRUE(Decompress(decompressor, kCodec, std::string(), nothing, error))
    << error;
  GrowingOutput grown;
  ASSERT_THROW(DecompressGrowing(decompressor, kCodec, framed, grown, error),
               duckdb::InternalException);
  BlockCompressor compressor{kCodec};
  ASSERT_THROW(compressor.MaxCompressedSize(input.size()),
               duckdb::InternalException);
}

TEST(BlockCodecsTest, ReusesGrownBufferAfterHighExpansion) {
  std::string input(8 * 1024 * 1024, 'a');
  for (size_t i = 0; i < input.size(); i += 4096) {
    input[i] = static_cast<char>('b' + i / 4096 % 20);
  }
  const std::string small(1000, 'c');
  for (const auto codec : kBlockCodecs) {
    if (codec == BlockCodec::LZ4) {
      continue;
    }
    SCOPED_TRACE(magic_enum::enum_name(codec));
    const auto compressed = Compress(codec, input);
    ASSERT_LT(compressed.size() * 16, input.size());
    BlockDecompressor decompressor;
    GrowingOutput output;
    std::string error;
    ASSERT_TRUE(
      DecompressGrowing(decompressor, codec, compressed, output, error))
      << error;
    ASSERT_EQ(output.Bytes(), input);
    ASSERT_TRUE(DecompressGrowing(decompressor, codec, Compress(codec, small),
                                  output, error))
      << error;
    ASSERT_EQ(output.Bytes(), small);
    ASSERT_GE(output.data.GetSize(), input.size());
  }
}

std::string StreamEncode(BlockCodec codec, std::string_view input,
                         size_t piece = 0) {
  BlockStreamEncoder encoder{codec, BlockCompressor::DEFAULT_LEVEL};
  duckdb::message::Buffer buffer{4096, 1 << 20};
  std::span<const data_t> bytes{duckdb::const_data_ptr_cast(input.data()),
                                input.size()};
  if (piece != 0) {
    while (!bytes.empty()) {
      const auto size = std::min(piece, bytes.size());
      duckdb::message::Writer writer{buffer};
      encoder.Encode(bytes.first(size), false, writer);
      writer.Commit(false);
      bytes = bytes.subspan(size);
    }
  }
  duckdb::message::Writer writer{buffer};
  if (piece != 0) {
    encoder.Encode({}, true, writer);
  } else {
    encoder.EncodeAll(bytes, writer);
  }
  writer.Commit(false);

  const auto chain = buffer.ReleaseChain();
  std::string encoded;
  encoded.reserve(chain.bytes);
  for (auto* chunk = chain.head; chunk; chunk = chunk->Next()) {
    // SereneDB chunks may have a consumed prefix, so only the readable range
    // belongs to the stream.
    encoded.append(duckdb::message::AsChars(
      chunk->Data(chunk->GetBegin(), chunk->GetEnd())));
  }
  return encoded;
}

struct Decoded {
  std::string output;
  std::string error;
  size_t trailing = 0;
  bool in_stream = false;
};

Decoded StreamDecode(BlockCodec codec, std::string_view input, size_t in_piece,
                     size_t out_piece) {
  BlockStreamDecoder decoder{codec};
  Decoded result;
  ScratchVector<char> out(out_piece);
  do {
    const auto size = std::min(in_piece, input.size());
    auto* in = duckdb::const_data_ptr_cast(input.data());
    idx_t in_size = size;
    while (true) {
      auto* dst = duckdb::data_ptr_cast(out.data());
      idx_t room = out.size();
      if (!decoder.Decode(in, in_size, dst, room, result.error)) {
        return result;
      }
      result.output.append(out.data(), out.size() - room);
      if (decoder.Ended() || (in_size == 0 && room != 0)) {
        break;
      }
    }
    input.remove_prefix(size - in_size);
    if (decoder.Ended()) {
      result.trailing = input.size();
      break;
    }
  } while (!input.empty());
  result.in_stream = decoder.InStream();
  return result;
}

TEST(BlockCodecsTest, DecodesStreamedAndWholeInputsAcrossSplits) {
  const auto input = BlockInput();
  for (const auto codec : kStreamCodecs) {
    SCOPED_TRACE(magic_enum::enum_name(codec));
    const auto streamed = StreamEncode(codec, input, 1000);
    const auto whole = StreamEncode(codec, input);
    for (const auto encoded :
         {std::string_view{streamed}, std::string_view{whole}}) {
      for (const auto in_piece :
           std::array<size_t, 4>{1, 7, 4096, encoded.size()}) {
        for (const size_t out_piece : {1, 100, 65536}) {
          if (in_piece == 1 && out_piece == 1 && codec == BlockCodec::BROTLI) {
            continue;
          }
          SCOPED_TRACE(
            absl::StrCat("input ", in_piece, ", output ", out_piece));
          const auto decoded =
            StreamDecode(codec, encoded, in_piece, out_piece);
          ASSERT_TRUE(decoded.error.empty()) << decoded.error;
          ASSERT_EQ(decoded.output, input);
          ASSERT_FALSE(decoded.in_stream);
        }
      }
      std::string error;
      BlockDecompressor decompressor;
      ScratchVector<char> output(input.size());
      ASSERT_TRUE(Decompress(decompressor, codec, encoded, output, error))
        << error;
      ASSERT_EQ(std::string_view{output}, input);
    }
  }
  const auto empty = StreamEncode(BlockCodec::GZIP, "", 1);
  ASSERT_TRUE(StreamDecode(BlockCodec::GZIP, empty, 1, 1).output.empty());
}

TEST(BlockCodecsTest, DetectsTruncationCorruptionMembersAndTrailingBytes) {
  const auto input = BlockInput();
  const std::string garbage(1000, 'x');
  for (const auto codec : kStreamCodecs) {
    SCOPED_TRACE(magic_enum::enum_name(codec));
    const auto encoded = StreamEncode(codec, input);
    const auto half = StreamDecode(
      codec, std::string_view{encoded}.substr(0, encoded.size() / 2), 4096,
      65536);
    ASSERT_TRUE(half.error.empty()) << half.error;
    ASSERT_TRUE(half.in_stream);
    const auto noise = StreamDecode(codec, garbage, 4096, 65536);
    ASSERT_TRUE(!noise.error.empty() || noise.in_stream);
  }

  const auto first = StreamEncode(BlockCodec::GZIP, "first,");
  const auto second = StreamEncode(BlockCodec::GZIP, "second");
  const auto members =
    StreamDecode(BlockCodec::GZIP, absl::StrCat(first, second), 3, 2);
  ASSERT_TRUE(members.error.empty()) << members.error;
  ASSERT_EQ(members.output, "first,second");
  ASSERT_FALSE(members.in_stream);

  const auto zlib = StreamEncode(BlockCodec::ZLIB, input);
  const auto trailing =
    StreamDecode(BlockCodec::ZLIB, absl::StrCat(zlib, "tail"), 4096, 65536);
  ASSERT_EQ(trailing.output, input);
  ASSERT_EQ(trailing.trailing, 4);

  const auto raw = StreamEncode(BlockCodec::DEFLATE, input);
  const auto sniffed = StreamDecode(BlockCodec::ZLIB, raw, 4096, 65536);
  ASSERT_TRUE(sniffed.error.empty()) << sniffed.error;
  ASSERT_EQ(sniffed.output, input);

  const auto frames = absl::StrCat(StreamEncode(BlockCodec::ZSTD, "a"),
                                   StreamEncode(BlockCodec::ZSTD, "b"));
  ASSERT_EQ(StreamDecode(BlockCodec::ZSTD, frames, 1, 1).output, "ab");

  const auto snappy = StreamEncode(BlockCodec::SNAPPY, input, 1000);
  ScratchVector<char> output(input.size());
  std::string error;
  BlockDecompressor decompressor;
  ASSERT_TRUE(
    Decompress(decompressor, BlockCodec::SNAPPY, snappy, output, error))
    << error;
  ASSERT_EQ(std::string_view{output}, input);
  ASSERT_THROW(BlockStreamDecoder{BlockCodec::SNAPPY},
               duckdb::InternalException);
}

}  // namespace
