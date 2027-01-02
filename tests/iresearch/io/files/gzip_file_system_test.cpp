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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <zlib.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/gzip_file_system.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::CompressedPiece;
using duckdb::FileHandle;
using duckdb::FileSystem;
using duckdb::GZIP_FOOTER_SIZE;
using duckdb::GZIP_HEADER_MINSIZE;
using duckdb::GZipFileSystem;
using duckdb::idx_t;
using duckdb::QueryContext;
using irs::BadCopyFileFormat;

class ShortReadFileSystem final : public FileSystem {
 public:
  ShortReadFileSystem(std::string_view input, idx_t max_read, idx_t boundary)
    : _input{input}, _max_read{max_read}, _boundary{boundary} {}

  std::string GetName() const override { return "ShortReadFileSystem"; }

  class Handle final : public FileHandle {
   public:
    explicit Handle(ShortReadFileSystem& fs)
      : FileHandle{fs, "short-read.gz", duckdb::FileFlags::FILE_FLAGS_READ} {}
    void Close() override {}
    idx_t position = 0;
  };

  int64_t Read(FileHandle& handle, void* buffer, int64_t requested) override {
    auto& offset = irs::utils::downCast<Handle>(handle).position;
    if (offset >= _input.size()) {
      return 0;
    }
    auto size = std::min(
      {static_cast<idx_t>(requested), _max_read, _input.size() - offset});
    if (offset < _boundary) {
      size = std::min(size, _boundary - offset);
    }
    std::memcpy(buffer, _input.data() + offset, size);
    offset += size;
    return static_cast<int64_t>(size);
  }

  void Seek(FileHandle& handle, idx_t location) override {
    ASSERT_LE(location, _input.size());
    irs::utils::downCast<Handle>(handle).position = location;
  }

  void Reset(FileHandle& handle) override { Seek(handle, 0); }
  idx_t SeekPosition(FileHandle& handle) override {
    return irs::utils::downCast<Handle>(handle).position;
  }
  int64_t GetFileSize(FileHandle&) override {
    return static_cast<int64_t>(_input.size());
  }

 private:
  std::string_view _input;
  idx_t _max_read;
  idx_t _boundary;
};

constexpr idx_t kAll = std::numeric_limits<idx_t>::max();

std::string ReadGzip(std::string_view data, idx_t max_read = kAll,
                     idx_t boundary = kAll, std::span<const idx_t> sizes = {}) {
  ShortReadFileSystem source{data, max_read, boundary};
  GZipFileSystem gzip;
  auto handle = gzip.OpenCompressedFile(
    QueryContext{}, std::make_unique<ShortReadFileSystem::Handle>(source),
    false);
  constexpr idx_t kDefault = 37;
  const auto max_size = sizes.empty() ? kDefault : std::ranges::max(sizes);
  auto buffer = std::make_unique_for_overwrite<char[]>(max_size);
  std::string result;
  for (size_t i = 0;; ++i) {
    const auto size = sizes.empty() ? kDefault : sizes[i % sizes.size()];
    const auto count = handle->Read(QueryContext{}, buffer.get(), size);
    if (!count) {
      return result;
    }
    result.append(buffer.get(), static_cast<size_t>(count));
  }
}

// Gtests run without the SQL resource checkout. Keep both pinned streams
// byte-for-byte so every split in the filename and BGZF extra field is stable.
struct Fixture {
  const char* name;
  size_t second_member;
  size_t header_size;
  uint8_t flag;
};
constexpr Fixture kConcat{"gzip/concat.gz", 291, 20, 0x08};
constexpr Fixture kBgzf{"gzip/bgzf.gz", 288, 18, 0x04};

irs::ScratchVector<char> FixtureBytes(const Fixture& fixture) {
  auto fs = FileSystem::CreateLocal();
  auto handle = fs->OpenFile(TestEnv::resource(fixture.name).string(),
                             duckdb::FileFlags::FILE_FLAGS_READ);
  irs::ScratchVector<char> bytes(handle->GetFileSize());
  handle->Read(QueryContext{}, bytes.data(), bytes.size(), 0);
  const std::string_view data{bytes};
  for (const size_t start : {size_t{0}, fixture.second_member}) {
    EXPECT_TRUE(data.substr(start).starts_with("\x1f\x8b\x08"));
    EXPECT_NE(data.at(start + 3) & fixture.flag, 0);
  }
  return bytes;
}

TEST(GzipFileSystemTest, ShortInputReads) {
  for (const auto& fixture : {kConcat, kBgzf}) {
    SCOPED_TRACE(fixture.name);
    const auto bytes = FixtureBytes(fixture);
    const std::string_view data{bytes};
    const auto expected = ReadGzip(data);
    ASSERT_FALSE(expected.empty());
    for (idx_t size = 1; size <= GZIP_FOOTER_SIZE + GZIP_HEADER_MINSIZE;
         ++size) {
      EXPECT_EQ(ReadGzip(data, size), expected) << size;
    }
  }
}

TEST(GzipFileSystemTest, ShortReadsWithinTheSecondHeader) {
  for (const auto& fixture : {kConcat, kBgzf}) {
    SCOPED_TRACE(fixture.name);
    const auto bytes = FixtureBytes(fixture);
    const std::string_view data{bytes};
    const auto expected = ReadGzip(data);
    for (size_t i = 1; i < fixture.header_size; ++i) {
      EXPECT_EQ(ReadGzip(data, data.size(), fixture.second_member + i),
                expected)
        << i;
    }
  }
}

TEST(GzipFileSystemTest,
     RejectsTruncatedMembersButAcceptsACompleteFirstMember) {
  const auto bytes = FixtureBytes(kConcat);
  const std::string_view data{bytes};
  constexpr auto kNext = kConcat.second_member;
  constexpr auto kPayload = kNext + kConcat.header_size;
  constexpr auto kFooter = kNext - GZIP_FOOTER_SIZE;
  for (size_t i = 1; i < GZIP_FOOTER_SIZE; ++i) {
    EXPECT_THROW(ReadGzip(data.substr(0, kFooter + i)), BadCopyFileFormat) << i;
  }
  for (size_t i = 1; i < GZIP_HEADER_MINSIZE; ++i) {
    EXPECT_THROW(ReadGzip(data.substr(0, kNext + i)), BadCopyFileFormat) << i;
  }
  for (const auto end :
       {kConcat.header_size, kFooter - 1, kFooter, kPayload, kPayload + 1,
        data.size() - GZIP_FOOTER_SIZE, data.size() - 1}) {
    EXPECT_THROW(ReadGzip(data.substr(0, end)), BadCopyFileFormat) << end;
  }
  EXPECT_NO_THROW(ReadGzip(data.substr(0, kNext)));
}

TEST(GzipFileSystemTest, TruncatedExtraField) {
  const auto data = FixtureBytes(kBgzf);
  for (const auto end :
       {size_t{GZIP_HEADER_MINSIZE + 1}, kBgzf.header_size - 1}) {
    const auto truncated = std::string_view{data}.substr(0, end);
    for (const auto size : {size_t{1}, end}) {
      EXPECT_THROW(ReadGzip(truncated, size), BadCopyFileFormat)
        << end << " " << size;
    }
  }
}

TEST(GzipFileSystemTest, FilenameFlagWithoutFilename) {
  const char header[] = {'\x1f', '\x8b', '\x08', '\x08', 0, 0, 0, 0, 0, 0};
  EXPECT_THROW(GZipFileSystem::UncompressGZIPString(header, sizeof(header)),
               BadCopyFileFormat);
}

void AppendMember(std::string& data, std::string_view input, int level,
                  bool flagged) {
  z_stream stream{};
  ASSERT_EQ(deflateInit2(&stream, level, Z_DEFLATED, 16 + MAX_WBITS, 8,
                         Z_DEFAULT_STRATEGY),
            Z_OK);
  absl::Cleanup finish = [&] { deflateEnd(&stream); };
  Bytef name[] = "member.csv";
  Bytef comment[] = "a comment";
  gz_header header{};
  if (flagged) {
    header.text = 1;
    header.hcrc = 1;
    header.name = name;
    header.comment = comment;
    ASSERT_EQ(deflateSetHeader(&stream, &header), Z_OK);
  }
  const auto start = data.size();
  const auto bound = deflateBound(&stream, input.size()) + 64;
  int status;
  data.resize_and_overwrite(start + bound, [&](char* out, size_t) {
    stream.next_in = reinterpret_cast<const Bytef*>(input.data());
    stream.avail_in = static_cast<uInt>(input.size());
    stream.next_out = reinterpret_cast<Bytef*>(out + start);
    stream.avail_out = static_cast<uInt>(bound);
    status = deflate(&stream, Z_FINISH);
    return start + stream.total_out;
  });
  ASSERT_EQ(status, Z_STREAM_END);
}

TEST(GzipFileSystemTest, ChecksTheCrcOfEveryMember) {
  constexpr std::string_view kFirst = "first member\n";
  constexpr std::string_view kSecond = "second member, stored as written\n";
  std::string data;
  ASSERT_NO_FATAL_FAILURE(
    AppendMember(data, kFirst, Z_DEFAULT_COMPRESSION, true));
  ASSERT_NO_FATAL_FAILURE(AppendMember(data, kSecond, Z_NO_COMPRESSION, false));
  EXPECT_EQ(data[3] & 0x1f, 0x1b);
  EXPECT_EQ(GZipFileSystem::UncompressGZIPString(data),
            absl::StrCat(kFirst, kSecond));
  const auto pos = data.find("as written");
  ASSERT_NE(pos, std::string::npos);
  data[pos] ^= 1;
  try {
    GZipFileSystem::UncompressGZIPString(data);
    FAIL() << "corrupt second member accepted";
  } catch (const BadCopyFileFormat& error) {
    EXPECT_TRUE(std::string_view{error.what()}.contains("incorrect data check"))
      << error.what();
  }
}

std::string MakeText(size_t count, size_t every) {
  std::string text;
  text.reserve(count * 6);
  for (size_t i = 0; i < count; ++i) {
    absl::StrAppend(&text, i * 7919 % 100003, i % every == 0 ? "\n" : ",");
  }
  return text;
}

TEST(GzipFileSystemTest, AlternatesBufferedAndDirectReads) {
  const auto text = MakeText(400'000, 7);
  const std::string_view view{text};
  const auto half = text.size() / 2;
  std::string data;
  ASSERT_NO_FATAL_FAILURE(
    AppendMember(data, view.substr(0, half), Z_DEFAULT_COMPRESSION, false));
  ASSERT_NO_FATAL_FAILURE(
    AppendMember(data, view.substr(half), Z_DEFAULT_COMPRESSION, false));
  constexpr idx_t kSizes[] = {37, 70'000, 1, 300'000, 65'536, 5, 65'535};
  EXPECT_EQ(ReadGzip(data, data.size(), kAll, kSizes), text);
}

TEST(GzipFileSystemTest, PiecesWrittenOutOfOrderFormOneMember) {
  GZipFileSystem gzip;
  auto compressor = gzip.CreatePieces(std::nullopt)->CreateCompressor();
  const auto text = MakeText(200'000, 3);
  const std::string_view inputs[] = {"first piece\n", "", text, "last\n"};
  std::array<CompressedPiece, std::size(inputs)> pieces;
  for (size_t i = 0; i < pieces.size(); ++i) {
    const auto input = inputs[i];
    compressor->Compress(duckdb::const_data_ptr_cast(input.data()),
                         input.size(), pieces[i]);
    EXPECT_EQ(pieces[i].input_size, input.size());
  }
  const std::span bytes{duckdb::const_data_ptr_cast(text.data()), text.size()};
  const std::span<const duckdb::data_t> halves[] = {bytes.first(1000),
                                                    bytes.subspan(1000)};
  CompressedPiece split;
  compressor->Compress(halves, false, split);
  EXPECT_EQ(split.input_size, text.size());
  EXPECT_EQ(split.input_crc, pieces[2].input_crc);

  const auto expected =
    absl::StrCat(text, inputs[0], inputs[3], inputs[1], text);
  for (const bool last : {false, true}) {
    SCOPED_TRACE(last);
    auto frame = gzip.CreatePieces(std::nullopt);
    auto file = frame->Head();
    const auto append = [&](const CompressedPiece& piece) {
      frame->Append(piece);
      file.append(duckdb::const_char_ptr_cast(piece.data.get()), piece.size);
    };
    for (const auto idx : {2, 0, 3, 1}) {
      append(pieces[idx]);
    }
    CompressedPiece final_piece;
    compressor->Compress(halves, last, final_piece);
    append(final_piece);
    file += frame->Tail();

    z_stream stream{};
    ASSERT_EQ(inflateInit2(&stream, 16 + MAX_WBITS), Z_OK);
    absl::Cleanup finish = [&] { inflateEnd(&stream); };
    auto output = std::make_unique_for_overwrite<char[]>(expected.size() + 1);
    stream.next_in = reinterpret_cast<const Bytef*>(file.data());
    stream.avail_in = static_cast<uInt>(file.size());
    stream.next_out = reinterpret_cast<Bytef*>(output.get());
    stream.avail_out = static_cast<uInt>(expected.size() + 1);
    ASSERT_EQ(inflate(&stream, Z_FINISH), Z_STREAM_END);
    EXPECT_EQ(stream.avail_in, 0);
    EXPECT_EQ(std::string_view(output.get(), stream.total_out), expected);
    EXPECT_EQ(ReadGzip(file), expected);
  }
}

}  // namespace
