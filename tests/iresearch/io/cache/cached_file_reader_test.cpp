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

#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/io/cache/memory_reader.hpp"
#include "iresearch/io/cache/read_ahead_window.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"

namespace duckdb::cache_test {
namespace {

class CachedFileReaderTest : public TestBase {};

TEST_F(CachedFileReaderTest, ReadAheadWindowDoublesToLimit) {
  constexpr idx_t MAX = 16 * BLOCK;
  const auto asks = [](FileRange range, idx_t offset, idx_t size) {
    return range.offset == offset && range.size == size;
  };
  ReadAheadWindow window;
  ASSERT_EQ(window.Extend(0, MAX).size, 0);

  window.Arm(0, 100 * BLOCK, BLOCK);
  ASSERT_EQ(window.Stop(), 100 * BLOCK);
  ASSERT_TRUE((asks(window.Extend(0, MAX), 0, BLOCK)));
  ASSERT_EQ(window.Extend(0, MAX).size, 0);
  ASSERT_TRUE((asks(window.Extend(BLOCK / 2, MAX), BLOCK, 2 * BLOCK)));
  ASSERT_EQ(window.Extend(BLOCK, MAX).size, 0);
  ASSERT_TRUE((asks(window.Extend(2 * BLOCK, MAX), 3 * BLOCK, 4 * BLOCK)));
  ASSERT_EQ(window.Extend(4 * BLOCK, MAX).size, 0);
  ASSERT_TRUE((asks(window.Extend(5 * BLOCK, MAX), 7 * BLOCK, 8 * BLOCK)));

  ASSERT_TRUE((asks(window.Extend(11 * BLOCK, MAX), 15 * BLOCK, 16 * BLOCK)));
  ASSERT_EQ(window.Extend(22 * BLOCK, MAX).size, 0);
  ASSERT_TRUE((asks(window.Extend(23 * BLOCK, MAX), 31 * BLOCK, 16 * BLOCK)));

  ASSERT_TRUE((asks(window.Extend(60 * BLOCK, MAX), 60 * BLOCK, 16 * BLOCK)));

  window.Restart(70 * BLOCK, 2 * BLOCK);
  ASSERT_TRUE((asks(window.Extend(70 * BLOCK, MAX), 70 * BLOCK, 2 * BLOCK)));
  window.Halve(3 * BLOCK);
  ASSERT_TRUE((asks(window.Extend(71 * BLOCK, MAX), 72 * BLOCK, 3 * BLOCK)));

  window.Rewind(73 * BLOCK);
  ASSERT_EQ(window.Extend(73 * BLOCK, MAX).size, 0);
  ASSERT_TRUE(
    (asks(window.Extend(73 * BLOCK, MAX, 3 * BLOCK), 73 * BLOCK, 3 * BLOCK)));

  ASSERT_TRUE((asks(window.Extend(75 * BLOCK, MAX), 76 * BLOCK, 6 * BLOCK)));
  ASSERT_TRUE((asks(window.Extend(80 * BLOCK, MAX), 82 * BLOCK, 12 * BLOCK)));
  ASSERT_TRUE((asks(window.Extend(89 * BLOCK, MAX), 94 * BLOCK, 6 * BLOCK)));
  ASSERT_EQ(window.Extend(99 * BLOCK, MAX).size, 0);
  window.Until(104 * BLOCK);
  ASSERT_TRUE((asks(window.Extend(99 * BLOCK, MAX), 100 * BLOCK, 4 * BLOCK)));

  window.Arm(0, 100 * BLOCK, 0);
  ASSERT_TRUE((asks(window.Extend(0, MAX, 3 * BLOCK), 0, 3 * BLOCK)));
  ASSERT_EQ(window.Extend(0, MAX, 3 * BLOCK).size, 0);
  ASSERT_TRUE(
    (asks(window.Extend(2 * BLOCK, MAX, 3 * BLOCK), 3 * BLOCK, 6 * BLOCK)));
}

TEST_F(CachedFileReaderTest, DirectAndCrossBlockReads) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  constexpr idx_t SIZE = 5 * BLOCK + 1000;
  TestFile file(test_dir() / "input_file_reader.bin", SIZE);
  auto cached = file.Open(cache, fs);

  EXPECT_FALSE((InputFileReader()));
  InputFileReader in(*cached);
  ASSERT_TRUE((in));
  ASSERT_EQ(in.File().get(), cached.get());
  ASSERT_EQ(in.Position(), 0);
  ASSERT_EQ(fs.ReadCount(), 0);

  in.Seek(BLOCK + 100);
  const auto inside = in.Peek(1000);
  ASSERT_TRUE((inside));
  ASSERT_EQ(inside, (cache.Pin(*cached, 1).Ptr() + 100));
  ASSERT_TRUE((HoldsExpectedBytesAt(inside, 1000, BLOCK + 100)));
  ASSERT_EQ(in.Position(), BLOCK + 100);
  in.Consume(1000);
  ASSERT_EQ(in.Read<uint32_t>(), ExpectedValue<uint32_t>(BLOCK + 1100));
  ASSERT_EQ(in.Position(), BLOCK + 1104);

  in.Seek(2 * BLOCK - 5);
  ASSERT_TRUE((in.Peek(5)));
  EXPECT_FALSE((in.Peek(6)));
  ASSERT_EQ(in.Read<uint64_t>(), ExpectedValue<uint64_t>(2 * BLOCK - 5));
  data_t across[64];
  in.Seek(3 * BLOCK - 20);
  in.ReadData(across, sizeof(across));
  ASSERT_TRUE((HoldsExpectedBytesAt(across, sizeof(across), 3 * BLOCK - 20)));
  ASSERT_EQ(in.Position(), 3 * BLOCK + 44);

  in.Skip(BLOCK);
  ASSERT_EQ(in.Position(), 4 * BLOCK + 44);
  ASSERT_EQ(in.Read<uint8_t>(), ExpectedByte(4 * BLOCK + 44));

  in.Seek(SIZE - 2);
  ASSERT_TRUE((in.Peek(2)));
  EXPECT_FALSE((in.Peek(3)));
  EXPECT_THROW(in.Read<uint32_t>(), DataCorruptionException);
  in.Seek(SIZE);
  EXPECT_FALSE((in.Peek(1)));
  EXPECT_THROW(in.Read<uint8_t>(), DataCorruptionException);

  InputFileReader moved(std::move(in));
  moved.Seek(10);
  ASSERT_EQ(moved.Read<uint16_t>(), ExpectedValue<uint16_t>(10));
  in = std::move(moved);
  ASSERT_EQ(in.Position(), 12);
  ASSERT_EQ(in.Read<uint16_t>(), ExpectedValue<uint16_t>(12));
}

TEST_F(CachedFileReaderTest, PinsAtAndBeyondCurrentBlock) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  constexpr idx_t SIZE = 5 * BLOCK + 1000;
  TestFile file(test_dir() / "input_file_reader_pins.bin", SIZE);
  auto cached = file.Open(cache, fs);

  InputFileReader in(*cached);
  in.Seek(BLOCK + 10);
  const auto window = in.Peek(64);
  ASSERT_TRUE((window));
  auto inside = in.Pin(BLOCK + 10, 64);
  ASSERT_TRUE((inside.IsValid()));
  ASSERT_EQ(inside.Ptr(), window);
  ASSERT_EQ(inside.Size(), 64);
  ASSERT_EQ(fs.ReadCount(), 1);

  auto elsewhere = in.Pin(3 * BLOCK + 7, 100);
  ASSERT_EQ(elsewhere.Size(), 100);
  ASSERT_TRUE((HoldsExpectedBytesAt(elsewhere, 3 * BLOCK + 7)));
  auto across = in.Pin(2 * BLOCK - 10, 20);
  ASSERT_EQ(across.Size(), 20);
  ASSERT_TRUE((HoldsExpectedBytesAt(across, 2 * BLOCK - 10)));
  ASSERT_EQ(in.Position(), BLOCK + 10);

  in.Seek(4 * BLOCK);
  ASSERT_EQ(in.Read<uint8_t>(), ExpectedByte(4 * BLOCK));
  cache.ForgetFile(file.path);
  ASSERT_TRUE((HoldsExpectedBytesAt(inside, BLOCK + 10)));

  ASSERT_EQ(in.Pin(SIZE, 0).Size(), 0);
  EXPECT_THROW(in.Pin(SIZE - 1, 2), DataCorruptionException);
  EXPECT_THROW(in.Pin(SIZE + 1, 0), DataCorruptionException);
}

TEST_F(CachedFileReaderTest, ReadAheadThroughBlockEnds) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "input_file_reader_read_ahead.bin", 200 * BLOCK);
  auto cached = file.Open(cache, fs);
  const auto read_blocks = [](InputFileReader& in, idx_t blocks) {
    for (idx_t i = 0; i < blocks * BLOCK / sizeof(uint64_t); i++) {
      in.Read<uint64_t>();
    }
  };

  InputFileReader in_order(*cached);
  in_order.Seek(50 * BLOCK);
  read_blocks(in_order, 1);
  EXPECT_FALSE((cache.IsCached(*cached, 51 * BLOCK, BLOCK)));
  ASSERT_EQ(in_order.Read<uint64_t>(), ExpectedValue<uint64_t>(51 * BLOCK));
  ASSERT_TRUE((cache.IsCached(*cached, 52 * BLOCK, 2 * BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 54 * BLOCK, BLOCK)));

  InputFileReader bounded(*cached);
  bounded.Seek(60 * BLOCK);
  bounded.ReadAheadUntil(63 * BLOCK);
  ASSERT_EQ(bounded.Read<uint64_t>(), ExpectedValue<uint64_t>(60 * BLOCK));
  ASSERT_TRUE((cache.IsCached(*cached, 61 * BLOCK, BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 62 * BLOCK, BLOCK)));
  bounded.Seek(60 * BLOCK);
  read_blocks(bounded, 3);
  ASSERT_EQ(bounded.Position(), 63 * BLOCK);
  EXPECT_FALSE((cache.IsCached(*cached, 63 * BLOCK, BLOCK)));

  InputFileReader scanning(*cached);
  scanning.Seek(140 * BLOCK);
  scanning.ReadAheadUntil(160 * BLOCK, ReadAheadSteps::SCANNING);
  ASSERT_EQ(scanning.Read<uint64_t>(), ExpectedValue<uint64_t>(140 * BLOCK));
  ASSERT_TRUE((cache.IsCached(*cached, 141 * BLOCK, BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 142 * BLOCK, BLOCK)));
  scanning.Seek(141 * BLOCK + 8 * 1024);
  ASSERT_EQ(scanning.Read<uint64_t>(),
            ExpectedValue<uint64_t>(141 * BLOCK + 8 * 1024));
  ASSERT_TRUE((cache.IsCached(*cached, 142 * BLOCK, 2 * BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 144 * BLOCK, BLOCK)));
  scanning.Seek(150 * BLOCK + 8 * 1024);
  ASSERT_EQ(scanning.Read<uint64_t>(),
            ExpectedValue<uint64_t>(150 * BLOCK + 8 * 1024));
  EXPECT_FALSE((cache.IsCached(*cached, 151 * BLOCK, BLOCK)));

  InputFileReader stepping(*cached);
  stepping.Seek(100 * BLOCK);
  stepping.ReadAheadUntil(120 * BLOCK, ReadAheadSteps::SKIPPING);
  for (idx_t step = 0; step < 8; step++) {
    stepping.Advance();
    ASSERT_EQ(stepping.Read<uint64_t>(),
              ExpectedValue<uint64_t>(100 * BLOCK + step * 1024));
    stepping.Skip(1024 - sizeof(uint64_t));
  }
  ASSERT_TRUE((cache.IsCached(*cached, 102 * BLOCK, 2 * BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 104 * BLOCK, BLOCK)));
  stepping.Seek(110 * BLOCK);
  stepping.Advance();
  ASSERT_EQ(stepping.Read<uint64_t>(), ExpectedValue<uint64_t>(110 * BLOCK));
  EXPECT_FALSE((cache.IsCached(*cached, 111 * BLOCK, BLOCK)));
  stepping.Seek(110 * BLOCK);
  read_blocks(stepping, 1);
  ASSERT_EQ(stepping.Read<uint64_t>(), ExpectedValue<uint64_t>(111 * BLOCK));
  ASSERT_TRUE((cache.IsCached(*cached, 112 * BLOCK, 2 * BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 114 * BLOCK, BLOCK)));

  InputFileReader sequential(*cached);
  sequential.ReadAheadUntil(48 * BLOCK, ReadAheadSteps::SKIPPING);
  const auto step_to = [&](idx_t position) {
    while (sequential.Position() < position) {
      sequential.Advance();
      sequential.Read<uint64_t>();
      sequential.Skip(1024 - sizeof(uint64_t));
    }
  };
  step_to(8 * BLOCK);
  ASSERT_TRUE((cache.IsCached(*cached, 16 * BLOCK, 15 * BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 32 * BLOCK, BLOCK)));
  step_to(16 * BLOCK);
  EXPECT_FALSE((cache.IsCached(*cached, 32 * BLOCK, BLOCK)));
  step_to(24 * BLOCK);
  ASSERT_TRUE((cache.IsCached(*cached, 32 * BLOCK, 16 * BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 48 * BLOCK, BLOCK)));

  InputFileReader landing(*cached);
  landing.Seek(170 * BLOCK);
  landing.ReadAheadUntil(190 * BLOCK);
  ASSERT_EQ(landing.Read<uint64_t>(), ExpectedValue<uint64_t>(170 * BLOCK));
  landing.Seek(171 * BLOCK + 8 * 1024);
  ASSERT_EQ(landing.Read<uint64_t>(),
            ExpectedValue<uint64_t>(171 * BLOCK + 8 * 1024));
  EXPECT_FALSE((cache.IsCached(*cached, 172 * BLOCK, BLOCK)));

  InputFileReader values(*cached);
  values.Seek(131 * BLOCK - 4);
  ASSERT_EQ(values.Read<uint64_t>(), ExpectedValue<uint64_t>(131 * BLOCK - 4));
  ASSERT_TRUE((cache.IsCached(*cached, 132 * BLOCK, BLOCK)));
  InputFileReader exact(*cached);
  exact.Seek(121 * BLOCK - 4);
  data_t bytes[16];
  exact.ReadData(bytes, sizeof(bytes));
  ASSERT_TRUE((HoldsExpectedBytesAt(bytes, sizeof(bytes), 121 * BLOCK - 4)));
  EXPECT_FALSE((cache.IsCached(*cached, 122 * BLOCK, BLOCK)));
}

TEST_F(CachedFileReaderTest, TwoBlocksWhenReadAheadIsLimited) {
  constexpr idx_t in_flight =
    BlockCountOf(ExternalFileCache::MAX_FILE_IN_FLIGHT);
  constexpr idx_t first = in_flight + 8;
  constexpr idx_t blocks = 24;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "input_file_reader_read_ahead_budget.bin",
                (first + blocks) * BLOCK);
  auto cached = file.Open(cache, fs, "v1", true);

  fs.Hold(true);
  cache.Prefetch(*cached, 0, in_flight * BLOCK);
  for (idx_t block = first; block < first + blocks; block++) {
    fs.ReleaseRead(block * BLOCK);
  }
  bool read_back = true;
  {
    InputFileReader in(*cached);
    in.Seek(first * BLOCK);
    in.ReadAheadUntil((first + blocks) * BLOCK);
    for (idx_t offset = first * BLOCK; offset < (first + blocks) * BLOCK;
         offset += sizeof(uint64_t)) {
      read_back =
        read_back && in.Read<uint64_t>() == ExpectedValue<uint64_t>(offset);
    }
  }
  auto reads = fs.TakeReads();
  fs.Hold(false);
  ASSERT_TRUE((read_back));
  std::erase_if(reads, [&](const std::pair<idx_t, idx_t>& read) {
    return read.first < first * BLOCK;
  });
  std::sort(reads.begin(), reads.end());
  ASSERT_EQ(reads.size(), blocks / 2);
  for (idx_t i = 0; i < reads.size(); i++) {
    ASSERT_EQ(reads[i], (std::make_pair((first + 2 * i) * BLOCK, 2 * BLOCK)));
  }
}

TEST_F(CachedFileReaderTest, ReadAheadAfterSteppingBackOneBlock) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "input_file_reader_step_back.bin", 64 * BLOCK);
  auto cached = file.Open(cache, fs);

  InputFileReader in(*cached);
  in.ReadAheadUntil(64 * BLOCK, ReadAheadSteps::SCANNING);
  bool read_back = true;
  for (idx_t block = 1; block != 12; block++) {
    while (in.Position() < block * BLOCK + 64) {
      const auto at = in.Position();
      read_back =
        read_back && in.Read<uint64_t>() == ExpectedValue<uint64_t>(at);
    }
    in.Seek(block * BLOCK - 16);
  }
  ASSERT_TRUE((read_back));
  ASSERT_TRUE((cache.IsCached(*cached, 16 * BLOCK, 16 * BLOCK)));
}

TEST_F(CachedFileReaderTest, LongReadFetchesNeededBlocksTogether) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "input_file_reader_long.bin", 64 * BLOCK);
  auto cached = file.Open(cache, fs);

  InputFileReader in(*cached);
  std::vector<data_t> bytes(16 * BLOCK);
  in.Seek(BLOCK / 2);
  in.ReadData(bytes.data(), bytes.size());
  ASSERT_TRUE((HoldsExpectedBytesAt(bytes.data(), bytes.size(), BLOCK / 2)));
  ASSERT_EQ(in.Position(), 16 * BLOCK + BLOCK / 2);
  ASSERT_EQ(fs.ReadCount(), 1);
  ASSERT_TRUE((cache.IsCached(*cached, 0, 17 * BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 17 * BLOCK, BLOCK)));

  in.Seek(32 * BLOCK + 100);
  in.ReadOnce(bytes.data(), 8 * BLOCK);
  ASSERT_TRUE(
    (HoldsExpectedBytesAt(bytes.data(), 8 * BLOCK, 32 * BLOCK + 100)));
  ASSERT_EQ(in.Position(), 40 * BLOCK + 100);
  ASSERT_EQ(fs.ReadCount(), 2);
  EXPECT_FALSE((cache.IsCached(*cached, 32 * BLOCK, BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 39 * BLOCK, BLOCK)));

  in.Seek(50 * BLOCK - 10);
  in.ReadOnce(bytes.data(), 100);
  ASSERT_TRUE((HoldsExpectedBytesAt(bytes.data(), 100, 50 * BLOCK - 10)));
  ASSERT_EQ(in.Position(), 50 * BLOCK + 90);
  ASSERT_TRUE((cache.IsCached(*cached, 49 * BLOCK, 2 * BLOCK)));
  EXPECT_THROW(cached->ReadOnce(64 * BLOCK - 1, bytes.data(), 2),
               DataCorruptionException);
}

TEST_F(CachedFileReaderTest, MemoryReaderStopsAtEnd) {
  std::vector<data_t> data(1000);
  for (idx_t i = 0; i < data.size(); i++) {
    data[i] = ExpectedByte(i);
  }
  InputFileReader in{std::span<const data_t>(data)};
  ASSERT_TRUE((in));
  EXPECT_FALSE((in.File()));
  ASSERT_EQ(in.Peek(1000), data.data());
  EXPECT_FALSE((in.Peek(1001)));
  in.Seek(10);
  ASSERT_EQ(in.Read<uint32_t>(), ExpectedValue<uint32_t>(10));
  in.ReadAheadUntil(1000);
  const auto pin = in.Pin(900, 100);
  EXPECT_FALSE((pin.IsValid()));
  ASSERT_EQ(pin.Ptr(), data.data() + 900);
  ASSERT_EQ(pin.Size(), 100);
  EXPECT_THROW(in.Pin(900, 101), DataCorruptionException);
  data_t copy[100];
  in.Seek(500);
  in.ReadOnce(copy, sizeof(copy));
  ASSERT_TRUE((HoldsExpectedBytesAt(copy, sizeof(copy), 500)));
  ASSERT_EQ(in.Position(), 600);
  in.Seek(998);
  EXPECT_THROW(in.Read<uint32_t>(), DataCorruptionException);
  in.Seek(2000);
  EXPECT_THROW(in.Read<uint8_t>(), DataCorruptionException);
}

TEST_F(CachedFileReaderTest, MappedReadsAreInPlace) {
  constexpr idx_t SIZE = 3 * BLOCK + 123;
  constexpr idx_t PAGE = PageResidency::kPageSize;
  LocalFileSystem fs;
  TestFile file(test_dir() / "cached_file_mapped.bin", SIZE);
  auto mapped = fs.OpenInputFile(file.path, MappedFileAccess::RANDOM);
  ASSERT_TRUE((mapped->IsMapped()));
  ASSERT_TRUE((mapped->IsPaged()));
  ASSERT_EQ(mapped->GetSize(), SIZE);
  ASSERT_EQ(mapped->GetPath(), file.path);
  ASSERT_TRUE((mapped->Mapping()));
  ASSERT_TRUE((HoldsExpectedBytesAt(mapped->Data(), SIZE, 0)));

  const auto pin = mapped->Pin(BLOCK - 10, 20);
  EXPECT_FALSE((pin.IsValid()));
  ASSERT_EQ(pin.Ptr(), mapped->Data() + BLOCK - 10);
  ASSERT_EQ(pin.Size(), 20);
  EXPECT_THROW(mapped->Pin(SIZE - 1, 2), DataCorruptionException);

  InputFileReader in(*mapped);
  ASSERT_EQ(in.File().get(), mapped.get());
  ASSERT_EQ(in.Peek(SIZE), mapped->Data());
  in.Seek(2 * BLOCK - 3);
  in.ReadAheadUntil(SIZE);
  ASSERT_EQ(in.Read<uint64_t>(), ExpectedValue<uint64_t>(2 * BLOCK - 3));
  ASSERT_EQ(in.Pin(BLOCK - 10, 20).Ptr(), pin.Ptr());
  in.Seek(SIZE - 1);
  EXPECT_THROW(in.Read<uint16_t>(), DataCorruptionException);

  MemoryReader unchecked(*mapped);
  ASSERT_TRUE((unchecked));
  ASSERT_EQ(unchecked.File().get(), mapped.get());
  ASSERT_EQ(unchecked.Data(), mapped->Data());
  unchecked.Seek(BLOCK + 5);
  ASSERT_EQ(unchecked.Read<uint32_t>(), ExpectedValue<uint32_t>(BLOCK + 5));
  unchecked.Seek(SIZE - 1);
  data_t past[2];
  EXPECT_THROW(unchecked.ReadData(past, sizeof(past)), DataCorruptionException);

  ASSERT_EQ(mapped->Warm(0, 3 * PAGE), 0);
  mapped->MarkWarm(100, 2 * PAGE - 100);
  ASSERT_EQ(mapped->Warm(0, 3 * PAGE), 2 * PAGE);
  ASSERT_EQ(mapped->Warm(PAGE + 7, 100), 100);
  ASSERT_EQ(mapped->Warm(2 * PAGE, PAGE), 0);
  auto epoch = PageResidency::Epoch();
  PageResidency::Invalidate();
  ASSERT_EQ(mapped->Warm(0, 2 * PAGE), 0);
  ASSERT_TRUE((mapped->Evicted(0, 2 * PAGE, epoch)));
  ASSERT_EQ(epoch, PageResidency::Epoch());
  EXPECT_FALSE((mapped->Evicted(0, 2 * PAGE, epoch)));

  MemoryReader stepping(*mapped);
  stepping.ReadAheadUntil(SIZE, ReadAheadSteps::SKIPPING);
  InputFileReader stepping_checked(*mapped);
  stepping_checked.Seek(2 * BLOCK);
  stepping_checked.ReadAheadUntil(SIZE, ReadAheadSteps::SKIPPING);
  for (idx_t step = 0; step < 4; step++) {
    stepping.Advance();
    stepping.Skip(PAGE / 4);
    stepping_checked.Advance();
    stepping_checked.Skip(PAGE / 4);
  }
  ASSERT_EQ(mapped->Warm(PAGE, PAGE), 0);
  ASSERT_EQ(mapped->Warm(2 * BLOCK + PAGE, PAGE), 0);
  stepping.Advance();
  stepping_checked.Advance();
  ASSERT_EQ(mapped->Warm(PAGE, InputFile::HINT_CHUNK), InputFile::HINT_CHUNK);
  ASSERT_EQ(mapped->Warm(2 * BLOCK + PAGE, BLOCK - PAGE), BLOCK - PAGE);

  std::vector<data_t> copy(SIZE);
  in.Seek(0);
  in.ReadOnce(copy.data(), SIZE);
  ASSERT_TRUE((HoldsExpectedBytesAt(copy.data(), SIZE, 0)));
  ASSERT_EQ(in.Position(), SIZE);
  EXPECT_THROW(mapped->ReadOnce(1, copy.data(), SIZE), DataCorruptionException);

  FileRange ranges[] = {{BLOCK, 100}, {0, 10}, {SIZE - 1, 1}};
  mapped->Prefetch(ranges);
  mapped->Prefetch(BLOCK, SIZE);
  mapped->Hint(BLOCK, BLOCK);
  mapped->Evict(0, SIZE);
  ASSERT_TRUE((HoldsExpectedBytesAt(mapped->Data(), SIZE, 0)));

  TestFile empty(test_dir() / "cached_file_mapped_empty.bin", 0);
  auto none = fs.OpenInputFile(empty.path);
  ASSERT_TRUE((none->IsMapped()));
  ASSERT_EQ(none->GetSize(), 0);
  EXPECT_FALSE((none->Data()));
  EXPECT_FALSE((none->Mapping()));
  MemoryReader nothing(*none);
  ASSERT_TRUE((nothing));
  ASSERT_EQ(nothing.Position(), 0);
  EXPECT_THROW(InputFileReader(*none).Read<uint8_t>(), DataCorruptionException);
}

TEST_F(CachedFileReaderTest, ReadAheadAfterALongSeek) {
  constexpr idx_t SIZE = 64 * BLOCK;
  constexpr idx_t PAGE = PageResidency::kPageSize;
  LocalFileSystem fs;
  TestFile file(test_dir() / "read_ahead_landing.bin", SIZE);
  auto mapped = fs.OpenInputFile(file.path, MappedFileAccess::RANDOM);
  ASSERT_TRUE((mapped->IsMapped()));
  mapped->Evict(0, SIZE);

  const auto asked_at = [&](idx_t at) {
    return PageResidency::IsResident(mapped->Data() + at, PAGE)
             ? idx_t(0)
             : InputFile::HINT_CHUNK - PAGE;
  };

  MemoryReader reader(*mapped);
  reader.ReadAheadUntil(SIZE, ReadAheadSteps::SKIPPING);
  auto asked = asked_at(16 * BLOCK);
  reader.Seek(16 * BLOCK);
  reader.Advance();
  ASSERT_EQ(mapped->Warm(16 * BLOCK + PAGE, InputFile::HINT_CHUNK - PAGE),
            asked);

  reader.Seek(16 * BLOCK + 2 * PAGE);
  reader.Advance();
  ASSERT_EQ(mapped->Warm(16 * BLOCK + InputFile::HINT_CHUNK, PAGE), 0);

  asked = asked_at(40 * BLOCK);
  reader.Seek(40 * BLOCK);
  reader.Advance();
  ASSERT_EQ(mapped->Warm(40 * BLOCK + PAGE, InputFile::HINT_CHUNK - PAGE),
            asked);
  ASSERT_EQ(mapped->Warm(40 * BLOCK + InputFile::HINT_CHUNK, PAGE), 0);

  mapped->MarkWarm(56 * BLOCK, PAGE);
  reader.Seek(56 * BLOCK);
  reader.Advance();
  ASSERT_EQ(mapped->Warm(56 * BLOCK + PAGE, PAGE), 0);

  MemoryReader stopping(*mapped);
  stopping.ReadAheadUntil(4 * PAGE, ReadAheadSteps::SKIPPING);
  stopping.Seek(4 * PAGE);
  stopping.Advance();
  ASSERT_EQ(mapped->Warm(4 * PAGE, PAGE), 0);
}

TEST_F(CachedFileReaderTest,
       ReadAheadWaitsForNextRequestAfterBudgetExhaustion) {
  constexpr idx_t in_flight =
    BlockCountOf(ExternalFileCache::MAX_FILE_IN_FLIGHT);
  constexpr idx_t first = in_flight + 8;
  constexpr idx_t PAGE = PageResidency::kPageSize;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "read_ahead_window_rewind.bin",
                (first + 8) * BLOCK);
  auto cached = file.Open(cache, fs);

  fs.Hold(true);
  cache.Prefetch(*cached, 0, in_flight * BLOCK);
  InputFileReader reader(*cached);
  reader.Seek(first * BLOCK);
  reader.ReadAheadUntil((first + 8) * BLOCK, ReadAheadSteps::SKIPPING);
  for (idx_t at = first * BLOCK + PAGE / 4; at <= first * BLOCK + PAGE;
       at += PAGE / 4) {
    reader.Seek(at);
    reader.Advance();
  }
  const bool window_dropped = !cache.IsCached(*cached, first * BLOCK, BLOCK);
  fs.Hold(false);
  for (idx_t block = 0; block < in_flight; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, block), block)));
  }
  ASSERT_TRUE((window_dropped));

  for (idx_t at = first * BLOCK + PAGE + PAGE / 4;
       at <= first * BLOCK + 4 * PAGE; at += PAGE / 4) {
    reader.Seek(at);
    reader.Advance();
  }
  EXPECT_FALSE((cache.IsCached(*cached, (first + 2) * BLOCK, BLOCK)));

  reader.Seek(first * BLOCK);
  bool read_back = true;
  for (idx_t offset = first * BLOCK; offset < (first + 1) * BLOCK + 8;
       offset += sizeof(uint64_t)) {
    read_back =
      read_back && reader.Read<uint64_t>() == ExpectedValue<uint64_t>(offset);
  }
  ASSERT_TRUE((read_back));
  ASSERT_TRUE((cache.IsCached(*cached, (first + 2) * BLOCK, 2 * BLOCK)));
}

TEST_F(CachedFileReaderTest, ReadAheadResumesAfterLanding) {
  constexpr idx_t SIZE = 64 * BLOCK;
  constexpr idx_t PAGE = PageResidency::kPageSize;
  LocalFileSystem fs;
  TestFile file(test_dir() / "read_ahead_landed.bin", SIZE);
  auto mapped = fs.OpenInputFile(file.path, MappedFileAccess::RANDOM);
  ASSERT_TRUE((mapped->IsMapped()));
  mapped->Evict(0, SIZE);

  MemoryReader reader(*mapped);
  reader.ReadAheadUntil(SIZE, ReadAheadSteps::SKIPPING);
  reader.Seek(16 * BLOCK);
  reader.Landed();
  reader.Advance();
  ASSERT_EQ(mapped->Warm(16 * BLOCK, InputFile::HINT_CHUNK), 0);

  for (idx_t at = 16 * BLOCK + PAGE / 4; at <= 16 * BLOCK + PAGE;
       at += PAGE / 4) {
    reader.Seek(at);
    reader.Landed();
    reader.Advance();
  }
  ASSERT_EQ(mapped->Warm(16 * BLOCK + PAGE, InputFile::HINT_CHUNK),
            InputFile::HINT_CHUNK);

  reader.Seek(40 * BLOCK);
  reader.Landed();
  reader.Advance();
  ASSERT_EQ(mapped->Warm(40 * BLOCK, InputFile::HINT_CHUNK), 0);
}

TEST_F(CachedFileReaderTest, ReadAheadWindowRetainsCoverageAfterSeek) {
  constexpr idx_t MAX = 16 * BLOCK;
  const auto asks = [](FileRange range, idx_t offset, idx_t size) {
    return range.offset == offset && range.size == size;
  };
  ReadAheadWindow window;
  window.Arm(0, 100 * BLOCK, BLOCK);
  ASSERT_TRUE((asks(window.Extend(0, MAX), 0, BLOCK)));
  ASSERT_TRUE((asks(window.Extend(BLOCK / 2, MAX), BLOCK, 2 * BLOCK)));
  window.Landed(2 * BLOCK);
  ASSERT_TRUE((asks(window.Extend(2 * BLOCK, MAX), 3 * BLOCK, 4 * BLOCK)));
  window.Landed(40 * BLOCK);
  ASSERT_TRUE((asks(window.Extend(40 * BLOCK, MAX), 40 * BLOCK, BLOCK)));
}

TEST_F(CachedFileReaderTest, MappedReadsLargerThanTheKernelWindow) {
  constexpr idx_t SIZE = 160ULL * 1024 * 1024;
  LocalFileSystem fs;
  const auto path = (test_dir() / "cached_file_mapped_large.bin").string();
  fs.TryRemoveFile(path);
  {
    auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                      FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    data_t last = 42;
    handle->Write(QueryContext(), &last, 1, SIZE - 1);
  }
  {
    auto mapped = fs.OpenInputFile(path, MappedFileAccess::SEQUENTIAL);
    std::vector<data_t> bytes(SIZE, 0xFF);
    mapped->ReadOnce(0, bytes.data(), SIZE);
    ASSERT_EQ(bytes[0], 0);
    ASSERT_EQ(bytes[SIZE / 2], 0);
    ASSERT_EQ(bytes[SIZE - 2], 0);
    ASSERT_EQ(bytes[SIZE - 1], 42);
  }
  fs.RemoveFile(path);
}

}  // namespace
}  // namespace duckdb::cache_test
