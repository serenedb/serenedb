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
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"

namespace duckdb::cache_test {
namespace {

class ExternalFileCacheTest : public TestBase {};

TEST_F(ExternalFileCacheTest, PinsHoldBlockBytes) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_pins.bin", 5 * BLOCK + 1000);
  auto cached = file.Open(cache, fs);

  ASSERT_EQ(BlockCountOf(cached->GetSize()), 6);
  for (idx_t block = 0; block < 6; block++) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((pin.Size() == (block == 5 ? 1000 : BLOCK)));
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  ASSERT_EQ(fs.ReadCount(), 6);

  for (idx_t block = 0; block < 6; block++) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  ASSERT_EQ(fs.ReadCount(), 6);
}

TEST_F(ExternalFileCacheTest, EmptyReadsDoNotFetch) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_no_bytes.bin", 3 * BLOCK);
  auto cached = file.Open(cache, fs);
  ASSERT_TRUE((cache.PinRange(*cached, BLOCK, 0).empty()));
  const auto none = cached->PinCopy(BLOCK, 0);
  ASSERT_FALSE((none.IsValid()));
  ASSERT_EQ(none.Size(), 0);
  EXPECT_THROW(cached->PinCopy(2 * BLOCK, BLOCK + 1), DataCorruptionException);
  ASSERT_EQ(fs.ReadCount(), 0);

  auto memory = cache.CreateUnbackedFile("memory://no_bytes/file");
  {
    ExternalFileCacheAppender appender(memory);
    appender.Commit(0);
    ASSERT_EQ(appender.Size(), 0);
  }
  AppendBlocks(memory, 2, [](idx_t block) { return block + 1; });
  ASSERT_EQ(cache.Pin(*memory, 1).Ptr()[0], 2);
}

TEST_F(ExternalFileCacheTest, PinBytesAsContiguousRange) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_pin_bytes.bin",
                5 * BLOCK + 1000);
  auto cached = file.Open(cache, fs);

  const auto holds = [](const FilePin& pin, idx_t offset) {
    for (idx_t i = 0; i < pin.Size(); i++) {
      if (pin.Ptr()[i] != ExpectedByte(offset + i)) {
        return false;
      }
    }
    return true;
  };
  auto inside = cache.PinBytes(*cached, BLOCK + 100, 1000);
  ASSERT_EQ(inside.Size(), 1000);
  ASSERT_TRUE((holds(inside, BLOCK + 100)));
  auto block = cache.Pin(*cached, 1);
  ASSERT_EQ(inside.Ptr(), block.Ptr() + 100);

  auto across = cache.PinBytes(*cached, 2 * BLOCK - 16, 2 * BLOCK + 32);
  ASSERT_EQ(across.Size(), 2 * BLOCK + 32);
  ASSERT_TRUE((holds(across, 2 * BLOCK - 16)));

  auto tail = cache.PinBytes(*cached, 5 * BLOCK + 900, 100);
  ASSERT_EQ(tail.Size(), 100);
  ASSERT_TRUE((holds(tail, 5 * BLOCK + 900)));
}

TEST_F(ExternalFileCacheTest, SharedCopiesAcrossBlocks) {
  const tests::MemoryLimit limit_memory{16 * BLOCK};
  const tests::WorkerThreads workers{1};

  const SpillSize no_copies{0};
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_copies.bin", 40 * BLOCK);
  auto cached = file.Open(cache, fs);
  constexpr idx_t SHORT = BLOCK - 100;
  constexpr idx_t LONG = 4 * BLOCK + 8;
  constexpr idx_t LONG_SIZE = 2 * BLOCK;

  const_data_ptr_t copied;
  {
    auto first = cached->PinCopy(SHORT, 300);
    auto second = cached->PinCopy(SHORT, 300);
    ASSERT_EQ(first.Size(), 300);
    ASSERT_TRUE((HoldsExpectedBytesAt(first, SHORT)));
    ASSERT_EQ(first.Ptr(), second.Ptr());
    copied = first.Ptr();
  }
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{0, 2 * BLOCK}}));
  ASSERT_EQ(cached->PinCopy(SHORT, 300).Ptr(), copied);

  {
    const InputFileReader reader(*cached);
    auto inside = reader.PinShared(BLOCK + 100, 8192);
    ASSERT_EQ(inside.Ptr(), (cache.Pin(*cached, 1).Ptr() + 100));
    auto across = reader.PinShared(2 * BLOCK - 4096, 8192);
    ASSERT_TRUE((HoldsExpectedBytesAt(across, 2 * BLOCK - 4096)));
    ASSERT_EQ(across.Ptr(), (cached->PinCopy(2 * BLOCK - 4096, 8192).Ptr()));
    auto few = reader.PinShared(2 * BLOCK - 100, 300);
    ASSERT_TRUE((HoldsExpectedBytesAt(few, 2 * BLOCK - 100)));
    ASSERT_NE(few.Ptr(), (reader.PinShared(2 * BLOCK - 100, 300).Ptr()));
  }
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{2 * BLOCK, BLOCK}}));

  auto& buffers = irs::Runtime::Get().Buffers();
  const auto limit = buffers.GetMaxMemory();
  {
    auto kept = cached->PinCopy(LONG, LONG_SIZE);
    ASSERT_TRUE((HoldsExpectedBytesAt(kept, LONG)));
    ASSERT_EQ(fs.TakeReads(),
              (std::vector<std::pair<idx_t, idx_t>>{{4 * BLOCK, 3 * BLOCK}}));
    buffers.SetMemoryLimit(buffers.GetUsedMemory() - BLOCK);
    buffers.SetMemoryLimit(limit);
  }
  ASSERT_FALSE((cache.IsCached(*cached, 5 * BLOCK, BLOCK)));
  ASSERT_TRUE((cache.IsCached(*cached, 4 * BLOCK, BLOCK)));
  ASSERT_TRUE((cache.IsHeld(*cached, LONG, LONG_SIZE)));
  ASSERT_TRUE((cached->IsResident(LONG, LONG_SIZE)));
  ASSERT_EQ(cached->Warm(LONG, LONG_SIZE), LONG_SIZE);
  ASSERT_FALSE((cached->Hint(LONG, LONG_SIZE)));
  cached->Prefetch(LONG, LONG_SIZE);
  FileRange ranges[] = {{39 * BLOCK, BLOCK}, {LONG, LONG_SIZE}};
  cached->Prefetch(ranges);
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, 39), 39)));
  ASSERT_TRUE((HoldsExpectedBytesAt(cached->PinCopy(LONG, LONG_SIZE), LONG)));
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{39 * BLOCK, BLOCK}}));

  FileRange hinted[] = {{LONG, LONG_SIZE},
                        {LONG + LONG_SIZE, 8 * BLOCK - LONG - LONG_SIZE}};
  cached->Hint(hinted);
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, 7), 7)));
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{7 * BLOCK, BLOCK}}));

  buffers.SetMemoryLimit(buffers.GetUsedMemory() - BLOCK);
  buffers.SetMemoryLimit(limit);
  ASSERT_FALSE((cache.IsHeld(*cached, LONG, LONG_SIZE)));
  ASSERT_TRUE((cache.IsCached(*cached, 4 * BLOCK, BLOCK)));
  ASSERT_TRUE((cache.IsCached(*cached, 39 * BLOCK, BLOCK)));
  ASSERT_TRUE((HoldsExpectedBytesAt(cached->PinCopy(LONG, LONG_SIZE), LONG)));
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{5 * BLOCK, BLOCK}}));

  auto held = cached->PinCopy(LONG, LONG_SIZE);
  cache.SetEnabled(false);
  cache.SetEnabled(true);
  ASSERT_TRUE((HoldsExpectedBytesAt(held, LONG)));
  ASSERT_FALSE((cache.IsHeld(*cached, LONG, LONG_SIZE)));
  {
    auto again = cached->PinCopy(LONG, LONG_SIZE);
    ASSERT_TRUE((HoldsExpectedBytesAt(again, LONG)));
    ASSERT_NE(again.Ptr(), held.Ptr());
    ASSERT_EQ(again.Ptr(), (cached->PinCopy(LONG, LONG_SIZE).Ptr()));
  }
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{4 * BLOCK, 3 * BLOCK}}));

  constexpr idx_t TOGETHER = 20 * BLOCK + 8;
  {
    constexpr idx_t READERS = 8;
    std::vector<FilePin> pins(READERS);
    std::vector<std::thread> threads;
    threads.reserve(READERS);
    for (idx_t i = 0; i < READERS; i++) {
      threads.emplace_back(
        [&, i] { pins[i] = cached->PinCopy(TOGETHER, LONG_SIZE); });
    }
    for (auto& thread : threads) {
      thread.join();
    }
    for (auto& pin : pins) {
      ASSERT_TRUE((HoldsExpectedBytesAt(pin, TOGETHER)));
      ASSERT_EQ(pin.Ptr(), pins[0].Ptr());
    }
  }
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{20 * BLOCK, 3 * BLOCK}}));

  constexpr idx_t FORBIDDEN = 10 * BLOCK + 8;
  fs.NoStore(true);
  {
    auto first = cached->PinCopy(FORBIDDEN, LONG_SIZE);
    auto second = cached->PinCopy(FORBIDDEN, LONG_SIZE);
    ASSERT_TRUE((HoldsExpectedBytesAt(first, FORBIDDEN)));
    ASSERT_TRUE((HoldsExpectedBytesAt(second, FORBIDDEN)));
    ASSERT_NE(first.Ptr(), second.Ptr());
  }
  ASSERT_TRUE((cached->ReuseForbidden()));
  ASSERT_FALSE((cache.IsHeld(*cached, FORBIDDEN, LONG_SIZE)));
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{10 * BLOCK, 3 * BLOCK},
                                                  {10 * BLOCK, 3 * BLOCK}}));
}

TEST_F(ExternalFileCacheTest, SharedPinsSurviveDroppingBlocks) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_shared_pins.bin", 8 * BLOCK);
  auto cached = file.Open(cache, fs);

  auto pin = cache.Pin(*cached, 0);
  auto shared = pin.Share(100, 1000);
  ASSERT_TRUE((shared.IsValid()));
  ASSERT_EQ(shared.Ptr(), pin.Ptr() + 100);
  ASSERT_EQ(shared.Size(), 1000);
  pin.Reset();
  ASSERT_TRUE((cache.IsCached(*cached, 0, BLOCK)));
  auto copy = cache.PinBytes(*cached, BLOCK - 10, 20);
  auto copy_shared = copy.Share(5, 10);
  ASSERT_EQ(copy_shared.Ptr(), copy.Ptr() + 5);
  cache.ForgetFile(file.path);
  EXPECT_FALSE((cache.IsCached(*cached, 0, BLOCK)));
  for (idx_t i = 0; i < shared.Size(); i++) {
    ASSERT_EQ(shared.Ptr()[i], ExpectedByte(100 + i));
  }
  copy.Reset();
  for (idx_t i = 0; i < copy_shared.Size(); i++) {
    ASSERT_EQ(copy_shared.Ptr()[i], ExpectedByte(BLOCK - 5 + i));
  }
}

TEST_F(ExternalFileCacheTest, UnchangedReopenSharesBlocks) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_reopen.bin", 3 * BLOCK);
  {
    auto cached = file.Open(cache, fs);
    auto pin = cache.Pin(*cached, 1);
  }
  auto again = file.Open(cache, fs);
  auto pin = cache.Pin(*again, 1);
  ASSERT_TRUE((HoldsExpectedBytes(pin, 1)));
  ASSERT_EQ(fs.ReadCount(), 1);

  auto changed = file.Open(cache, fs, "v2");
  auto changed_pin = cache.Pin(*changed, 1);
  ASSERT_EQ(fs.ReadCount(), 2);
}

TEST_F(ExternalFileCacheTest, SameTagDifferentSizesDoNotShareBlocks) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  const TestFile file(test_dir() / "external_file_cache_other_size.bin",
                      3 * BLOCK);
  const auto open = [&](idx_t size) {
    ExternalFileCacheFileInfo info;
    info.validation.file_size = size;
    info.validation.version_tag = "v1";
    return cache.OpenFile(
      file.path, info, true,
      fs.OpenFile(file.path, FileFlags::FILE_FLAGS_READ |
                               FileFlags::FILE_FLAGS_PARALLEL_ACCESS));
  };
  const auto shorter = open(BLOCK + 1000);
  const auto last = cache.Pin(*shorter, 1);
  ASSERT_EQ(last.Size(), 1000);
  ASSERT_TRUE((HoldsExpectedBytes(last, 1)));

  const auto longer = open(3 * BLOCK);
  EXPECT_FALSE((cache.IsCached(*longer, BLOCK, BLOCK)));
  const auto grown = cache.Pin(*longer, 1);
  ASSERT_EQ(grown.Size(), BLOCK);
  ASSERT_TRUE((HoldsExpectedBytes(grown, 1)));
  ASSERT_EQ(fs.ReadCount(), 2);

  const auto shrunk = open(BLOCK + 1000);
  EXPECT_FALSE((cache.IsCached(*shrunk, BLOCK, 1000)));
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*shrunk, 1), 1)));
  ASSERT_EQ(fs.ReadCount(), 3);
  ASSERT_TRUE((HoldsExpectedBytes(last, 1)));
}

TEST_F(ExternalFileCacheTest, ConcurrentReadersFetchOnce) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_once.bin", 4 * BLOCK);
  auto cached = file.Open(cache, fs);

  fs.Hold(true);
  std::atomic<idx_t> correct{0};
  TaskExecutor executor(irs::Runtime::Get().Scheduler());
  for (idx_t i = 0; i < 16; i++) {
    executor.ScheduleTask(
      [&] {
        auto pin = cache.Pin(*cached, 2);
        if (HoldsExpectedBytes(pin, 2)) {
          correct++;
        }
      },
      "ExternalFileCacheTestTask");
  }
  fs.AwaitReads(1);
  fs.Hold(false);
  executor.WorkOnTasks();
  ASSERT_EQ(correct, 16);
  ASSERT_EQ(fs.ReadCount(), 1);
}

TEST_F(ExternalFileCacheTest, WaitingReaderStartsQueuedFetch) {
  const tests::WorkerThreads workers{2};

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_fetch_itself.bin", 4 * BLOCK);
  auto cached = file.Open(cache, fs);

  auto& scheduler = irs::Runtime::Get().Scheduler();
  absl::Mutex lock;
  bool release = false;
  std::atomic<bool> occupied{false};
  TaskExecutor busy(scheduler,
                    scheduler.CreateAccount(SchedulerClass::FOREGROUND));
  busy.ScheduleTask(
    [&] {
      occupied = true;
      lock.Lock();
      lock.Await(absl::Condition(&release));
      lock.Unlock();
    },
    "ExternalFileCacheOccupyWorker");
  for (idx_t i = 0; i < 3000 && !occupied.load(); i++) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_TRUE((occupied.load()));

  cached->ReadAhead(0, BLOCK, 0);
  std::atomic<bool> pinned{false};
  bool correct = false;
  std::thread reader([&] {
    auto pin = cache.Pin(*cached, 0);
    correct = HoldsExpectedBytes(pin, 0);
    pinned = true;
  });
  for (idx_t i = 0; i < 1000 && !pinned.load(); i++) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  const bool in_time = pinned.load();
  {
    absl::MutexLock guard(lock);
    release = true;
  }
  reader.join();
  busy.WorkOnTasks();
  ASSERT_TRUE((in_time));
  ASSERT_TRUE((correct));
}

TEST_F(ExternalFileCacheTest, PrefetchMergeGapAndRequestCap) {
  constexpr idx_t RANGE = REQUEST_BLOCKS + 2 * PIECE_BLOCKS + PIECE_BLOCKS / 4;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_prefetch.bin",
                2 * RANGE * BLOCK);
  auto cached = file.Open(cache, fs);

  for (idx_t block : {10, 11, 30}) {
    cache.Pin(*cached, block);
  }
  fs.TakeReads();

  cache.Prefetch(*cached, 0, RANGE * BLOCK);
  for (idx_t block = 0; block < RANGE; block++) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  auto reads = fs.TakeReads();
  idx_t covered = 0;
  for (auto& read : reads) {
    ASSERT_LE(read.second, PIECE_SIZE);
    ASSERT_EQ(read.first % BLOCK, 0);
    covered += read.second;
  }
  ASSERT_EQ(reads.size(), REQUEST_BLOCKS / PIECE_BLOCKS + 3);
  ASSERT_EQ(covered, RANGE * BLOCK);
}

TEST_F(ExternalFileCacheTest, NearbyRangesShareRequests) {
  constexpr idx_t GAP_BLOCKS = ExternalFileCache::MERGE_GAP / BLOCK;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_prefetch_ranges.bin",
                64 * BLOCK);
  auto cached = file.Open(cache, fs);

  FileRange ranges[] = {
    {40 * BLOCK, BLOCK}, {(1 + GAP_BLOCKS) * BLOCK, BLOCK}, {BLOCK + 5, 10}};
  cache.Prefetch(*cached, ranges, ExternalFileCachePrefetch::NEED);
  for (idx_t block = 1; block <= 1 + GAP_BLOCKS; block++) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  auto pin = cache.Pin(*cached, 40);
  ASSERT_TRUE((HoldsExpectedBytes(pin, 40)));
  auto reads = fs.TakeReads();
  std::sort(reads.begin(), reads.end());
  ASSERT_EQ(reads, (std::vector<std::pair<idx_t, idx_t>>{
                     {BLOCK, (1 + GAP_BLOCKS) * BLOCK}, {40 * BLOCK, BLOCK}}));
}

TEST_F(ExternalFileCacheTest, RangesBeyondRequestCapStaySeparate) {
  const tests::ScopedSetting external_file_cache_remote_max_block_size{
    "external_file_cache_remote_max_block_size", Value::UBIGINT(262144)};
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_prefetch_apart.bin",
                64 * BLOCK);
  auto cached = file.Open(cache, fs);

  FileRange ranges[] = {{40 * BLOCK, BLOCK},
                        {5 * BLOCK, BLOCK},
                        {BLOCK + 5, 10},
                        {11 * BLOCK, 7},
                        {10 * BLOCK, BLOCK}};
  cache.Prefetch(*cached, ranges, ExternalFileCachePrefetch::NEED);
  for (const idx_t block : {1, 5, 10, 11, 40}) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  auto reads = fs.TakeReads();
  std::sort(reads.begin(), reads.end());
  ASSERT_EQ(reads,
            (std::vector<std::pair<idx_t, idx_t>>{{BLOCK, BLOCK},
                                                  {5 * BLOCK, BLOCK},
                                                  {10 * BLOCK, 2 * BLOCK},
                                                  {40 * BLOCK, BLOCK}}));
}

TEST_F(ExternalFileCacheTest, PageHintsRespectOrderingAndBudget) {
  constexpr idx_t PAGE = PageResidency::kPageSize;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_hinted_ranges.bin",
                64 * BLOCK);
  auto cached = file.Open(cache, fs);

  FileRange ranges[] = {{2 * BLOCK - 100, 50},
                        {2 * BLOCK + PAGE - 100, 200},
                        {10 * BLOCK, 10},
                        {20 * BLOCK, BLOCK},
                        {30 * BLOCK, BLOCK}};

  ASSERT_EQ(cached->Hint(ranges, PAGE + 200 + 10 + 5), 0);
  for (const idx_t block : {1, 2, 10, 20}) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  EXPECT_FALSE((cache.IsCached(*cached, 30 * BLOCK, BLOCK)));
  auto reads = fs.TakeReads();
  std::sort(reads.begin(), reads.end());
  ASSERT_EQ(reads,
            (std::vector<std::pair<idx_t, idx_t>>{
              {BLOCK, 2 * BLOCK}, {10 * BLOCK, BLOCK}, {20 * BLOCK, BLOCK}}));

  FileRange again[] = {{2 * BLOCK - 100, 50}};
  ASSERT_EQ(cached->Hint(again, 1000), 950);

  FileRange near[] = {{40 * BLOCK, 10}, {42 * BLOCK, 10}, {50 * BLOCK, 10}};
  cached->Hint(near);
  for (const idx_t block : {40, 42, 50}) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  reads = fs.TakeReads();
  std::sort(reads.begin(), reads.end());
  ASSERT_EQ(reads, (std::vector<std::pair<idx_t, idx_t>>{
                     {40 * BLOCK, 3 * BLOCK}, {50 * BLOCK, BLOCK}}));
}

TEST_F(ExternalFileCacheTest, BridgingCachedBlocksSavesARequest) {
  const auto fetches = [this](idx_t piece, idx_t held, idx_t first,
                              idx_t count) {
    const tests::ScopedSetting external_file_cache_remote_max_block_size{
      "external_file_cache_remote_max_block_size", Value::UBIGINT(piece)};
    CountingSourceFileSystem fs;
    ExternalFileCache cache;
    TestFile file(test_dir() / "external_file_cache_bridged.bin", 64 * BLOCK);
    auto cached = file.Open(cache, fs);
    EXPECT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, held), held)));
    fs.TakeReads();
    PrefetchNeeded(cache, *cached, first * BLOCK, count * BLOCK);
    for (idx_t block = first; block < first + count; block++) {
      EXPECT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, block), block)));
    }
    auto reads = fs.TakeReads();
    std::sort(reads.begin(), reads.end());
    return reads;
  };

  ASSERT_EQ(fetches(32 * BLOCK, 11, 10, 3),
            (std::vector<std::pair<idx_t, idx_t>>{{10 * BLOCK, 3 * BLOCK}}));

  ASSERT_EQ(fetches(2 * BLOCK, 5, 3, 5),
            (std::vector<std::pair<idx_t, idx_t>>{{3 * BLOCK, 2 * BLOCK},
                                                  {6 * BLOCK, 2 * BLOCK}}));
}

TEST_F(ExternalFileCacheTest, UnusedBlocksEvictedFirst) {
  const tests::WorkerThreads workers{1};

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_unused.bin", 8 * BLOCK);
  auto cached = file.Open(cache, fs, "v1", true);
  for (idx_t block = 0; block < 8; block++) {
    cache.Pin(*cached, block);
  }
  cache.MarkUnused(*cached, 4 * BLOCK + BLOCK / 2, 4 * BLOCK);
  auto& buffers = irs::Runtime::Get().Buffers();
  const auto before = buffers.GetMaxMemory();
  absl::Cleanup restore = [&] { buffers.SetMemoryLimit(before); };
  buffers.SetMemoryLimit(buffers.GetUsedMemory() - 3 * BLOCK);
  for (idx_t block = 0; block < 8; block++) {
    ASSERT_EQ(cache.IsCached(*cached, block * BLOCK, BLOCK), (block < 5));
  }
}

TEST_F(ExternalFileCacheTest, NeededReadExceedsHintBudget) {
  constexpr idx_t in_flight =
    BlockCountOf(ExternalFileCache::MAX_FILE_IN_FLIGHT);

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_need.bin",
                (in_flight + 44) * BLOCK);
  auto cached = file.Open(cache, fs);

  fs.Hold(true);
  cache.Prefetch(*cached, 0, in_flight * BLOCK);
  cache.Prefetch(*cached, in_flight * BLOCK, 4 * BLOCK);
  const bool hint_dropped =
    !cache.IsCached(*cached, in_flight * BLOCK, 4 * BLOCK);
  PrefetchNeeded(cache, *cached, in_flight * BLOCK, 4 * BLOCK);
  const bool need_started =
    cache.IsCached(*cached, in_flight * BLOCK, 4 * BLOCK);
  fs.Hold(false);
  ASSERT_TRUE((hint_dropped));
  ASSERT_TRUE((need_started));
  for (idx_t block = 0; block < in_flight + 4; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, block), block)));
  }
}

TEST_F(ExternalFileCacheTest, ReadAheadPastBudgetCoversNeededBytes) {
  constexpr idx_t in_flight =
    BlockCountOf(ExternalFileCache::MAX_FILE_IN_FLIGHT);
  constexpr idx_t first = in_flight + 8;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_read_ahead_needed.bin",
                (first + 8) * BLOCK);
  auto cached = file.Open(cache, fs);

  fs.Hold(true);
  cache.Prefetch(*cached, 0, in_flight * BLOCK);
  const auto needed =
    cached->ReadAhead(first * BLOCK + 100, 8 * BLOCK - 100, 3 * BLOCK);
  const bool needed_asked = cache.IsCached(*cached, first * BLOCK, 4 * BLOCK);
  const bool rest_dropped =
    !cache.IsCached(*cached, (first + 4) * BLOCK, BLOCK);
  const auto hinted = cached->ReadAhead((first + 4) * BLOCK, 4 * BLOCK, 0);
  const auto held = cached->ReadAhead(first * BLOCK, 4 * BLOCK, 0);
  fs.Hold(false);
  ASSERT_EQ(needed, (first + 4) * BLOCK);
  ASSERT_TRUE((needed_asked));
  ASSERT_TRUE((rest_dropped));
  ASSERT_EQ(hinted, (first + 4) * BLOCK);
  ASSERT_EQ(held, (first + 4) * BLOCK);
  for (idx_t block = first; block < first + 4; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, block), block)));
  }
}

TEST_F(ExternalFileCacheTest, BurstLimitAndCallerPriority) {
  constexpr idx_t PIECES = ExternalFileCache::MAX_BURST / PIECE_SIZE;
  constexpr idx_t PREFETCHED = (PIECES + 8) * PIECE_BLOCKS;

  const tests::WorkerThreads workers{2 * PIECES};
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_burst.bin",
                (PREFETCHED + 1) * BLOCK);
  auto cached = file.Open(cache, fs);

  fs.Hold(true);
  PrefetchNeeded(cache, *cached, 0, PREFETCHED * BLOCK);
  fs.AwaitReads(PIECES);
  EXPECT_FALSE((fs.AwaitReadsFor(PIECES + 1, absl::Milliseconds(200))));

  auto caller = std::async(std::launch::async,
                           [&] { return cache.Pin(*cached, PREFETCHED); });
  EXPECT_FALSE((fs.AwaitReadsFor(PIECES + 1, absl::Milliseconds(200))));
  const auto held = fs.TakeReads();
  ASSERT_EQ(held.size(), PIECES);
  for (auto& read : held) {
    ASSERT_EQ(read.second, PIECE_SIZE);
  }
  fs.ReleaseRead(held.front().first);
  fs.AwaitReads(1);
  EXPECT_FALSE((fs.AwaitReadsFor(2, absl::Milliseconds(200))));
  ASSERT_EQ(fs.TakeReads().front().first, PREFETCHED * BLOCK);

  fs.Hold(false);
  ASSERT_TRUE((HoldsExpectedBytes(caller.get(), PREFETCHED)));
  for (idx_t block = 0; block < PREFETCHED; block += PIECE_BLOCKS) {
    ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, block), block)));
  }
}

TEST_F(ExternalFileCacheTest, AwaitedFetchPrecedesPrefetch) {
  constexpr idx_t PIECES = ExternalFileCache::MAX_BURST / PIECE_SIZE;
  constexpr idx_t PREFETCHED = (PIECES + 8) * PIECE_BLOCKS;

  const tests::WorkerThreads workers{2 * PIECES};
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile prefetched_file(
    test_dir() / "external_file_cache_awaited_prefetched.bin",
    PREFETCHED * BLOCK);
  TestFile read_file(test_dir() / "external_file_cache_awaited_read.bin",
                     4 * BLOCK);
  auto prefetched = prefetched_file.Open(cache, fs);
  auto cached = read_file.Open(cache, fs);

  fs.Hold(true);
  PrefetchNeeded(cache, *prefetched, 0, PREFETCHED * BLOCK);
  fs.AwaitReads(PIECES);
  auto reader = std::async(std::launch::async, [&] {
    InputFileReader in(*cached);
    in.Seek(BLOCK);
    in.ReadAheadUntil(3 * BLOCK);
    return in.Read<uint64_t>();
  });
  const bool gated = !fs.AwaitReadsFor(PIECES + 1, absl::Milliseconds(200));
  const auto held = fs.TakeReads();
  fs.ReleaseRead(held.front().first);
  fs.AwaitReads(1);
  const auto next = fs.TakeReads().front();
  fs.Hold(false);
  ASSERT_TRUE((gated));
  ASSERT_EQ(held.size(), PIECES);
  ASSERT_EQ(next, (std::make_pair(BLOCK, 2 * BLOCK)));
  ASSERT_EQ(reader.get(), ExpectedValue<uint64_t>(BLOCK));
}

TEST_F(ExternalFileCacheTest, PublishEachPieceAsItArrives) {
  const tests::WorkerThreads workers{4};
  constexpr idx_t RUN = 4 * PIECE_BLOCKS;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_pieces.bin", RUN * BLOCK);
  auto cached = file.Open(cache, fs);

  fs.Hold(true);
  cache.Prefetch(*cached, 0, RUN * BLOCK);
  const bool concurrent = fs.AwaitReadsFor(4, absl::Seconds(10));
  fs.ReleaseRead(0);
  std::atomic<bool> right{false};
  Signal pinned;
  TaskExecutor executor(irs::Runtime::Get().Scheduler());
  executor.ScheduleTask(
    [&] {
      absl::Cleanup done = [&] { pinned.Set(); };
      right = HoldsExpectedBytes(cache.Pin(*cached, 0), 0);
    },
    "ExternalFileCacheTestTask");
  const bool first_landed = pinned.AwaitFor(absl::Seconds(10));
  fs.Hold(false);
  executor.WorkOnTasks();
  ASSERT_TRUE((concurrent));
  ASSERT_TRUE((first_landed));
  ASSERT_TRUE((right));

  auto pins = cache.PinRange(*cached, 0, RUN * BLOCK);
  ASSERT_EQ(pins.size(), RUN);
  for (idx_t block = 0; block < RUN; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(pins[block], block)));
  }
  auto reads = fs.TakeReads();
  ASSERT_EQ(reads.size(), 4);
  idx_t covered = 0;
  for (auto& read : reads) {
    ASSERT_LE(read.second, PIECE_SIZE);
    covered += read.second;
  }
  ASSERT_EQ(covered, RUN * BLOCK);
}

TEST_F(ExternalFileCacheTest, PublishEachBlockAsItArrives) {
  const tests::WorkerThreads workers{4};

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_arrival.bin", 6 * BLOCK);
  auto cached = file.Open(cache, fs);

  absl::Cleanup arrive = [&] { fs.Arrive(std::numeric_limits<idx_t>::max()); };

  fs.Arrive(1);
  PrefetchNeeded(cache, *cached, 0, 4 * BLOCK);
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, 0), 0)));
  ASSERT_TRUE((cache.TryPinRange(*cached, BLOCK, BLOCK).empty()));
  fs.Arrive(3);
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, 2), 2)));
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, 1), 1)));
  ASSERT_TRUE((cache.TryPinRange(*cached, 3 * BLOCK, BLOCK).empty()));

  fs.Fail(1);
  fs.Arrive(4);
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, 3), 3)));
  ASSERT_TRUE((cache.IsCached(*cached, 0, 4 * BLOCK)));
  auto reads = fs.TakeReads();
  ASSERT_EQ(reads, (std::vector<std::pair<idx_t, idx_t>>{{0, 4 * BLOCK},
                                                         {3 * BLOCK, BLOCK}}));

  fs.NoStore(true);
  auto pins = cache.PinRange(*cached, 4 * BLOCK, 2 * BLOCK);
  ASSERT_EQ(pins.size(), 2);
  ASSERT_TRUE((HoldsExpectedBytes(pins[0], 4)));
  ASSERT_TRUE((HoldsExpectedBytes(pins[1], 5)));
  ASSERT_FALSE((cache.IsCached(*cached, 4 * BLOCK, 2 * BLOCK)));
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{4 * BLOCK, 2 * BLOCK}}));
}

TEST_F(ExternalFileCacheTest, BlockSizeBelongsToTheFileVersion) {
  CountingSourceFileSystem large_fs;
  CountingSourceFileSystem small_fs;
  ExternalFileCache cache;
  constexpr idx_t SMALL = 32 * 1024;
  constexpr idx_t SIZE = 3 * BLOCK + 100;
  TestFile large_file(test_dir() / "external_file_cache_large_blocks.bin",
                      SIZE);
  TestFile small_file(test_dir() / "external_file_cache_small_blocks.bin",
                      SIZE);
  auto large = large_file.Open(cache, large_fs);
  const tests::ScopedSetting external_file_cache_remote_min_block_size{
    "external_file_cache_remote_min_block_size", Value::UBIGINT(32768)};
  auto small = small_file.Open(cache, small_fs);
  auto reopened = large_file.Open(cache, large_fs);
  ASSERT_EQ(large->BlockSize(), BLOCK);
  ASSERT_EQ(reopened->BlockSize(), BLOCK);
  ASSERT_EQ(small->BlockSize(), SMALL);

  auto pin = cache.Pin(*small, 5);
  ASSERT_EQ(pin.Size(), SMALL);
  ASSERT_TRUE((HoldsExpectedBytesAt(pin, 5 * SMALL)));
  ASSERT_EQ(cache.Pin(*large, 3).Size(), 100);
  ASSERT_EQ(cache.Pin(*small, SIZE / SMALL).Size(), 100);
  for (auto& file : {large, small}) {
    const auto block_size = file->BlockSize();
    auto pins = cache.PinRange(*file, block_size - 10, block_size + 20);
    ASSERT_EQ(pins.size(), 3);
    idx_t at = block_size - 10;
    for (auto& range_pin : pins) {
      ASSERT_TRUE((HoldsExpectedBytesAt(range_pin, at)));
      at += range_pin.Size();
    }
    ASSERT_EQ(at, 2 * block_size + 10);
    auto bytes = cache.PinBytes(*file, block_size - 10, 20);
    ASSERT_EQ(bytes.Size(), 20);
    ASSERT_TRUE((HoldsExpectedBytesAt(bytes, block_size - 10)));
  }
  for (auto& read : small_fs.TakeReads()) {
    ASSERT_EQ(read.first % SMALL, 0);
  }
  for (auto& read : large_fs.TakeReads()) {
    ASSERT_EQ(read.first % BLOCK, 0);
  }
}

TEST_F(ExternalFileCacheTest, RemoteAndLocalPieceSizes) {
  const tests::WorkerThreads workers{4};

  const tests::ScopedSetting external_file_cache_remote_max_block_size{
    "external_file_cache_remote_max_block_size", Value::UBIGINT(1048576)};
  const tests::ScopedSetting external_file_cache_local_max_block_size{
    "external_file_cache_local_max_block_size", Value::UBIGINT(524288)};
  ExternalFileCache cache;
  constexpr idx_t SIZE = 4ULL * 1024ULL * 1024ULL;
  for (const bool on_disk : {false, true}) {
    CountingSourceFileSystem fs;
    TestFile file(
      test_dir() / (on_disk ? "external_file_cache_local_pieces.bin"
                            : "external_file_cache_remote_pieces.bin"),
      SIZE);
    auto cached = file.Open(cache, fs, "v1", on_disk);
    auto pins = cache.PinRange(*cached, 0, SIZE);
    ASSERT_EQ(pins.size(), SIZE / BLOCK);
    const idx_t piece = on_disk ? 524288 : 1048576;
    auto reads = fs.TakeReads();
    ASSERT_EQ(reads.size(), SIZE / piece);
    for (auto& read : reads) {
      ASSERT_EQ(read.second, piece);
    }
  }
}

TEST_F(ExternalFileCacheTest, ParallelRangePins) {
  const tests::WorkerThreads workers{4};
  constexpr idx_t FULL = 3 * PIECE_BLOCKS;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_concurrent_runs.bin",
                FULL * BLOCK + 100);
  auto cached = file.Open(cache, fs);
  for (idx_t block = PIECE_BLOCKS / 2; block < PIECE_BLOCKS; block++) {
    cache.Pin(*cached, block);
  }
  fs.TakeReads();

  fs.Hold(true);
  irs::TrackedVector<FilePin> pins;
  TaskExecutor executor(irs::Runtime::Get().Scheduler());
  executor.ScheduleTask(
    [&] { pins = cache.PinRange(*cached, 0, FULL * BLOCK + 100); },
    "ExternalFileCacheTestTask");
  const bool concurrent = fs.AwaitReadsFor(4, absl::Seconds(10));
  fs.Hold(false);
  executor.WorkOnTasks();
  ASSERT_TRUE((concurrent));
  ASSERT_EQ(pins.size(), FULL + 1);
  for (idx_t block = 0; block <= FULL; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(pins[block], block)));
  }
  auto reads = fs.TakeReads();
  ASSERT_EQ(reads.size(), 4);
  idx_t covered = 0;
  for (auto& read : reads) {
    ASSERT_LE(read.second, PIECE_SIZE);
    covered += read.second;
  }
  ASSERT_EQ(covered, (FULL - PIECE_BLOCKS / 2) * BLOCK + 100);
}

TEST_F(ExternalFileCacheTest, LongRunsWithoutWorkers) {
  const NoWorkers no_workers;
  constexpr idx_t RUN = 2 * PIECE_BLOCKS + PIECE_BLOCKS / 2;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_no_workers_pieces.bin",
                RUN * BLOCK);
  {
    auto cached = file.Open(cache, fs);
    cache.Prefetch(*cached, 0, RUN * BLOCK);
    ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, RUN - 1), RUN - 1)));
    auto pins = cache.PinRange(*cached, 0, RUN * BLOCK);
    ASSERT_EQ(pins.size(), RUN);
    for (idx_t block = 0; block < RUN; block++) {
      ASSERT_TRUE((HoldsExpectedBytes(pins[block], block)));
    }
    ASSERT_EQ(fs.TakeReads().size(), 3);
  }
  auto changed = file.Open(cache, fs, "v2");
  auto pins = cache.PinRange(*changed, 0, RUN * BLOCK);
  ASSERT_EQ(pins.size(), RUN);
  for (idx_t block = 0; block < RUN; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(pins[block], block)));
  }
  ASSERT_EQ(fs.TakeReads().size(), 3);
}

TEST_F(ExternalFileCacheTest, PinRangeFetchesMissingBlocksTogether) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_range.bin", 20 * BLOCK + 10);
  auto cached = file.Open(cache, fs);
  cache.Pin(*cached, 5);
  fs.TakeReads();

  auto pins = cache.PinRange(*cached, 2 * BLOCK + 100, 10 * BLOCK);
  ASSERT_EQ(pins.size(), 11);
  idx_t at = 2 * BLOCK + 100;
  for (auto& pin : pins) {
    ASSERT_TRUE((HoldsExpectedBytesAt(pin, at)));
    at += pin.Size();
  }
  ASSERT_EQ(at, 12 * BLOCK + 100);
  auto reads = fs.TakeReads();
  ASSERT_EQ(reads.size(), 1);
  ASSERT_EQ(reads[0], (std::make_pair(2 * BLOCK, 11 * BLOCK)));

  ASSERT_EQ(cache.TryPinRange(*cached, 2 * BLOCK, 11 * BLOCK).size(), 11);
  ASSERT_TRUE((cache.TryPinRange(*cached, 0, 3 * BLOCK).empty()));
  ASSERT_EQ(fs.ReadCount(), 0);
}

TEST_F(ExternalFileCacheTest, ForbiddenReuseWithoutWorkers) {
  const NoWorkers no_workers;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_no_store.bin", 8 * BLOCK);
  auto cached = file.Open(cache, fs);
  fs.NoStore(true);
  {
    auto pins = cache.PinRange(*cached, 0, 8 * BLOCK);
    ASSERT_EQ(pins.size(), 8);
    for (idx_t i = 0; i < pins.size(); i++) {
      ASSERT_TRUE((HoldsExpectedBytes(pins[i], i)));
    }
    ASSERT_EQ(fs.ReadCount(), 1);
    EXPECT_FALSE((cache.IsCached(*cached, 3 * BLOCK, BLOCK)));
  }
  ASSERT_EQ(cache.GetStatistics().used, 0);
  auto pin = cache.Pin(*cached, 3);
  ASSERT_TRUE((HoldsExpectedBytes(pin, 3)));
  ASSERT_EQ(fs.ReadCount(), 2);
}

TEST_F(ExternalFileCacheTest, PrefetchedBlocksWithoutWorkers) {
  const NoWorkers no_workers;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_no_workers.bin", 16 * BLOCK);
  auto cached = file.Open(cache, fs);

  cache.Prefetch(*cached, 0, 8 * BLOCK);
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, 3), 3)));
  cache.Prefetch(*cached, 8 * BLOCK, 4 * BLOCK);
  cache.Prefetch(*cached, 12 * BLOCK, 4 * BLOCK);
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, 14), 14)));
  auto pins = cache.PinRange(*cached, 0, 16 * BLOCK);
  ASSERT_EQ(pins.size(), 16);
  for (idx_t block = 0; block < 16; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(pins[block], block)));
  }
  ASSERT_EQ(fs.ReadCount(), 3);
}

TEST_F(ExternalFileCacheTest, ForgottenBlocksSurviveUntilLastPin) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_forget.bin", 4 * BLOCK);
  auto cached = file.Open(cache, fs);
  auto held = cache.Pin(*cached, 1);
  cache.Pin(*cached, 2);
  ASSERT_EQ(cache.GetStatistics().used, 2 * BLOCK);

  cache.ForgetFile(file.path);
  ASSERT_TRUE((HoldsExpectedBytes(held, 1)));
  EXPECT_FALSE((cache.IsCached(*cached, BLOCK, BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, 2 * BLOCK, BLOCK)));
  ASSERT_EQ(cache.GetStatistics().used, BLOCK);
  held.Reset();
  ASSERT_EQ(cache.GetStatistics().used, 0);
  ExternalFileCacheFileInfo info;
  EXPECT_FALSE((cache.TryGetFile(file.path, info)));
}

namespace {

std::shared_ptr<InputFile> OpenToRead(ExternalFileCache& cache,
                                      CountingSourceFileSystem& fs,
                                      const TestFile& file) {
  std::shared_ptr<FileHandle> handle =
    fs.OpenFile(file.path, FileFlags::FILE_FLAGS_READ |
                             FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
  ExternalFileCacheFileInfo info;
  info.validation.file_size = handle->GetFileSize();
  return cache.OpenFile(file.path, info, false, std::move(handle));
}

}  // namespace

TEST_F(ExternalFileCacheTest, PublishedBlocksAreShared) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_written.bin",
                2 * BLOCK + 100);
  {
    ExternalFileCacheAppender appender(cache.CreateWrittenFile(file.path));
    WriteBlocks(appender, 2 * BLOCK + 100);
    appender.Finish();
  }
  auto cached = OpenToRead(cache, fs, file);
  ASSERT_EQ(cached->GetSize(), 2 * BLOCK + 100);
  for (idx_t block = 0; block < 3; block++) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((pin.Size() == (block == 2 ? 100 : BLOCK)));
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  ASSERT_EQ(fs.ReadCount(), 0);
}

TEST_F(ExternalFileCacheTest, AbandonedBlocksAreDropped) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_abandoned.bin", 2 * BLOCK);
  {
    ExternalFileCacheAppender appender(cache.CreateWrittenFile(file.path));
    WriteBlocks(appender, 2 * BLOCK);
    ASSERT_EQ(cache.GetStatistics().used, 2 * BLOCK);
    appender.Abandon();
  }
  ASSERT_EQ(cache.GetStatistics().used, 0);
  auto cached = OpenToRead(cache, fs, file);
  auto pin = cache.Pin(*cached, 1);
  ASSERT_TRUE((HoldsExpectedBytes(pin, 1)));
  ASSERT_EQ(fs.ReadCount(), 1);
}

TEST_F(ExternalFileCacheTest, AppenderPublishesAppendedSizeOrAbandons) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_appended.bin",
                2 * BLOCK + 100);
  std::vector<uint8_t> data(2 * BLOCK + 100);
  for (idx_t i = 0; i < data.size(); i++) {
    data[i] = ExpectedByte(i);
  }
  {
    ExternalFileCacheAppender appender(cache.CreateWrittenFile(file.path));
    appender.Append(data.data(), 1000);
    appender.Append(data.data() + 1000, data.size() - 1000);
    ASSERT_EQ(appender.Size(), data.size());
    appender.Finish();
  }
  auto cached = OpenToRead(cache, fs, file);
  ASSERT_EQ(cached->GetSize(), data.size());
  for (idx_t block = 0; block < 3; block++) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  ASSERT_EQ(fs.ReadCount(), 0);
  cached.reset();
  cache.ForgetFile(file.path);

  ExternalFileCacheAppender abandoned(cache.CreateWrittenFile(file.path));
  abandoned.Append(data.data(), BLOCK + 1);
  ASSERT_EQ(cache.GetStatistics().used, 2 * BLOCK);
  abandoned.Abandon();
  ASSERT_EQ(cache.GetStatistics().used, 0);
}

TEST_F(ExternalFileCacheTest, WriterSuppliesPublishedVersion) {
  ExternalFileCache cache;
  const std::string path = "external_file_cache_versioned.bin";
  const auto modified = Timestamp::FromEpochSeconds(1700000000);
  {
    ExternalFileCacheAppender appender(cache.CreateWrittenFile(path));
    std::vector<uint8_t> data(BLOCK + 10, 7);
    appender.Append(data.data(), data.size());
    appender.Finish("\"etag-1\"", modified);
  }
  ExternalFileCacheFileInfo found;
  ASSERT_TRUE((cache.TryGetFile(path, found)));
  ASSERT_EQ(found.validation.file_size, BLOCK + 10);
  ASSERT_EQ(found.validation.version_tag, "\"etag-1\"");
  ASSERT_EQ(found.validation.last_modified, modified);

  auto reopened = cache.OpenFile(path, found, false, nullptr);
  ASSERT_EQ(reopened->Info().validation.version_tag, "\"etag-1\"");
  ASSERT_TRUE((cache.IsCached(*reopened, 0, BLOCK + 10)));
}

}  // namespace
}  // namespace duckdb::cache_test
