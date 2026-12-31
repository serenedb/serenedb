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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iterator>
#include <latch>
#include <new>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/formats/column/file_writer.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_param.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr std::string_view kFile = "blocks";
const std::string kSlack(irs::encoding::kReadSlack, '\0');

irs::ColFileWriter::Opener Creates(tests::IndexDir& dir) {
  return [&dir] { return dir.Create(kFile); };
}

irs::ColFileWriter::Opener Given(irs::ColFileWriter::Output out) {
  return [out = std::move(out)] mutable { return std::move(out); };
}

std::string ReadAll(const tests::IndexDir& dir) {
  const auto bytes = dir.ReadWhole(kFile);
  std::string file{irs::ViewCast<char>(irs::bytes_view{bytes})};
  EXPECT_TRUE(file.ends_with(kSlack));
  file.resize(file.size() - kSlack.size());
  return file;
}

void Close(irs::ColFileWriter& file) {
  const auto out = file.Finish();
  ASSERT_NE(out, nullptr);
  out->Close();
}

class ColFileWriterTest : public tests::DirectoryTestCaseBase {};

struct Written {
  uint64_t offset = 0;
  std::string bytes;
  bool aligned = false;
};

constexpr size_t kLargePart = 4096;

constexpr size_t kMixedSizes[] = {
  1, 7, 63, 1000, 4096, 16 << 10, (16 << 10) + 1, 40000, 70000, 200000,
};

constexpr size_t kGrowingSizes[] = {
  0, 1, 4096, 16 << 10, (16 << 10) + 1, 64 << 10, 70000, 3, 200000, 8,
};

std::string Content(size_t thread, size_t block, size_t size) {
  std::string bytes(size, '\0');
  for (size_t i = 0; i != size; ++i) {
    bytes[i] = static_cast<char>(1 + (thread * 131 + block * 31 + i * 7) % 251);
  }
  return bytes;
}

std::vector<Written> AppendConcurrently(irs::ColFileWriter& file,
                                        size_t threads, size_t count) {
  std::vector<std::vector<Written>> written(threads);
  std::vector<std::thread> workers;
  workers.reserve(threads);
  for (size_t t = 0; t != threads; ++t) {
    workers.emplace_back([&file, &written, t, count] {
      for (size_t b = 0; b != count; ++b) {
        const auto size =
          kMixedSizes[(t * 3 + b) % std::size(kMixedSizes)] + b % 5;
        auto bytes = Content(t, b, size);
        if (b % 3 == 0) {
          const std::string_view whole{bytes};
          const std::string_view parts[] = {whole.substr(0, size / 2),
                                            whole.substr(size / 2)};
          const auto offset = file.AppendAligned(parts);
          written[t].emplace_back(offset, std::move(bytes), true);
        } else if (b % 3 == 1) {
          const auto offset = file.Append(bytes);
          written[t].emplace_back(offset, std::move(bytes));
        } else {
          const auto offset = file.AppendString(bytes);
          std::string framed(sizeof(uint32_t), '\0');
          absl::little_endian::Store32(framed.data(),
                                       static_cast<uint32_t>(size));
          framed += bytes;
          written[t].emplace_back(offset, std::move(framed));
        }
      }
    });
  }
  for (auto& worker : workers) {
    worker.join();
  }
  std::vector<Written> all;
  for (auto& of_thread : written) {
    absl::c_move(of_thread, std::back_inserter(all));
  }
  return all;
}

void ExpectLaidOut(std::string_view file, uint64_t begin, uint64_t end,
                   std::vector<Written> written) {
  absl::c_sort(written, [](const Written& lhs, const Written& rhs) {
    return lhs.offset < rhs.offset;
  });
  uint64_t at = begin;
  for (const auto& block : written) {
    ASSERT_LE(at, block.offset);
    const auto gap = block.offset - at;
    const uint64_t alignment = block.bytes.size() < kLargePart ? 8 : 64;
    ASSERT_TRUE(gap == 0 || (block.aligned && gap < alignment))
      << "gap " << gap << " before " << block.offset;
    ASSERT_EQ(std::string(gap, '\0'), file.substr(at, gap));
    if (block.aligned) {
      ASSERT_EQ(0U, block.offset % alignment) << "offset " << block.offset;
    }
    ASSERT_LE(block.offset + block.bytes.size(), end);
    ASSERT_EQ(block.bytes, file.substr(block.offset, block.bytes.size()))
      << "offset " << block.offset;
    at = block.offset + block.bytes.size();
  }
  ASSERT_EQ(end, at);
}

TEST_P(ColFileWriterTest, AlignedAppendsStartAtMultiplesOfEight) {
  irs::ColFileWriter file{Creates(dir())};
  EXPECT_EQ(0U, file.Append("abc"));
  const std::string_view parts[] = {"xy", "z"};
  EXPECT_EQ(8U, file.AppendAligned(parts));
  EXPECT_EQ(16U, file.AppendAligned(parts));
  const std::string_view nothing[] = {""};
  EXPECT_EQ(24U, file.AppendAligned(nothing));
  EXPECT_EQ(24U, file.Append("q"));
  EXPECT_EQ(32U, file.AppendAligned(parts));
  Close(file);
  std::string expected = "abc";
  expected.append(5, '\0');
  expected += "xyz";
  expected.append(5, '\0');
  expected += "xyz";
  expected.append(5, '\0');
  expected += "q";
  expected.append(7, '\0');
  expected += "xyz";
  EXPECT_EQ(expected, ReadAll(dir()));
}

TEST_P(ColFileWriterTest, LargeAlignedAppendsStartAtMultiplesOf64) {
  irs::ColFileWriter file{Creates(dir())};
  std::string expected;
  uint64_t block = 0;
  for (const size_t size :
       {kLargePart - 1, kLargePart, kLargePart + 1, size_t{5}, kLargePart * 3,
        irs::ColFileWriter::kChunkSize * 2 + 9, kLargePart}) {
    const auto bytes = Content(3, block++, size);
    const std::string_view whole{bytes};
    const std::string_view parts[] = {whole.substr(0, size / 3),
                                      whole.substr(size / 3)};
    const uint64_t alignment = size < kLargePart ? 8 : 64;
    expected.append(-expected.size() % alignment, '\0');
    EXPECT_EQ(expected.size(), file.AppendAligned(parts)) << size << " bytes";
    expected += bytes;
  }
  Close(file);
  EXPECT_TRUE(expected == ReadAll(dir()));
}

TEST_P(ColFileWriterTest, AppendStringWritesItsLengthFirst) {
  irs::ColFileWriter file{Creates(dir())};
  EXPECT_EQ(0U, file.Append("ab"));
  EXPECT_EQ(2U, file.AppendString("hello"));
  EXPECT_EQ(11U, file.AppendString(""));
  Close(file);
  const auto bytes = ReadAll(dir());
  ASSERT_EQ(15U, bytes.size());
  uint32_t length = 0;
  std::memcpy(&length, bytes.data() + 2, sizeof(length));
  EXPECT_EQ(5U, length);
  EXPECT_EQ("hello", bytes.substr(6, 5));
  std::memcpy(&length, bytes.data() + 11, sizeof(length));
  EXPECT_EQ(0U, length);
}

TEST_P(ColFileWriterTest, OneProducersAppendsFollowEachOther) {
  irs::ColFileWriter file{Creates(dir())};
  EXPECT_EQ(0U, file.Append("head"));
  uint64_t at = 4;
  std::string expected = "head";
  for (size_t i = 0; i != std::size(kGrowingSizes); ++i) {
    const auto bytes = Content(0, i, kGrowingSizes[i]);
    ASSERT_EQ(at, file.Append(bytes));
    at += bytes.size();
    expected += bytes;
  }
  Close(file);
  EXPECT_EQ(expected, ReadAll(dir()));
  EXPECT_EQ(at, expected.size());
}

TEST_P(ColFileWriterTest, ConcurrentAppendsKeepEveryBlockWhole) {
  constexpr size_t kThreads = 8;
  constexpr size_t kBlocks = 500;
  irs::ColFileWriter file{Creates(dir())};
  std::vector<std::vector<std::pair<uint64_t, std::string>>> written(kThreads);
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (size_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([&file, &written, t] {
      for (size_t b = 0; b < kBlocks; ++b) {
        std::string head(1 + (t * 7 + b) % 13, static_cast<char>('a' + t));
        std::string tail(1 + b % 5, static_cast<char>('A' + b % 26));
        const std::string_view parts[] = {head, tail};
        const auto offset = file.AppendAligned(parts);
        written[t].emplace_back(offset, head + tail);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  Close(file);
  const auto bytes = ReadAll(dir());
  std::vector<std::pair<uint64_t, uint64_t>> ranges;
  for (const auto& blocks_of_thread : written) {
    for (const auto& [offset, block] : blocks_of_thread) {
      ASSERT_EQ(0U, offset % 8) << "offset " << offset;
      ASSERT_LE(offset + block.size(), bytes.size());
      ASSERT_EQ(block, bytes.substr(offset, block.size()))
        << "offset " << offset;
      ranges.emplace_back(offset, offset + block.size());
    }
  }
  std::ranges::sort(ranges);
  for (size_t i = 1; i < ranges.size(); ++i) {
    ASSERT_LE(ranges[i - 1].second, ranges[i].first);
  }
}

TEST_P(ColFileWriterTest, ConcurrentProducersWriteEveryByte) {
  irs::ColFileWriter file{Creates(dir())};
  const auto written = AppendConcurrently(file, 4, 60);
  Close(file);
  const auto bytes = ReadAll(dir());
  ExpectLaidOut(bytes, 0, bytes.size(), written);
}

TEST_P(ColFileWriterTest, AnAppendOfManyUnevenPartsKeepsTheirBytesInOrder) {
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  constexpr size_t kSizes[] = {
    0, 1, kChunk + 7, 0, 4096, kChunk, 3, 2 * kChunk + 5, 0, 20000,
  };
  irs::ColFileWriter file{Creates(dir())};
  EXPECT_EQ(0U, file.Append("abc"));
  std::vector<std::string> contents;
  std::string expected = "abc";
  expected.append(61, '\0');
  for (const auto size : kSizes) {
    expected += contents.emplace_back(Content(2, contents.size(), size));
  }
  const std::vector<std::string_view> parts{contents.begin(), contents.end()};
  EXPECT_EQ(64U, file.AppendAligned(parts));
  Close(file);
  EXPECT_TRUE(ReadAll(dir()) == expected);
}

TEST_P(ColFileWriterTest, TheFileOpensOnTheFirstByte) {
  size_t opened = 0;
  irs::ColFileWriter file{[&] {
    ++opened;
    return dir().Create(kFile);
  }};
  const std::string_view nothing[] = {""};
  EXPECT_EQ(0U, file.AppendAligned(nothing));
  EXPECT_EQ(0U, file.Append(""));
  EXPECT_EQ(0U, opened);
  EXPECT_EQ(0U, file.Append("abc"));
  EXPECT_EQ(3U, file.Append(Content(0, 0, 2 * irs::ColFileWriter::kChunkSize)));
  Close(file);
  EXPECT_EQ(1U, opened);
  EXPECT_EQ(3 + 2 * irs::ColFileWriter::kChunkSize, ReadAll(dir()).size());
}

TEST(ColFileWriterOpenTest, NothingAppendedOpensNoFile) {
  size_t opened = 0;
  irs::ColFileWriter file{[&] {
    ++opened;
    return irs::ColFileWriter::Output{};
  }};
  EXPECT_EQ(0U, file.Append(""));
  EXPECT_EQ(nullptr, file.Finish());
  EXPECT_EQ(0U, opened);
}

TEST(ColFileWriterOpenTest, AFailedOpenFailsEveryLaterAppend) {
  irs::ColFileWriter file{[]() -> irs::ColFileWriter::Output {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("cannot open"));
  }};
  const auto chunk = Content(0, 0, irs::ColFileWriter::kChunkSize);
  EXPECT_THROW(file.Append(chunk), irs::IoError);
  EXPECT_THROW(file.Append("late"), irs::IoError);
  EXPECT_THROW(file.Finish(), irs::IoError);
}

TEST(ColFileWriterWriteErrorTest, AFailedWriteReachesItsWriter) {
  if (!std::filesystem::exists("/dev/full")) {
    GTEST_SKIP() << "no /dev/full";
  }
  tests::IndexDir dev{"/dev"};
  irs::ColFileWriter file{[&dev] { return dev.Create("full"); }};
  const auto chunk = Content(0, 0, irs::ColFileWriter::kChunkSize);
  const auto append = [&] {
    try {
      file.Append(chunk);
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(ERRCODE_DISK_FULL, e.Code()) << e.what();
      return false;
    }
    return true;
  };
  size_t appends = 1;
  for (; append(); ++appends) {
    ASSERT_LT(appends, 16U) << "expected a disk-full error";
  }
  EXPECT_FALSE(append());
}

TEST(ColFileWriterWriterTest,
     AppendsGoOnWhileTheWriterIsHeldUntilTheQueueIsFull) {
  constexpr std::string_view kPoint = "irs::ColFileWriter::Write";
  if (!duckdb::FaultPoints::Arm("irs::ColFileWriter::Write")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kPoint, ":parked");
  const absl::Cleanup disarm = [&] {
    duckdb::FaultPoints::Disarm(kPoint);
    duckdb::FaultPoints::Disarm(parked);
  };
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  constexpr auto kChunks = irs::ColFileWriter::kMaxQueued / kChunk + 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColFileWriter file{Creates(dir)};
  const auto first = Content(0, 0, kChunk);
  std::thread writer{[&] { file.Append(first); }};
  while (!duckdb::FaultPoints::Armed(parked)) {
    absl::SleepFor(absl::Milliseconds(1));
  }
  EXPECT_EQ(kChunk, file.Append("small"));
  std::atomic_bool filled = false;
  std::string expected = first + "small";
  for (size_t i = 0; i != kChunks; ++i) {
    expected += Content(1, i, kChunk);
  }
  std::thread filler{[&] {
    for (size_t i = 0; i != kChunks; ++i) {
      file.Append(Content(1, i, kChunk));
    }
    filled = true;
  }};
  absl::SleepFor(absl::Milliseconds(200));
  EXPECT_FALSE(filled.load());
  duckdb::FaultPoints::Arm(absl::StrCat(kPoint, ":release"));
  writer.join();
  filler.join();
  EXPECT_TRUE(filled.load());
  Close(file);
  EXPECT_TRUE(ReadAll(dir) == expected);
}

TEST(ColFileWriterWriterTest, AnIdleAppendWritesTheBytesQueuedBeforeItsOwn) {
  constexpr std::string_view kPoint = "irs::ColFileWriter::Write";
  if (!duckdb::FaultPoints::Arm("irs::ColFileWriter::Write")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kPoint, ":parked");
  const absl::Cleanup disarm = [&] {
    duckdb::FaultPoints::Disarm(kPoint);
    duckdb::FaultPoints::Disarm(parked);
  };
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColFileWriter file{Creates(dir)};
  const auto first = Content(0, 0, kChunk + 3);
  std::thread writer{[&] { file.Append(first); }};
  while (!duckdb::FaultPoints::Armed(parked)) {
    absl::SleepFor(absl::Milliseconds(1));
  }
  const auto queued = Content(1, 0, kChunk + 10);
  EXPECT_EQ(kChunk + 3, file.Append(queued));
  duckdb::FaultPoints::Arm(absl::StrCat(kPoint, ":release"));
  writer.join();
  const auto last = Content(2, 0, 3 * kChunk);
  const std::string_view parts[] = {last};
  EXPECT_EQ(2 * kChunk + 64, file.AppendAligned(parts));
  Close(file);
  EXPECT_TRUE(ReadAll(dir) == first + queued + std::string(51, '\0') + last);
}

class FunctionTask final : public duckdb::Task {
 public:
  explicit FunctionTask(std::function<void()> fn) : _fn{std::move(fn)} {}

  duckdb::TaskExecutionResult Execute(duckdb::TaskExecutionMode) final {
    _fn();
    return duckdb::TaskExecutionResult::TASK_FINISHED;
  }

 private:
  std::function<void()> _fn;
};

bool WaitFor(const std::function<bool()>& condition) {
  const auto deadline = absl::Now() + absl::Seconds(10);
  while (!condition()) {
    if (absl::Now() >= deadline) {
      return false;
    }
    absl::SleepFor(absl::Milliseconds(1));
  }
  return true;
}

class FirstCommitFails final : public duckdb::FileWriter {
 public:
  explicit FirstCommitFails(std::string& committed) : _committed{committed} {}

  duckdb::FileWriteWindow Window() final {
    return {.data = _window.data(), .size = _window.size()};
  }

  void Commit(duckdb::idx_t nr_bytes, uint32_t) final {
    if (!std::exchange(_failed, true)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("first commit fails"));
    }
    _committed.append(reinterpret_cast<const char*>(_window.data()), nr_bytes);
  }

  bool Append(duckdb::const_data_ptr_t, duckdb::idx_t) final { return false; }
  std::string Close() final { return {}; }
  void Abort() noexcept final {}

 private:
  std::string& _committed;
  std::array<duckdb::data_t, irs::ColFileWriter::kChunkSize> _window;
  bool _failed = false;
};

class RecordingWriter final : public duckdb::FileWriter {
 public:
  RecordingWriter(std::string& file, std::vector<std::string>& calls)
    : _file{file}, _calls{calls} {}

  duckdb::FileWriteWindow Window() final {
    return {.data = _window.data(), .size = _window.size()};
  }

  void Commit(duckdb::idx_t nr_bytes, uint32_t) final {
    _calls.push_back(absl::StrCat("commit ", _file.size(), " ", nr_bytes));
    _file.append(reinterpret_cast<const char*>(_window.data()), nr_bytes);
  }

  bool Append(duckdb::const_data_ptr_t data, duckdb::idx_t nr_bytes) final {
    _calls.push_back(absl::StrCat("append ", _file.size(), " ", nr_bytes));
    _file.append(reinterpret_cast<const char*>(data), nr_bytes);
    return true;
  }

  std::string Close() final { return {}; }
  void Abort() noexcept final {}

 private:
  std::string& _file;
  std::vector<std::string>& _calls;
  std::array<duckdb::data_t, irs::ColFileWriter::kChunkSize> _window;
};

std::string ErrorOf(const std::function<void()>& write) {
  try {
    write();
  } catch (const irs::SqlException& e) {
    return e.Message();
  }
  return "no error";
}

TEST(ColFileWriterWriteErrorTest,
     AFailedWriteFailsEveryLaterOneAndWritesNoMore) {
  constexpr std::string_view kPoint = "irs::ColFileWriter::Write";
  if (!duckdb::FaultPoints::Arm("irs::ColFileWriter::Write")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kPoint, ":parked");
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  constexpr std::string_view kError = "first commit fails";
  std::string committed;
  auto& fs = irs::Runtime::Get().Files();
  irs::ColFileWriter file{Given(std::make_unique<duckdb::BufferedFileWriter>(
    fs, "failing", std::make_unique<FirstCommitFails>(committed)))};
  std::string failed;
  std::string waited;
  std::thread writer{
    [&] { failed = ErrorOf([&] { file.Append(Content(0, 0, kChunk + 3)); }); }};
  std::thread waiter;
  absl::Cleanup release = [&] {
    duckdb::FaultPoints::Arm(absl::StrCat(kPoint, ":release"));
    writer.join();
    if (waiter.joinable()) {
      waiter.join();
    }
    duckdb::FaultPoints::Disarm(kPoint);
    duckdb::FaultPoints::Disarm(parked);
  };
  ASSERT_TRUE(WaitFor([&] { return duckdb::FaultPoints::Armed(parked); }));
  for (size_t i = 0; i != irs::ColFileWriter::kMaxQueued / kChunk; ++i) {
    file.Append(Content(1, i, kChunk));
  }
  std::atomic_bool waiting = false;
  waiter = std::thread{[&] {
    waiting = true;
    waited = ErrorOf([&] { file.Append(Content(2, 0, kChunk)); });
  }};
  ASSERT_TRUE(WaitFor([&] { return waiting.load(); }));
  absl::SleepFor(absl::Milliseconds(100));
  std::move(release).Invoke();
  EXPECT_EQ(kError, failed);
  EXPECT_EQ(kError, waited);
  EXPECT_EQ(kError, ErrorOf([&] { file.Append("late"); }));
  EXPECT_EQ(kError, ErrorOf([&] { file.Finish(); }));
  EXPECT_EQ(0U, committed.size());
}

TEST(ColFileWriterWriteErrorTest, AFailedAllocationFailsEveryLaterOne) {
  constexpr std::string_view kPoint = "irs::ColFileWriter::Allocate";
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColFileWriter file{Creates(dir)};
  EXPECT_EQ(0U, file.Append("abc"));
  if (!duckdb::FaultPoints::Arm(kPoint)) {
    GTEST_SKIP() << "built without fault injection";
  }
  {
    const absl::Cleanup disarm = [&] { duckdb::FaultPoints::Disarm(kPoint); };
    EXPECT_THROW(file.Append(Content(0, 0, kChunk + 10)), std::bad_alloc);
  }
  EXPECT_THROW(file.Append("xyz"), std::bad_alloc);
  EXPECT_THROW(file.Finish(), std::bad_alloc);
}

TEST(ColFileWriterWriteErrorTest, AppendsRacingAFailedAllocationFailToo) {
  constexpr std::string_view kPoint = "irs::ColFileWriter::Allocate";
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  constexpr size_t kRounds = 500;
  constexpr size_t kThreads = 4;
  constexpr size_t kAppends = 1000;
  static_assert(kThreads * kAppends + 3 < kChunk);
  if (!duckdb::FaultPoints::Arm(kPoint)) {
    GTEST_SKIP() << "built without fault injection";
  }
  const absl::Cleanup disarm = [&] { duckdb::FaultPoints::Disarm(kPoint); };
  const auto large = Content(0, 0, kChunk + 10);
  for (size_t round = 0; round != kRounds; ++round) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    irs::ColFileWriter file{Creates(dir)};
    duckdb::FaultPoints::Disarm(kPoint);
    EXPECT_EQ(0U, file.Append("abc"));
    duckdb::FaultPoints::Arm(kPoint);
    std::latch start{kThreads + 1};
    std::vector<std::thread> appenders;
    appenders.reserve(kThreads);
    for (size_t t = 0; t != kThreads; ++t) {
      appenders.emplace_back([&] {
        start.arrive_and_wait();
        try {
          for (size_t i = 0; i != kAppends; ++i) {
            file.Append("x");
          }
        } catch (const std::bad_alloc&) {
        }
      });
    }
    start.arrive_and_wait();
    EXPECT_THROW(file.Append(large), std::bad_alloc);
    for (auto& appender : appenders) {
      appender.join();
    }
    EXPECT_THROW(file.Append("late"), std::bad_alloc);
    EXPECT_THROW(file.Finish(), std::bad_alloc);
  }
}

TEST(ColFileWriterWriteErrorTest,
     AFailedAllocationWhileTheWriterIsHeldFailsEveryLaterOne) {
  constexpr std::string_view kWrite = "irs::ColFileWriter::Write";
  constexpr std::string_view kAllocate = "irs::ColFileWriter::Allocate";
  if (!duckdb::FaultPoints::Arm(kWrite)) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kWrite, ":parked");
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColFileWriter file{Creates(dir)};
  std::thread writer{
    [&] { EXPECT_EQ(0U, file.Append(Content(0, 0, kChunk))); }};
  absl::Cleanup release = [&] {
    duckdb::FaultPoints::Arm(absl::StrCat(kWrite, ":release"));
    writer.join();
    duckdb::FaultPoints::Disarm(kWrite);
    duckdb::FaultPoints::Disarm(parked);
  };
  ASSERT_TRUE(WaitFor([&] { return duckdb::FaultPoints::Armed(parked); }));
  {
    duckdb::FaultPoints::Arm(kAllocate);
    const absl::Cleanup disarm = [&] {
      duckdb::FaultPoints::Disarm(kAllocate);
    };
    EXPECT_THROW(file.Append(Content(1, 0, kChunk + 10)), std::bad_alloc);
  }
  EXPECT_THROW(file.Append("late"), std::bad_alloc);
  std::move(release).Invoke();
  EXPECT_THROW(file.Finish(), std::bad_alloc);
}

TEST(ColFileWriterWriteErrorTest,
     AFailedAllocationWhileTheWriterIsHeldWritesNoMore) {
  constexpr std::string_view kWrite = "irs::ColFileWriter::Write";
  constexpr std::string_view kAllocate = "irs::ColFileWriter::Allocate";
  if (!duckdb::FaultPoints::Arm(kWrite)) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kWrite, ":parked");
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  std::string recorded;
  std::vector<std::string> calls;
  auto& fs = irs::Runtime::Get().Files();
  irs::ColFileWriter file{Given(std::make_unique<duckdb::BufferedFileWriter>(
    fs, "recorded", std::make_unique<RecordingWriter>(recorded, calls)))};
  const auto first = Content(0, 0, kChunk);
  std::thread writer{[&] { EXPECT_EQ(0U, file.Append(first)); }};
  absl::Cleanup release = [&] {
    duckdb::FaultPoints::Arm(absl::StrCat(kWrite, ":release"));
    writer.join();
    duckdb::FaultPoints::Disarm(kWrite);
    duckdb::FaultPoints::Disarm(parked);
  };
  ASSERT_TRUE(WaitFor([&] { return duckdb::FaultPoints::Armed(parked); }));
  EXPECT_EQ(kChunk, file.Append(Content(1, 0, kChunk)));
  {
    duckdb::FaultPoints::Arm(kAllocate);
    const absl::Cleanup disarm = [&] {
      duckdb::FaultPoints::Disarm(kAllocate);
    };
    EXPECT_THROW(file.Append(Content(2, 0, kChunk + 10)), std::bad_alloc);
  }
  std::move(release).Invoke();
  EXPECT_TRUE(first.starts_with(recorded)) << recorded.size();
}

TEST(ColFileWriterWriteErrorTest,
     AFailedWriteAfterAFailedAllocationKeepsTheFirstError) {
  constexpr std::string_view kWrite = "irs::ColFileWriter::Write";
  constexpr std::string_view kAllocate = "irs::ColFileWriter::Allocate";
  if (!duckdb::FaultPoints::Arm(kWrite)) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kWrite, ":parked");
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  std::string committed;
  auto& fs = irs::Runtime::Get().Files();
  irs::ColFileWriter file{Given(std::make_unique<duckdb::BufferedFileWriter>(
    fs, "failing", std::make_unique<FirstCommitFails>(committed)))};
  std::string failed;
  std::thread writer{
    [&] { failed = ErrorOf([&] { file.Append(Content(0, 0, 2 * kChunk)); }); }};
  absl::Cleanup release = [&] {
    duckdb::FaultPoints::Arm(absl::StrCat(kWrite, ":release"));
    writer.join();
    duckdb::FaultPoints::Disarm(kWrite);
    duckdb::FaultPoints::Disarm(parked);
  };
  ASSERT_TRUE(WaitFor([&] { return duckdb::FaultPoints::Armed(parked); }));
  {
    duckdb::FaultPoints::Arm(kAllocate);
    const absl::Cleanup disarm = [&] {
      duckdb::FaultPoints::Disarm(kAllocate);
    };
    EXPECT_THROW(file.Append(Content(1, 0, kChunk + 10)), std::bad_alloc);
  }
  std::move(release).Invoke();
  EXPECT_EQ("first commit fails", failed);
  EXPECT_THROW(file.Append("late"), std::bad_alloc);
  EXPECT_THROW(file.Finish(), std::bad_alloc);
}

TEST(ColFileWriterWriterTest, AppendsInsideTheOpenChunkDoNotWrite) {
  constexpr std::string_view kPoint = "irs::ColFileWriter::Write";
  if (!duckdb::FaultPoints::Arm("irs::ColFileWriter::Write")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kPoint, ":parked");
  const auto release = absl::StrCat(kPoint, ":release");
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColFileWriter file{Creates(dir)};
  std::atomic_bool appended = false;
  std::thread appender{[&] {
    EXPECT_EQ(0U, file.Append("small"));
    EXPECT_EQ(5U, file.AppendString("string"));
    const std::string_view parts[] = {"aligned"};
    EXPECT_EQ(16U, file.AppendAligned(parts));
    appended = true;
  }};
  absl::Cleanup cleanup = [&] {
    duckdb::FaultPoints::Arm(release);
    appender.join();
    duckdb::FaultPoints::Disarm(kPoint);
    duckdb::FaultPoints::Disarm(parked);
    duckdb::FaultPoints::Disarm(release);
  };
  EXPECT_TRUE(WaitFor([&] { return appended.load(); }));
  EXPECT_FALSE(duckdb::FaultPoints::Armed(parked));
  std::move(cleanup).Invoke();
  Close(file);
  std::string expected = "small";
  expected.append("\x06\0\0\0", 4);
  expected += "string";
  expected.append(1, '\0');
  expected += "aligned";
  EXPECT_EQ(expected, ReadAll(dir));
}

TEST(ColFileWriterWriterTest, LargeAppendsReachTheFileInWholeChunks) {
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  std::string written;
  std::vector<std::string> calls;
  auto& fs = irs::Runtime::Get().Files();
  irs::ColFileWriter file{Given(std::make_unique<duckdb::BufferedFileWriter>(
    fs, "recorded", std::make_unique<RecordingWriter>(written, calls)))};
  const auto head = Content(0, 0, 10);
  const auto first = Content(1, 0, 3 * kChunk);
  const auto second = Content(2, 0, 2 * kChunk + 5);
  EXPECT_EQ(0U, file.Append(head));
  EXPECT_EQ(10U, file.Append(first));
  EXPECT_EQ(3 * kChunk + 10, file.Append(second));
  EXPECT_EQ(5 * kChunk + 15, file.AppendString("overflow"));
  Close(file);
  ASSERT_GT(calls.size(), 4U);
  EXPECT_EQ((std::vector<std::string>{
              absl::StrCat("commit 0 ", kChunk),
              absl::StrCat("append ", kChunk, " ", 2 * kChunk),
              absl::StrCat("append ", 3 * kChunk, " ", kChunk),
              absl::StrCat("append ", 4 * kChunk, " ", kChunk),
            }),
            std::vector<std::string>(calls.begin(), calls.begin() + 4));
  EXPECT_TRUE(calls[4].starts_with(absl::StrCat("commit ", 5 * kChunk, " ")))
    << calls[4];
  std::string framed(sizeof(uint32_t), '\0');
  absl::little_endian::Store32(framed.data(), 8);
  framed += "overflow";
  EXPECT_TRUE(written.substr(0, 5 * kChunk + 27) ==
              head + first + second + framed);
}

TEST(ColFileWriterWriterTest, LargeAppendsOfSeveralPartsReachTheFileAsTheyAre) {
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  std::string written;
  std::vector<std::string> calls;
  auto& fs = irs::Runtime::Get().Files();
  irs::ColFileWriter file{Given(std::make_unique<duckdb::BufferedFileWriter>(
    fs, "recorded", std::make_unique<RecordingWriter>(written, calls)))};
  const auto head = Content(0, 0, kChunk);
  const auto big = Content(1, 0, 100 << 10);
  const auto small = Content(1, 1, 30 << 10);
  const auto last = Content(2, 0, 3 * kChunk);
  EXPECT_EQ(0U, file.Append(head));
  const std::string_view parts[] = {big, small};
  EXPECT_EQ(kChunk, file.AppendAligned(parts));
  EXPECT_EQ(3 * kChunk + 2048, file.Append(last));
  Close(file);
  EXPECT_EQ((std::vector<std::string>{
              absl::StrCat("commit 0 ", kChunk),
              absl::StrCat("append ", kChunk, " ", big.size()),
              absl::StrCat("commit ", kChunk + big.size(), " ",
                           2 * kChunk - big.size()),
              absl::StrCat("append ", 3 * kChunk, " ", kChunk),
              absl::StrCat("append ", 4 * kChunk, " ", 2 * kChunk),
              absl::StrCat("commit ", 6 * kChunk, " ", 2048 + kSlack.size()),
            }),
            calls);
  EXPECT_TRUE(written == head + big + small + last + kSlack);
}

TEST(ColFileWriterWriterTest, PartsOffTheChunkGridReachTheFileAsTheyAre) {
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  constexpr auto kBlock = 2 * kChunk;
  std::string written;
  std::vector<std::string> calls;
  auto& fs = irs::Runtime::Get().Files();
  irs::ColFileWriter file{Given(std::make_unique<duckdb::BufferedFileWriter>(
    fs, "recorded", std::make_unique<RecordingWriter>(written, calls)))};
  const auto head = Content(0, 0, 10);
  const auto first = Content(1, 0, kBlock);
  const auto second = Content(1, 1, kBlock);
  const auto third = Content(1, 2, kBlock);
  EXPECT_EQ(0U, file.Append(head));
  const std::string_view parts[] = {first, second, third};
  EXPECT_EQ(64U, file.AppendAligned(parts));
  Close(file);
  EXPECT_EQ((std::vector<std::string>{
              absl::StrCat("commit 0 ", kChunk),
              absl::StrCat("append ", kChunk, " ", kChunk + 64),
              absl::StrCat("append ", 2 * kChunk + 64, " ", kBlock),
              absl::StrCat("append ", 4 * kChunk + 64, " ", kBlock - 64),
              absl::StrCat("commit ", 6 * kChunk, " ", 64 + kSlack.size()),
            }),
            calls);
  EXPECT_TRUE(written ==
              head + std::string(54, '\0') + first + second + third + kSlack);
}

TEST(ColFileWriterWriterTest,
     AnAppendWaitingForRoomLeavesItsWorkerToOtherTasks) {
  constexpr std::string_view kPoint = "irs::ColFileWriter::Write";
  if (!duckdb::FaultPoints::Arm("irs::ColFileWriter::Write")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kPoint, ":parked");
  constexpr auto kChunk = irs::ColFileWriter::kChunkSize;
  constexpr auto kChunks = irs::ColFileWriter::kMaxQueued / kChunk + 1;
  const tests::ScopedSetting external{"external_threads",
                                      duckdb::Value::UBIGINT(0)};
  const tests::WorkerThreads threads{1};
  auto& scheduler = irs::Runtime::Get().Scheduler();
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColFileWriter file{Creates(dir)};
  const auto first = Content(0, 0, kChunk);
  std::thread writer{[&] { file.Append(first); }};
  absl::Cleanup release = [&] {
    duckdb::FaultPoints::Arm(absl::StrCat(kPoint, ":release"));
    writer.join();
    duckdb::FaultPoints::Disarm(kPoint);
    duckdb::FaultPoints::Disarm(parked);
  };
  ASSERT_TRUE(WaitFor([&] { return duckdb::FaultPoints::Armed(parked); }));
  std::string expected = first;
  for (size_t i = 1; i != kChunks; ++i) {
    expected += Content(1, i, kChunk);
    file.Append(Content(1, i, kChunk));
  }
  const auto last = Content(2, 0, kChunk);
  expected += last;
  std::atomic_bool waiting = false;
  std::atomic_bool appended = false;
  std::atomic_bool other = false;
  auto appender = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(*appender, std::make_shared<FunctionTask>([&] {
    waiting = true;
    file.Append(last);
    appended = true;
  }));
  ASSERT_TRUE(WaitFor([&] { return waiting.load(); }));
  auto producer = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(*producer,
                         std::make_shared<FunctionTask>([&] { other = true; }));
  EXPECT_TRUE(WaitFor([&] { return other.load(); }));
  EXPECT_FALSE(appended.load());
  std::move(release).Invoke();
  ASSERT_TRUE(WaitFor([&] { return appended.load(); }));
  Close(file);
  EXPECT_TRUE(ReadAll(dir) == expected);
}

INSTANTIATE_TEST_SUITE_P(
  ColFileWriter, ColFileWriterTest,
  ::testing::Combine(::testing::ValuesIn(tests::kDirParams)),
  tests::DirectoryTestCaseBase::to_string);

}  // namespace
