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
#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "server/formats/copy/batch_builder.hpp"
#include "server/formats/copy/in_batches.hpp"
#include "server/formats/copy/in_stream.hpp"

using irs::pg::CopyBatch;
using irs::pg::CopyBatchBuilder;
using irs::pg::CopyBatchFormat;
using irs::pg::CopyInBatches;

namespace {

using irs::pg::CopyBatch;
using irs::pg::CopyBatchBuilder;
using irs::pg::CopyBatchFormat;
using irs::pg::CopyBatchLease;
using irs::pg::CopyInBatches;

std::string Join(const CopyBatch& batch) {
  std::string out;
  for (const auto segment : batch.segments) {
    out.append(segment);
  }
  return out;
}

std::string Drain(CopyBatchBuilder& builder, std::string_view input,
                  size_t piece, bool stable) {
  std::string out;
  for (size_t pos = 0; pos < input.size(); pos += piece) {
    builder.Feed(input.substr(pos, piece), stable);
    if (builder.Ready()) {
      out += Join(*builder.Take());
    }
  }
  builder.Finish();
  if (builder.HasRows()) {
    out += Join(*builder.Take());
  }
  return out;
}

void AppendInt16(std::string& out, int16_t value) {
  char bytes[sizeof(int16_t)];
  absl::big_endian::Store16(bytes, static_cast<uint16_t>(value));
  out.append(bytes, sizeof(bytes));
}

void AppendInt32(std::string& out, int32_t value) {
  char bytes[sizeof(int32_t)];
  absl::big_endian::Store32(bytes, static_cast<uint32_t>(value));
  out.append(bytes, sizeof(bytes));
}

std::string BinaryRow(const std::vector<std::optional<std::string>>& fields) {
  std::string row;
  AppendInt16(row, static_cast<int16_t>(fields.size()));
  for (const auto& field : fields) {
    if (!field) {
      AppendInt32(row, -1);
      continue;
    }
    AppendInt32(row, static_cast<int32_t>(field->size()));
    row.append(*field);
  }
  return row;
}

std::string BinaryTrailer() {
  std::string trailer;
  AppendInt16(trailer, -1);
  return trailer;
}

std::string BinaryRows() {
  std::string rows;
  for (int i = 0; i < 50; ++i) {
    rows += BinaryRow({std::string(static_cast<size_t>(i), 'x'), std::nullopt,
                       std::string{}, std::to_string(i)});
  }
  rows += BinaryRow({});
  return rows;
}

TEST(PgCopyBatchBuilder, RawKeepsEveryByteAcrossPieces) {
  const std::string input = "1\ta\n22\tbb\n333\tccc\n\n4444\tdddd";
  for (const size_t piece : {1, 2, 3, 5, 7, 64}) {
    for (const bool stable : {true, false}) {
      for (const size_t target : {1, 8, 1 << 20}) {
        CopyBatchBuilder builder{CopyBatchFormat::Raw, target};
        EXPECT_EQ(Drain(builder, input, piece, stable), input)
          << "piece=" << piece << " stable=" << stable << " target=" << target;
      }
    }
  }
}

TEST(PgCopyBatchBuilder, RawStableBytesAreBorrowed) {
  const std::string input = "row one\nrow two\npartial";
  CopyBatchBuilder builder{CopyBatchFormat::Raw, 1 << 20};
  builder.Feed(input, true);
  const auto batch = builder.Take();
  ASSERT_EQ(batch->segments.size(), 1);
  EXPECT_EQ(batch->segments[0].data(), input.data());
  EXPECT_TRUE(batch->owned.empty());
}

TEST(PgCopyBatchBuilder, BinaryStripsTheTrailer) {
  const auto rows = BinaryRows();
  const auto input = rows + BinaryTrailer();
  for (const size_t piece : {1, 2, 3, 7, 64, 4096}) {
    for (const bool stable : {true, false}) {
      for (const size_t target : {1, 100, 1 << 20}) {
        CopyBatchBuilder builder{CopyBatchFormat::Binary, target};
        EXPECT_EQ(Drain(builder, input, piece, stable), rows)
          << "piece=" << piece << " stable=" << stable << " target=" << target;
        EXPECT_TRUE(builder.Ended());
      }
    }
  }
}

TEST(PgCopyBatchBuilder, BinaryWithoutTrailerEndsAtFinish) {
  const auto rows = BinaryRows();
  CopyBatchBuilder builder{CopyBatchFormat::Binary, 1 << 20};
  EXPECT_EQ(Drain(builder, rows, 5, true), rows);
  EXPECT_FALSE(builder.Ended());
}

TEST(PgCopyBatchBuilder, BinaryBatchesHoldWholeRows) {
  const auto rows = BinaryRows();
  const auto input = rows + BinaryTrailer();
  CopyBatchBuilder builder{CopyBatchFormat::Binary, 1};
  size_t batches = 0;
  for (size_t pos = 0; pos < input.size(); pos += 3) {
    builder.Feed(std::string_view{input}.substr(pos, 3), true);
    if (!builder.Ready()) {
      continue;
    }
    const auto bytes = Join(*builder.Take());
    ++batches;
    size_t offset = 0;
    while (offset < bytes.size()) {
      ASSERT_LE(offset + 2, bytes.size());
      const auto fields =
        static_cast<int16_t>(absl::big_endian::Load16(bytes.data() + offset));
      offset += 2;
      for (int16_t field = 0; field < fields; ++field) {
        ASSERT_LE(offset + 4, bytes.size());
        const auto length =
          static_cast<int32_t>(absl::big_endian::Load32(bytes.data() + offset));
        offset += 4 + (length > 0 ? static_cast<size_t>(length) : 0);
      }
      ASSERT_LE(offset, bytes.size());
    }
  }
  EXPECT_GT(batches, 1);
}

TEST(PgCopyBatchBuilder, BinaryFeedSaysWhetherTheBatchViewsItsBytes) {
  const auto row = BinaryRow({std::string(100, 'x')});
  const auto input = row + row + BinaryTrailer();
  const std::string_view bytes{input};
  const size_t split = 10;
  const auto second = row.size();
  CopyBatchBuilder builder{CopyBatchFormat::Binary};
  EXPECT_FALSE(builder.Feed(bytes.substr(0, split), true));
  EXPECT_FALSE(builder.Feed(bytes.substr(split, second - split), true));
  EXPECT_TRUE(builder.Feed(bytes.substr(second, row.size()), true));
  EXPECT_FALSE(builder.Feed(bytes.substr(second + row.size()), true));
  EXPECT_TRUE(builder.Ended());
  const auto batch = builder.Take();
  ASSERT_EQ(batch->segments.size(), 2);
  EXPECT_EQ(batch->owned.size(), 1);
  EXPECT_EQ(batch->segments[1].data(), input.data() + second);

  CopyBatchBuilder copied{CopyBatchFormat::Binary};
  EXPECT_FALSE(copied.Feed(input, false));
  EXPECT_TRUE(copied.HasRows());
}

TEST(PgCopyBatchBuilder, BinaryRowInSmallPiecesMovesItsBufferLogarithmically) {
  const auto row = BinaryRow({std::string(size_t{1} << 20, 'x')});
  const auto input = row + BinaryTrailer();
  const std::string_view bytes{input};
  constexpr size_t kPiece = 1024;
  CopyBatchBuilder builder{CopyBatchFormat::Binary};
  const char* buffer = nullptr;
  size_t moves = 0;
  for (size_t pos = 0; pos < input.size(); pos += kPiece) {
    builder.Feed(bytes.substr(pos, kPiece), true);
    if (const auto partial = builder.Partial();
        !partial.empty() && partial.data() != buffer) {
      buffer = partial.data();
      ++moves;
    }
  }
  EXPECT_TRUE(builder.Ended());
  EXPECT_LT(moves, 64);
  EXPECT_EQ(Join(*builder.Take()), row);
}

TEST(PgCopyBatchBuilder, RawFeedSaysWhetherTheBatchViewsItsBytes) {
  CopyBatchBuilder builder{CopyBatchFormat::Raw};
  EXPECT_TRUE(builder.Feed("a\n", true));
  EXPECT_FALSE(builder.Feed("b\n", false));
  EXPECT_FALSE(builder.Feed({}, true));
}

TEST(PgCopyBatchBuilder, BinaryRejectsDataAfterTrailer) {
  CopyBatchBuilder builder{CopyBatchFormat::Binary};
  builder.Feed(BinaryTrailer(), true);
  EXPECT_ANY_THROW(builder.Feed("x", true));
}

TEST(PgCopyBatchBuilder, BinaryRejectsNegativeFieldLength) {
  std::string input;
  AppendInt16(input, 1);
  AppendInt32(input, -5);
  CopyBatchBuilder builder{CopyBatchFormat::Binary};
  EXPECT_ANY_THROW(builder.Feed(input, true));
}

TEST(PgCopyBatchBuilder, BinaryRejectsNegativeFieldCount) {
  std::string input;
  AppendInt16(input, -2);
  CopyBatchBuilder builder{CopyBatchFormat::Binary};
  EXPECT_ANY_THROW(builder.Feed(input, true));
}

TEST(PgCopyBatchBuilder, BinaryRejectsTruncatedRow) {
  std::string input;
  AppendInt16(input, 1);
  AppendInt32(input, 4);
  input += "ab";
  CopyBatchBuilder builder{CopyBatchFormat::Binary};
  builder.Feed(input, true);
  EXPECT_ANY_THROW(builder.Finish());
}

TEST(PgCopyBatchBuilder, RawPassesBytesThrough) {
  const std::string input = "a,\"multi\nline\"\nb,c\nno newline";
  for (const size_t piece : {1, 4, 64}) {
    CopyBatchBuilder builder{CopyBatchFormat::Raw, 8};
    EXPECT_EQ(Drain(builder, input, piece, true), input);
  }
}

std::unique_ptr<CopyBatch> MakeBatch(std::string_view bytes) {
  auto batch = std::make_unique<CopyBatch>();
  batch->AddOwned(irs::TrackedString{bytes});
  return batch;
}

TEST(PgCopyInBatches, NextReadsInOrderUntilFinish) {
  CopyInBatches queue;
  for (int i = 0; i < 3; ++i) {
    queue.Push(MakeBatch(std::to_string(i)), {});
  }
  queue.Finish();
  for (uint64_t i = 0; i < 3; ++i) {
    auto batch = queue.Next();
    ASSERT_TRUE(batch);
    EXPECT_EQ(batch->seq, i);
    EXPECT_EQ(Join(*batch), std::to_string(i));
  }
  EXPECT_FALSE(queue.Next());
}

TEST(PgCopyInBatches, WaitingConsumerSignalsStarvationUntilPush) {
  CopyInBatches queue;
  std::atomic<size_t> starved{0};
  queue.OnWake([&] { ++starved; });
  EXPECT_FALSE(queue.Starving());
  std::thread consumer{[&] {
    auto batch = queue.Next();
    ASSERT_TRUE(batch);
    EXPECT_EQ(Join(*batch), "0");
  }};
  while (starved.load() == 0) {
    std::this_thread::yield();
  }
  EXPECT_TRUE(queue.Starving());
  queue.Push(MakeBatch("0"), {});
  EXPECT_FALSE(queue.Starving());
  consumer.join();
  queue.Finish();
  EXPECT_FALSE(queue.Starving());
  EXPECT_FALSE(queue.Next());
  EXPECT_EQ(starved.load(), 1);
}

TEST(PgCopyInBatches, ConsumerRightAfterAPushTakesTheNextOneOrParks) {
  for (const auto delay :
       {std::chrono::microseconds{0}, std::chrono::microseconds{2000}}) {
    CopyInBatches queue;
    queue.Push(MakeBatch("0"), {});
    auto first = queue.Next();
    ASSERT_TRUE(first);
    std::thread consumer{[&] {
      auto batch = queue.Next();
      ASSERT_TRUE(batch);
      EXPECT_EQ(Join(*batch), "1");
    }};
    std::this_thread::sleep_for(delay);
    queue.Push(MakeBatch("1"), {});
    consumer.join();
    queue.Finish();
    EXPECT_FALSE(queue.Next());
  }
}

TEST(PgCopyInBatches, FinishAfterAConsumerSpunInVainEndsIt) {
  constexpr std::string_view kSpun = "pause_copy_take_spun";
  if (!duckdb::FaultPoints::Arm(kSpun)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  CopyInBatches queue;
  std::atomic<bool> ended{false};
  std::thread consumer{[&] {
    while (queue.Next()) {
    }
    ended = true;
  }};
  const auto parked = [&] {
    return duckdb::FaultPoints::Armed(absl::StrCat(kSpun, ":parked"));
  };
  for (size_t pushed = 0; pushed < 100 && !parked(); ++pushed) {
    queue.Push(MakeBatch(std::to_string(pushed)), {});
    const auto until =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(50);
    while (!parked() && std::chrono::steady_clock::now() < until) {
      std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
  }
  ASSERT_TRUE(parked());
  queue.Finish();
  duckdb::FaultPoints::Arm(absl::StrCat(kSpun, ":release"));
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!ended && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const bool ended_alone = ended;
  queue.Abort();
  consumer.join();
  EXPECT_TRUE(ended_alone);
}

TEST(PgCopyInBatches, FailRethrowsAfterTheBatchesPushedBeforeIt) {
  CopyInBatches queue;
  queue.Push(MakeBatch("0"), {});
  queue.Push(MakeBatch("1"), {});
  queue.Fail(std::make_exception_ptr(std::runtime_error{"boom"}));
  auto first = queue.Next();
  ASSERT_TRUE(first);
  EXPECT_EQ(first->seq, 0);
  auto second = queue.Next();
  ASSERT_TRUE(second);
  EXPECT_EQ(second->seq, 1);
  EXPECT_THROW(queue.Next(), std::runtime_error);
}

TEST(PgCopyInBatches, EndsAfterItsLastBatchIsTaken) {
  CopyInBatches queue;
  queue.Nudge();
  EXPECT_FALSE(queue.Next());
  queue.Push(MakeBatch("0"), {});
  queue.Finish();
  EXPECT_FALSE(queue.Ended());
  EXPECT_TRUE(queue.Next());
  EXPECT_FALSE(queue.Next());
  EXPECT_TRUE(queue.Ended());
}

TEST(PgCopyInBatches, AbortEndsConsumersAndDropsPushes) {
  CopyInBatches queue;
  queue.Abort();
  EXPECT_TRUE(queue.Aborted());
  queue.Push(MakeBatch("0"), {});
  EXPECT_FALSE(queue.Next());
  EXPECT_FALSE(queue.NeedSpace());
}

TEST(PgCopyInBatches, AbortDropsBatchesNobodyTook) {
  CopyInBatches queue;
  queue.Push(MakeBatch("abc"), {});
  queue.Push(MakeBatch("de"), {});
  queue.Push(MakeBatch("f"), {});
  auto taken = queue.Next();
  ASSERT_TRUE(taken);
  queue.Abort();
  EXPECT_FALSE(queue.Next());
  EXPECT_EQ(Join(*taken), "abc");
  taken.Reset();
  EXPECT_FALSE(queue.Next());
}

TEST(PgCopyInBatches, DroppedLeaseMarksItsBatchDone) {
  CopyInBatches queue{2};
  queue.Push(MakeBatch("abc"), {});
  queue.Push(MakeBatch("de"), {});
  EXPECT_TRUE(queue.NeedSpace());
  auto first = queue.Next();
  auto second = queue.Next();
  ASSERT_TRUE(first);
  ASSERT_TRUE(second);
  auto moved = std::move(first);
  EXPECT_FALSE(first);
  second.Reset();
  EXPECT_FALSE(queue.NeedSpace());
  queue.Push(MakeBatch("f"), {});
  EXPECT_TRUE(queue.NeedSpace());
  {
    auto last = std::move(moved);
  }
  EXPECT_FALSE(queue.NeedSpace());
}

TEST(PgCopyInBatches, NeedSpaceUntilBatchesAreDone) {
  CopyInBatches queue{2};
  EXPECT_FALSE(queue.NeedSpace());
  queue.Push(MakeBatch("0"), {});
  queue.Push(MakeBatch("1"), {});
  EXPECT_TRUE(queue.NeedSpace());
  auto first = queue.Next();
  ASSERT_TRUE(first);
  EXPECT_TRUE(queue.NeedSpace());
  first.Reset();
  EXPECT_FALSE(queue.NeedSpace());
}

TEST(PgCopyInBatches, NextBlocksUntilPush) {
  CopyInBatches queue;
  std::thread consumer{[&] {
    auto batch = queue.Next();
    ASSERT_TRUE(batch);
    EXPECT_EQ(Join(*batch), "late");
    batch.Reset();
    EXPECT_FALSE(queue.Next());
  }};
  std::this_thread::yield();
  queue.Push(MakeBatch("late"), {});
  queue.Finish();
  consumer.join();
}

class SpaceWaiter {
 public:
  explicit SpaceWaiter(CopyInBatches& queue) : _queue{queue} {
    queue.OnWake([this] {
      absl::MutexLock lock{&_mutex};
      _woken = true;
    });
  }

  void Wait() {
    while (_queue.NeedSpace()) {
      absl::MutexLock lock{&_mutex};
      _mutex.Await(absl::Condition{&_woken});
      _woken = false;
    }
  }

 private:
  CopyInBatches& _queue;
  absl::Mutex _mutex;
  bool _woken = false;
};

void Produce(CopyInBatches& queue, SpaceWaiter& space, size_t count) {
  for (size_t i = 0; i < count; ++i) {
    space.Wait();
    queue.Push(MakeBatch(std::to_string(i)), {});
  }
  queue.Finish();
}

TEST(PgCopyInBatches, ParallelConsumersSeeEveryBatchOnce) {
  constexpr size_t kBatches = 5000;
  constexpr size_t kConsumers = 4;
  for (int round = 0; round < 20; ++round) {
    CopyInBatches queue{4};
    SpaceWaiter space{queue};
    std::vector<std::vector<uint64_t>> seen(kConsumers);
    std::vector<std::thread> consumers;
    for (size_t c = 0; c < kConsumers; ++c) {
      consumers.emplace_back([&, c] {
        for (;;) {
          auto batch = queue.Next();
          if (!batch) {
            return;
          }
          EXPECT_EQ(Join(*batch), std::to_string(batch->seq));
          seen[c].emplace_back(batch->seq);
        }
      });
    }
    Produce(queue, space, kBatches);
    for (auto& consumer : consumers) {
      consumer.join();
    }
    std::vector<int> count(kBatches);
    for (const auto& seqs : seen) {
      for (const auto seq : seqs) {
        ASSERT_LT(seq, kBatches);
        ++count[seq];
      }
    }
    for (size_t i = 0; i < kBatches; ++i) {
      ASSERT_EQ(count[i], 1) << "batch " << i << " round " << round;
    }
  }
}

void ProduceStream(CopyInBatches& queue, SpaceWaiter& space,
                   std::string_view data, uint64_t seed) {
  std::mt19937_64 rng{seed};
  for (size_t at = 0; at < data.size();) {
    space.Wait();
    const auto size = std::min<size_t>(1 + rng() % 512, data.size() - at);
    queue.Push(MakeBatch(std::string{data.substr(at, size)}), {});
    at += size;
    std::this_thread::yield();
  }
  queue.Finish();
}

class PgCopyInStreamRound : public testing::TestWithParam<uint64_t> {};

constexpr uint64_t kRoundsPerCase = 4;

void ReadConcurrently(bool viewed, uint64_t first) {
  constexpr size_t kReaders = 16;
  std::string data(2 << 20, '\0');
  for (size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<char>((i * 2654435761U) >> 24);
  }
  const size_t region = data.size() / kReaders;
  for (auto round = first; round < first + kRoundsPerCase; ++round) {
    CopyInBatches queue{8};
    SpaceWaiter space{queue};
    irs::pg::CopyInStream stream{queue, 4};
    std::vector<std::thread> readers;
    readers.reserve(kReaders);
    for (size_t r = 0; r < kReaders; ++r) {
      readers.emplace_back([&, r] {
        std::mt19937_64 rng{round * kReaders + r};
        std::string buffer(1 << 16, '\0');
        for (size_t offset = r * region; offset < (r + 1) * region;) {
          const auto want = std::min<size_t>(1 + rng() % buffer.size(),
                                             (r + 1) * region - offset);
          duckdb::idx_t got = 0;
          if (viewed) {
            std::vector<duckdb::RowView> views;
            got = stream.View(offset, want, views);
            auto expected = offset;
            for (const auto& view : views) {
              ASSERT_EQ(view.offset, expected);
              ASSERT_EQ(std::string_view(view.data, view.size),
                        std::string_view(data).substr(view.offset, view.size))
                << "offset " << view.offset << " round " << round;
              expected += view.size;
            }
            ASSERT_EQ(expected, offset + got);
          } else {
            got = stream.Read(buffer.data(), want, offset);
            ASSERT_EQ(std::string_view(buffer.data(), got),
                      std::string_view(data).substr(offset, got))
              << "offset " << offset << " round " << round;
          }
          ASSERT_GT(got, 0) << "offset " << offset;
          ASSERT_LE(got, want);
          offset += got;
        }
      });
    }
    ProduceStream(queue, space, data, round);
    for (auto& reader : readers) {
      reader.join();
    }
  }
}

TEST_P(PgCopyInStreamRound, ConcurrentReadersSeeTheStreamInOrder) {
  ReadConcurrently(false, GetParam());
}

TEST_P(PgCopyInStreamRound, ConcurrentViewersSeeTheStreamInOrder) {
  ReadConcurrently(true, GetParam());
}

INSTANTIATE_TEST_SUITE_P(Seeds, PgCopyInStreamRound,
                         testing::Range(uint64_t{0}, uint64_t{20},
                                        kRoundsPerCase));

TEST(PgCopyInStream, ReaderParksAfterANudgeThatCameWithABatch) {
  constexpr std::string_view kBlocked = "pause_copy_take_blocked";
  if (!duckdb::FaultPoints::Arm(kBlocked)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  CopyInBatches queue;
  irs::pg::CopyInStream stream{queue, 4};
  std::thread reader{[&] {
    std::vector<duckdb::RowView> views;
    EXPECT_EQ(stream.View(0, 100, views), 2);
  }};
  while (!duckdb::FaultPoints::Armed(absl::StrCat(kBlocked, ":parked"))) {
    std::this_thread::yield();
  }
  queue.Push(MakeBatch("0\n"), {});
  stream.Nudge();
  duckdb::FaultPoints::Arm(absl::StrCat(kBlocked, ":release"));
  reader.join();
  ASSERT_FALSE(stream.Available(2));
  auto signal = std::make_shared<duckdb::InterruptDoneSignalState>();
  ASSERT_TRUE(
    stream.Park(2, duckdb::InterruptState{
                     std::weak_ptr<duckdb::InterruptDoneSignalState>{signal}}));
  queue.Push(MakeBatch("1\n"), {});
  signal->Await();
  std::vector<duckdb::RowView> views;
  EXPECT_EQ(stream.View(2, 100, views), 2);
}

}  // namespace
