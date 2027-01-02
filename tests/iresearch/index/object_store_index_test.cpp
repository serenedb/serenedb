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
#include <absl/cleanup/cleanup.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <new>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>
#include <yaclib/algo/wait_group.hpp>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/merge/writer.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/bitset/build.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/leaf/enc_buf.hpp"
#include "iresearch/search/queries/posting_heads.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/index/index_test.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/io/files/simulated_object_store.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_param.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/write_helpers.hpp"

namespace {

using tests::DropCachedBlocks;

std::string Root() {
  static std::atomic<uint64_t> count{0};
  return absl::StrCat(irs::SimulatedObjectStore::kPrefix, "bucket/index-",
                      count.fetch_add(1, std::memory_order_relaxed));
}

void AwaitGets(const irs::SimulatedObjectStore& store, uint64_t gets) {
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds{30};
  while (store.Requests().get < gets &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds{1});
  }
}

TEST(ObjectStoreIndexTest, a_single_block_field_prefetches_its_block) {
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    auto writer = dir.Session();
    for (size_t segment = 0; segment != 3; ++segment) {
      tests::JsonDocGenerator gen{TestBase::resource("simple_sequential.json"),
                                  &tests::GenericJsonFieldFactory};
      for (size_t doc = 0; doc != 8; ++doc) {
        ASSERT_TRUE(tests::Insert(writer, *gen.next()));
      }
      dir.Commit(writer);
    }
  }
  const auto restarted = dir.Reopen();
  const auto reader = restarted.Read();
  reader.Open();
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  store.ResetRequests();

  const auto term = irs::ViewCast<irs::byte_type>(std::string_view{"A"});
  irs::ByTerm filter;
  *filter.mutable_field_id() = tests::FieldIdFor("name");
  filter.mutable_options()->term = term;
  for (const auto& segment : reader) {
    EXPECT_TRUE(filter.Prefetch(segment));
  }
  AwaitGets(store, 3);
  ASSERT_EQ(3, store.Requests().get);

  for (const auto& segment : reader) {
    const auto* terms = segment.Field(tests::FieldIdFor("name"));
    ASSERT_NE(nullptr, terms);
    EXPECT_EQ(1, terms->Lookup(term).docs_count);
    EXPECT_FALSE(filter.Prefetch(segment));
  }
  EXPECT_EQ(3, store.Requests().get);
}

TEST(ObjectStoreIndexTest, prefetched_term_blocks_serve_the_lookups) {
  constexpr size_t kNames = 4096;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    auto writer = dir.Session();
    for (size_t segment = 0; segment != 3; ++segment) {
      auto& trx = writer;
      for (size_t i = 0; i != kNames; ++i) {
        tests::StringField field{"name", absl::StrCat("name-", i)};
        field.id = tests::FieldIdFor("name");
        ASSERT_TRUE(tests::InsertFields(trx.Insert(), &field, &field + 1));
      }
      dir.Commit(writer);
    }
  }
  const auto restarted = dir.Reopen();
  const auto reader = restarted.Read();
  reader.Open();
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  store.ResetRequests();

  const auto term =
    irs::ViewCast<irs::byte_type>(std::string_view{"name-2048"});
  irs::ByTerm filter;
  *filter.mutable_field_id() = tests::FieldIdFor("name");
  filter.mutable_options()->term = term;
  for (const auto& segment : reader) {
    EXPECT_TRUE(filter.Prefetch(segment));
  }
  AwaitGets(store, 3);
  ASSERT_EQ(3, store.Requests().get);

  for (const auto& segment : reader) {
    const auto* terms = segment.Field(tests::FieldIdFor("name"));
    ASSERT_NE(nullptr, terms);
    EXPECT_EQ(1, terms->Lookup(term).docs_count);
    EXPECT_FALSE(filter.Prefetch(segment));
  }
  EXPECT_EQ(3, store.Requests().get);
}

TEST(ObjectStoreIndexTest, norms_are_read_when_first_scored) {
  constexpr size_t kDocs = 100000;
  constexpr irs::field_id kText = 1;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    auto writer = dir.Session();
    tests::Document doc;
    auto text = std::make_shared<tests::TextField<std::string>>(
      "text", false, irs::IndexFeatures::Norm);
    text->id = kText;
    doc.insert(text);
    std::string value;
    for (size_t i = 0; i != kDocs; ++i) {
      value.clear();
      for (size_t word = 0; word <= i % 5; ++word) {
        absl::StrAppend(&value, "w", (i + word) % 97, " ");
      }
      text->value(value);
      ASSERT_TRUE(tests::Insert(writer, doc));
    }
    dir.Commit(writer);
  }
  const auto restarted = dir.Reopen();
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  store.ResetRequests();
  const auto reader = restarted.Read();
  ASSERT_FALSE(reader.empty());
  const auto term = irs::ViewCast<irs::byte_type>(std::string_view{"w7"});
  for (const auto& segment : reader) {
    const auto* terms = segment.Field(kText);
    ASSERT_NE(nullptr, terms);
    EXPECT_NE(0, terms->Lookup(term).docs_count);
  }
  const auto opened = store.Requests();
  for (const auto& segment : reader) {
    EXPECT_NE(nullptr, segment.Norms(segment.Field(kText)->meta().norm));
  }
  const auto scored = store.Requests();
  EXPECT_LE(opened.bytes_read + kDocs, scored.bytes_read);
  for (const auto& segment : reader) {
    EXPECT_NE(nullptr, segment.Norms(segment.Field(kText)->meta().norm));
  }
  EXPECT_EQ(scored.get, store.Requests().get);
}

TEST(ObjectStoreIndexTest, released_segments_go_in_one_request) {
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  tests::JsonDocGenerator gen{TestBase::resource("simple_sequential.json"),
                              &tests::GenericJsonFieldFactory};
  auto writer = dir.Session();
  for (size_t i = 0; i != 4; ++i) {
    const auto* doc = gen.next();
    ASSERT_NE(nullptr, doc);
    ASSERT_TRUE(tests::Insert(writer, *doc));
    dir.Commit(writer);
  }
  const auto sources = dir.Files().size();
  dir.Merge(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()));
  dir.Commit(writer);
  ASSERT_EQ(1, dir.Read().size());
  store.ResetRequests();

  EXPECT_EQ(sources, dir.RemoveReleased());
  EXPECT_EQ(1, store.Requests().remove);
  EXPECT_EQ(4, dir.Read().LiveDocs());
}

constexpr uint64_t kBlock = duckdb::ExternalFileCache::DEFAULT_BLOCK_SIZE;
constexpr uint64_t kPieceSize = 4 * 1024 * 1024;
constexpr uint64_t kBlocks = 16;

std::shared_ptr<duckdb::InputFile> WriteUncached(const tests::IndexDir& dir,
                                                 uint64_t blocks = kBlocks) {
  const std::vector<irs::byte_type> block(kBlock, 0x5A);
  {
    auto out = dir.Create("blocks");
    for (uint64_t i = 0; i != blocks; ++i) {
      out->WriteData(block.data(), block.size());
    }
    out->Close();
  }
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  auto file = dir.Open("blocks", duckdb::MappedFileAccess::NORMAL);
  tests::ObjectStore().ResetRequests();
  return file;
}

TEST(ObjectStoreIndexTest, sequential_reads_fetch_ahead) {
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir);
  duckdb::InputFileReader in{*file};
  while (in.Position() < file->GetSize()) {
    std::ignore = in.Read<irs::byte_type>();
  }
  EXPECT_EQ(4, tests::ObjectStore().Requests().get);
}

TEST(ObjectStoreIndexTest, large_reads_fetch_their_range_at_once) {
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir);
  duckdb::InputFileReader in{*file};
  irs::bstring buf(kBlocks * kBlock, 0);
  in.ReadData(buf.data(), buf.size());
  EXPECT_EQ(1, tests::ObjectStore().Requests().get);
}

TEST(ObjectStoreIndexTest, concurrent_readers_fetch_their_range_at_once) {
  constexpr uint64_t kCachedBlock = 1;
  constexpr uint64_t kFileBlocks = kCachedBlock + 1 + kPieceSize / kBlock;
  constexpr size_t kReaders = 4;
  constexpr size_t kRounds = 100;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir, kFileBlocks);
  irs::bstring buf(file->GetSize(), 0);
  for (size_t round = 0; round != kRounds; ++round) {
    DropCachedBlocks(irs::Runtime::Get().FileCache());
    std::ignore = file->Pin(kCachedBlock * kBlock, kBlock);
    store.ResetRequests();
    yaclib::WaitGroup<> start{1};
    std::vector<std::thread> readers;
    readers.reserve(kReaders);
    for (size_t i = 0; i != kReaders; ++i) {
      readers.emplace_back([&] {
        duckdb::FileRange range{.offset = 0, .size = file->GetSize()};
        start.Wait();
        file->Prefetch({&range, 1});
      });
    }
    start.Done();
    for (auto& reader : readers) {
      reader.join();
    }
    duckdb::InputFileReader in{*file};
    in.ReadData(buf.data(), buf.size());
    ASSERT_EQ(2, store.Requests().get) << "round " << round;
  }
}

#ifdef SDB_FAULT_INJECTION
TEST(ObjectStoreIndexTest, readers_leave_a_run_that_is_being_claimed_alone) {
  constexpr std::string_view kPause = "pause_claiming_run";
  constexpr uint64_t kInside = 3;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir);
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  store.ResetRequests();
  std::future<void> claimer;
  std::future<void> reader;
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kPause));
  claimer = std::async(std::launch::async, [&] {
    duckdb::FileRange range{.offset = 0, .size = file->GetSize()};
    file->Prefetch({&range, 1});
  });
  while (!duckdb::FaultPoints::Armed(absl::StrCat(kPause, ":parked"))) {
    ASSERT_EQ(std::future_status::timeout,
              claimer.wait_for(std::chrono::milliseconds{1}));
  }
  EXPECT_TRUE(file->IsResident(kInside * kBlock, kBlock));
  EXPECT_TRUE(file->IsResident(0, file->GetSize()));
  duckdb::FileRange behind{.offset = (kInside + 1) * kBlock,
                           .size = file->GetSize() - (kInside + 1) * kBlock};
  file->Prefetch({&behind, 1});
  reader = std::async(std::launch::async, [&] {
    std::ignore = file->Pin(kInside * kBlock, kBlock);
  });
  EXPECT_EQ(std::future_status::timeout,
            reader.wait_for(std::chrono::milliseconds{200}));
  EXPECT_EQ(0, store.Requests().get);
  ASSERT_TRUE(duckdb::FaultPoints::Arm(absl::StrCat(kPause, ":release")));
  claimer.get();
  reader.get();
  irs::bstring buf(file->GetSize(), 0);
  duckdb::InputFileReader in{*file};
  in.ReadData(buf.data(), buf.size());
  EXPECT_EQ(irs::bstring(buf.size(), 0x5A), buf);
  EXPECT_EQ(1, store.Requests().get);
}

TEST(ObjectStoreIndexTest, a_run_leaves_out_a_piece_another_reader_took) {
  constexpr std::string_view kPause = "pause_counted_run";
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir, 3 * kPieceSize / kBlock);
  std::future<void> counter;
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kPause));
  counter =
    std::async(std::launch::async, [&] { file->Prefetch(0, file->GetSize()); });
  while (!duckdb::FaultPoints::Armed(absl::StrCat(kPause, ":parked"))) {
    ASSERT_EQ(std::future_status::timeout,
              counter.wait_for(std::chrono::milliseconds{1}));
  }
  file->Prefetch(kPieceSize, kPieceSize);
  ASSERT_TRUE(duckdb::FaultPoints::Arm(absl::StrCat(kPause, ":release")));
  counter.get();
  irs::bstring buf(file->GetSize(), 0);
  duckdb::InputFileReader in{*file};
  in.ReadData(buf.data(), buf.size());
  EXPECT_EQ(irs::bstring(buf.size(), 0x5A), buf);
  EXPECT_EQ(3, store.Requests().get);
  EXPECT_EQ(file->GetSize(), store.Requests().bytes_read);
}

TEST(ObjectStoreIndexTest, a_run_that_fails_to_claim_lets_its_blocks_go) {
  auto& store = tests::ObjectStore();
  auto& cache = irs::Runtime::Get().FileCache();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir);
  {
    absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
    ASSERT_TRUE(duckdb::FaultPoints::Arm("fail_claiming_run"));
    EXPECT_THROW(cache.Prefetch(*file, 0, file->GetSize()), std::bad_alloc);
    EXPECT_FALSE(file->IsResident(0, kBlock));
    EXPECT_THROW(cache.PinRange(*file, 0, file->GetSize()), std::bad_alloc);
    EXPECT_FALSE(file->IsResident(0, kBlock));
  }
  irs::bstring buf(file->GetSize(), 0);
  duckdb::InputFileReader in{*file};
  in.ReadData(buf.data(), buf.size());
  EXPECT_EQ(irs::bstring(buf.size(), 0x5A), buf);
  EXPECT_EQ(1, store.Requests().get);
}
#endif

TEST(ObjectStoreIndexTest, a_reader_of_one_block_does_not_split_a_prefetch) {
  constexpr size_t kRounds = 100;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir);
  irs::bstring buf(file->GetSize(), 0);
  for (size_t round = 0; round != kRounds; ++round) {
    DropCachedBlocks(irs::Runtime::Get().FileCache());
    store.ResetRequests();
    yaclib::WaitGroup<> start{1};
    std::thread reader{[&] {
      start.Wait();
      std::ignore = file->Pin(round % kBlocks * kBlock, kBlock);
    }};
    duckdb::FileRange range{.offset = 0, .size = file->GetSize()};
    start.Done();
    file->Prefetch({&range, 1});
    reader.join();
    duckdb::InputFileReader in{*file};
    in.ReadData(buf.data(), buf.size());
    ASSERT_GE(2, store.Requests().get) << "round " << round;
    ASSERT_EQ(irs::bstring(buf.size(), 0x5A), buf);
  }
}

TEST(ObjectStoreIndexTest,
     requests_leave_the_copies_of_an_earlier_cache_alone) {
  constexpr uint64_t kFirstCopy = 2;
  constexpr uint64_t kCopies =
    2 * duckdb::ExternalFileCache::MERGE_GAP / kBlock;
  static_assert(kFirstCopy + kCopies < kBlocks);
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto written = WriteUncached(dir);
  const auto open = [&](duckdb::ExternalFileCache& cache) {
    const auto path = dir.Fs().JoinPath(dir.Root(), "blocks");
    return cache.OpenFile(
      path, written->Info(), true,
      dir.Fs().OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ));
  };
  {
    duckdb::ExternalFileCache earlier;
    const auto file = open(earlier);
    std::ignore =
      earlier.PinRange(*file, kFirstCopy * kBlock, kCopies * kBlock);
    tests::EvictEverything();
  }
  store.ResetRequests();
  duckdb::ExternalFileCache cache;
  const auto file = open(cache);
  duckdb::FileRange range{.offset = 0, .size = file->GetSize()};
  file->Prefetch({&range, 1});
  irs::bstring buf(file->GetSize(), 0);
  duckdb::InputFileReader in{*file};
  in.ReadData(buf.data(), buf.size());
  EXPECT_EQ(irs::bstring(buf.size(), 0x5A), buf);
  EXPECT_EQ(2, store.Requests().get);
  EXPECT_EQ((kBlocks - kCopies) * kBlock, store.Requests().bytes_read);
}

TEST(ObjectStoreIndexTest, large_reads_fetch_their_range_past_capped_hints) {
  constexpr uint64_t kHinted = duckdb::ExternalFileCache::MAX_FILE_IN_FLIGHT;
  constexpr uint64_t kRead = kBlocks * kBlock;
  auto& store = tests::ObjectStore();
  auto& cache = irs::Runtime::Get().FileCache();
  const tests::IndexDir dir{Root()};
  {
    const std::vector<irs::byte_type> block(kBlock, 0x5A);
    auto out = dir.Create("large");
    for (uint64_t written = 0; written != kHinted + kRead; written += kBlock) {
      out->WriteData(block.data(), block.size());
    }
    out->Close();
  }
  DropCachedBlocks(cache);
  const auto file = dir.Open("large", duckdb::MappedFileAccess::NORMAL);
  store.SetLatency(std::chrono::milliseconds{100});
  absl::Cleanup restore = [&] {
    store.SetLatency(std::chrono::microseconds{0});
  };
  store.ResetRequests();
  file->Prefetch(0, kHinted);
  duckdb::InputFileReader in{*file};
  in.Seek(kHinted);
  irs::bstring buf(kRead, 0);
  in.ReadData(buf.data(), buf.size());
  EXPECT_EQ(irs::bstring(kRead, 0x5A), buf);
  irs::bstring hinted(kHinted, 0);
  in.Seek(0);
  in.ReadData(hinted.data(), hinted.size());
  EXPECT_EQ(kHinted / kPieceSize + 1, store.Requests().get);
}

TEST(ObjectStoreIndexTest, a_read_ahead_ends_with_the_bytes_in_flight) {
  constexpr uint64_t kInFlight = duckdb::ExternalFileCache::MAX_FILE_IN_FLIGHT;
  constexpr uint64_t kSize = kInFlight + kPieceSize;
  constexpr uint64_t kAsked = kInFlight - kBlock;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir, kSize / kBlock);
  {
    const absl::MutexLock held{&store.Gate()};
    file->Prefetch(kSize - kBlock, kBlock);
    EXPECT_EQ(kAsked, file->ReadAhead(0, kSize, kBlock));
    EXPECT_EQ(kAsked, file->ReadAhead(kAsked, kSize - kAsked, 0));
    EXPECT_FALSE(file->IsResident(kAsked, kBlock));
  }
  irs::bstring buf(kSize, 0);
  duckdb::InputFileReader in{*file};
  in.ReadData(buf.data(), buf.size());
  EXPECT_EQ(irs::bstring(kSize, 0x5A), buf);
  EXPECT_EQ(kSize, store.Requests().bytes_read);
}

struct Rows {
  std::span<const uint64_t> rows;
  size_t size() const noexcept { return rows.size(); }
  uint64_t operator[](size_t i) const noexcept { return rows[i]; }
};

int64_t Scrambled(uint64_t row) {
  return static_cast<int64_t>(row * 0x9E3779B97F4A7C15ULL);
}

TEST(ObjectStoreIndexTest, collected_column_blocks_serve_gathers) {
  constexpr uint32_t kRgSize = 64 * 1024;
  constexpr uint64_t kRows = 4 * kRgSize;
  constexpr duckdb::idx_t kDim = 3;
  constexpr irs::field_id kPlain = 1;
  constexpr irs::field_id kStruct = 2;
  constexpr irs::field_id kArray = 3;
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.emplace_back("a", duckdb::LogicalType::BIGINT);
  fields.emplace_back("b", duckdb::LogicalType::VARCHAR);
  const auto stype = duckdb::LogicalType::STRUCT(fields);
  const auto atype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::BIGINT, kDim);
  const auto valid = [](uint64_t row) { return row % 7 != 0; };

  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    irs::ColWriter writer{dir.Tracker("seg")};
    auto& plain = writer.OpenColumn(
      kPlain, duckdb::LogicalType::BIGINT,
      {.row_group_size = kRgSize, .compression = irs::Compression::None});
    auto& structs =
      writer.OpenColumn(kStruct, stype, {.row_group_size = kRgSize});
    auto& arrays =
      writer.OpenColumn(kArray, atype, {.row_group_size = kRgSize});
    for (uint64_t pos = 0; pos != kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector p{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      duckdb::Vector s{stype, STANDARD_VECTOR_SIZE};
      duckdb::Vector a{atype, STANDARD_VECTOR_SIZE};
      auto& entries = duckdb::StructVector::GetEntries(s);
      auto& child = duckdb::ArrayVector::GetChildMutable(a);
      auto* pd = duckdb::FlatVector::GetDataMutable<int64_t>(p);
      auto* sa = duckdb::FlatVector::GetDataMutable<int64_t>(entries[0]);
      auto* sb =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(entries[1]);
      auto* ad = duckdb::FlatVector::GetDataMutable<int64_t>(child);
      auto& pv = duckdb::FlatVector::ValidityMutable(p);
      auto& sv = duckdb::FlatVector::ValidityMutable(s);
      auto& av = duckdb::FlatVector::ValidityMutable(a);
      pv.Reset(STANDARD_VECTOR_SIZE);
      sv.Reset(STANDARD_VECTOR_SIZE);
      av.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k != STANDARD_VECTOR_SIZE; ++k) {
        const auto row = pos + k;
        pd[k] = Scrambled(row);
        sa[k] = Scrambled(row + 1);
        sb[k] = duckdb::StringVector::AddString(entries[1],
                                                absl::StrCat("v", row % 1000));
        for (duckdb::idx_t i = 0; i != kDim; ++i) {
          ad[k * kDim + i] = Scrambled(row * kDim + i);
        }
        if (!valid(row)) {
          pv.SetInvalid(k);
          sv.SetInvalid(k);
          av.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(p, STANDARD_VECTOR_SIZE);
      duckdb::FlatVector::SetSize(s, STANDARD_VECTOR_SIZE);
      duckdb::FlatVector::SetSize(a, STANDARD_VECTOR_SIZE);
      plain.Append(p, STANDARD_VECTOR_SIZE);
      structs.Append(s, STANDARD_VECTOR_SIZE);
      arrays.Append(a, STANDARD_VECTOR_SIZE);
    }
    writer.Commit(0);
    dir.Seal("seg", *writer.TakeReader());
  }
  const irs::SegmentReader reader = tests::OpenColReader(dir, "seg");
  const std::vector<uint64_t> rows{kRgSize + 10, kRgSize + 30000,
                                   2 * kRgSize + 5};
  using Ranges = std::vector<std::pair<uint64_t, uint64_t>>;
  const auto expect = [](const irs::ColumnReader& column, uint64_t first,
                         uint64_t last, Ranges& out) {
    const auto add = [&](uint64_t offset, uint64_t size) {
      if (size != 0) {
        out.emplace_back(offset, size);
      }
    };
    const auto blocks = column.DataBlocks();
    for (size_t block = 0; block != blocks.size(); ++block) {
      if (column.DataBlockFirstRow(block + 1) > first &&
          column.DataBlockFirstRow(block) <= last) {
        add(blocks[block].file_offset,
            blocks[block].byte_size + irs::encoding::kReadSlack);
        add(blocks[block].source_offset, blocks[block].source_size);
        add(blocks[block].shared_offset, blocks[block].shared_size);
      }
    }
  };
  const auto sorted = [](Ranges ranges) {
    absl::c_sort(ranges);
    ranges.erase(std::unique(ranges.begin(), ranges.end()), ranges.end());
    return ranges;
  };
  std::vector<duckdb::FileRange> extents;
  for (const auto id : {kPlain, kStruct, kArray}) {
    SCOPED_TRACE(id);
    const auto* column = reader.Column(id);
    ASSERT_NE(nullptr, column);
    EXPECT_EQ(id != kPlain, column->HasValidity());
    std::vector<duckdb::FileRange> collected;
    column->CollectBlocks(rows.front(), rows.back(), {}, collected);
    Ranges found;
    for (const auto& range : collected) {
      found.emplace_back(range.offset, range.size);
      extents.push_back(range);
    }
    Ranges expected;
    if (id == kPlain) {
      expect(*column, rows.front(), rows.back(), expected);
      EXPECT_EQ(2, expected.size());
    } else {
      expect(*column->Validity(), rows.front(), rows.back(), expected);
    }
    if (id == kStruct) {
      for (const size_t field : {0, 1}) {
        expect(column->StructField(field), rows.front(), rows.back(), expected);
      }
    } else if (id == kArray) {
      expect(*column->Child(), rows.front() * kDim, rows.back() * kDim + 2,
             expected);
    }
    EXPECT_EQ(sorted(expected), sorted(found));
  }
  auto& cache = irs::Runtime::Get().FileCache();
  DropCachedBlocks(cache);
  for (auto& extent : extents) {
    reader.File()->Prefetch({&extent, 1});
  }
  const auto prefetched = cache.GetStatistics().misses;

  irs::ReadContext ctx{reader};
  const duckdb::LogicalType btype{duckdb::LogicalTypeId::BIGINT};
  for (const auto& [id, type] :
       {std::pair{kPlain, btype}, std::pair{kStruct, stype},
        std::pair{kArray, atype}}) {
    const auto& column = *reader.Column(id);
    auto state = column.InitScan(ctx);
    duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
    irs::column_internal::GatherRows(column, state, Rows{rows}, out, 0);
    if (id == kPlain) {
      out.Flatten();
      const auto* data = duckdb::FlatVector::GetData<int64_t>(out);
      const auto& validity = duckdb::FlatVector::Validity(out);
      for (size_t i = 0; i != rows.size(); ++i) {
        ASSERT_EQ(valid(rows[i]), validity.RowIsValid(i)) << rows[i];
        if (valid(rows[i])) {
          EXPECT_EQ(Scrambled(rows[i]), data[i]) << rows[i];
        }
      }
    }
  }
  EXPECT_EQ(prefetched, cache.GetStatistics().misses);
}

int64_t Mixed(uint64_t row) {
  auto bits = static_cast<uint64_t>(Scrambled(row));
  bits ^= bits >> 31;
  bits *= 0xD6E8FEB86659FD93ULL;
  return static_cast<int64_t>(bits ^ (bits >> 29));
}

void WriteMixedColumn(const tests::IndexDir& dir, irs::field_id id,
                      uint32_t rg_size, uint64_t rows) {
  irs::ColWriter writer{dir.Tracker("seg")};
  auto& plain =
    writer.OpenColumn(id, duckdb::LogicalType::BIGINT,
                      {.skip_validity = true, .row_group_size = rg_size});
  for (uint64_t pos = 0; pos != rows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector p{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    auto* pd = duckdb::FlatVector::GetDataMutable<int64_t>(p);
    for (duckdb::idx_t k = 0; k != STANDARD_VECTOR_SIZE; ++k) {
      pd[k] = Mixed(pos + k);
    }
    duckdb::FlatVector::SetSize(p, STANDARD_VECTOR_SIZE);
    plain.Append(p, STANDARD_VECTOR_SIZE);
  }
  writer.Commit(0);
  dir.Seal("seg", *writer.TakeReader());
}

TEST(ObjectStoreIndexTest, a_column_scan_fetches_ahead_in_one_request) {
  constexpr uint32_t kRgSize = 16 * 1024;
  constexpr uint64_t kRows = 32 * kRgSize;
  constexpr irs::field_id kPlain = 1;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  WriteMixedColumn(dir, kPlain, kRgSize, kRows);
  const irs::SegmentReader reader = tests::OpenColReader(dir, "seg");
  const auto* column = reader.Column(kPlain);
  ASSERT_NE(nullptr, column);
  const auto blocks = column->DataBlocks();
  ASSERT_EQ(kRows / kRgSize, blocks.size());
  for (const auto& block : blocks) {
    ASSERT_LE(kRgSize * sizeof(int64_t), block.byte_size);
    ASSERT_GT(kRgSize * sizeof(int64_t) + 4096, block.byte_size);
  }

  DropCachedBlocks(irs::Runtime::Get().FileCache());
  store.ResetRequests();
  irs::ReadContext ctx{reader};
  auto state = column->InitScan(ctx);
  for (uint64_t pos = 0; pos != kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    column->Scan(state, out, STANDARD_VECTOR_SIZE);
    out.Flatten();
    const auto* data = duckdb::FlatVector::GetData<int64_t>(out);
    for (duckdb::idx_t k = 0; k != STANDARD_VECTOR_SIZE; ++k) {
      ASSERT_EQ(Mixed(pos + k), data[k]) << pos + k;
    }
  }
  EXPECT_EQ(3, store.Requests().get);
}

TEST(ObjectStoreIndexTest,
     a_scan_of_a_dependent_column_fetches_its_source_ahead) {
  constexpr uint32_t kRgSize = 16 * 1024;
  constexpr uint64_t kRows = 32 * kRgSize;
  constexpr irs::field_id kOne = 1;
  constexpr irs::field_id kOther = 2;
  const auto value = [](irs::field_id id, uint64_t row) {
    return Mixed(static_cast<uint64_t>(Mixed(row)) % 700 * 10 + id);
  };
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    irs::ColWriter writer{dir.Tracker("seg")};
    const irs::ColumnWriterOptions options{
      .row_group_size = kRgSize, .compression = irs::Compression::Compact};
    irs::ColumnWriter* const columns[] = {
      &writer.OpenColumn(kOne, duckdb::LogicalType::BIGINT, options),
      &writer.OpenColumn(kOther, duckdb::LogicalType::BIGINT, options),
    };
    for (auto* const column : columns) {
      for (uint64_t pos = 0; pos != kRows; pos += STANDARD_VECTOR_SIZE) {
        duckdb::Vector rows{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
        auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(rows);
        for (duckdb::idx_t k = 0; k != STANDARD_VECTOR_SIZE; ++k) {
          data[k] = value(column->Id(), pos + k);
        }
        duckdb::FlatVector::SetSize(rows, STANDARD_VECTOR_SIZE);
        column->Append(rows, STANDARD_VECTOR_SIZE);
      }
    }
    writer.Commit(kRows);
    dir.Seal("seg", *writer.TakeReader());
  }
  const irs::SegmentReader reader = tests::OpenColReader(dir, "seg");
  int64_t dependent = 0;
  for (const auto id : {kOne, kOther}) {
    ASSERT_NE(nullptr, reader.Column(id));
    dependent += absl::c_count_if(
      reader.Column(id)->DataBlocks(),
      [](const irs::ColumnBlockMeta& block) { return block.source_size != 0; });
  }
  ASSERT_EQ(kRows / kRgSize, dependent);
  for (const auto id : {kOne, kOther}) {
    SCOPED_TRACE(id);
    const auto* column = reader.Column(id);
    DropCachedBlocks(irs::Runtime::Get().FileCache());
    store.ResetRequests();
    irs::ReadContext ctx{reader};
    auto state = column->InitScan(ctx);
    for (uint64_t pos = 0; pos != kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      column->Scan(state, out, STANDARD_VECTOR_SIZE);
      out.Flatten();
      const auto* data = duckdb::FlatVector::GetData<int64_t>(out);
      for (duckdb::idx_t k = 0; k != STANDARD_VECTOR_SIZE; ++k) {
        ASSERT_EQ(value(id, pos + k), data[k]) << pos + k;
      }
    }
    EXPECT_GE(3, store.Requests().get);
  }
}

TEST(ObjectStoreIndexTest, a_centroid_layer_is_fetched_in_one_request) {
  constexpr uint32_t kDim = 128;
  constexpr size_t kNodes = 8;
  constexpr size_t kChildren = 256;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  irs::IvfMeta meta{.d = kDim, .metric = irs::VectorMetric::L2Sqr, .level = 1};
  {
    irs::CentroidsNode root{1, kDim};
    root.size = kNodes;
    root.centroids.resize(kNodes * kDim);
    for (size_t i = 0; i != kNodes; ++i) {
      std::fill_n(root.centroids.begin() + i * kDim, kDim,
                  static_cast<float>(i));
      root.child_offsets.push_back(i * kChildren);
    }
    root.child_offsets.push_back(kNodes * kChildren);
    irs::CentroidsNode leaves{0, kDim};
    leaves.size = kNodes * kChildren;
    leaves.centroids.resize(leaves.size * kDim);
    for (size_t i = 0; i != leaves.size; ++i) {
      std::fill_n(leaves.centroids.begin() + i * kDim, kDim,
                  static_cast<float>(i) / kChildren);
    }
    auto out = dir.Create("centroids");
    root.Serialize(*out);
    meta.size = out->Position();
    leaves.Serialize(*out);
    out->Close();
  }
  ASSERT_LT(meta.size, kBlock);
  const auto file = dir.Open("centroids", duckdb::MappedFileAccess::NORMAL);
  ASSERT_LT(kNodes * kBlock, file->GetSize());
  const irs::CentroidsTree tree{meta, 0, *file};
  ASSERT_EQ(kNodes, tree.Root().size);
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  store.ResetRequests();
  duckdb::InputFileReader in{*file};
  const std::vector<float> query(kDim, 0.F);
  std::vector<uint32_t> ids;
  tree.Search(query, in, kNodes, ids, nullptr);
  EXPECT_EQ(kNodes, ids.size());
  EXPECT_EQ(2, store.Requests().get);
}

TEST(ObjectStoreIndexTest, gathers_read_column_blocks_across_cache_blocks) {
  constexpr uint32_t kRgSize = 64 * 1024;
  constexpr uint64_t kRows = 4 * kRgSize;
  constexpr irs::field_id kPlain = 1;
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  WriteMixedColumn(dir, kPlain, kRgSize, kRows);
  const irs::SegmentReader reader = tests::OpenColReader(dir, "seg");
  const auto* column = reader.Column(kPlain);
  ASSERT_NE(nullptr, column);
  const auto blocks = column->DataBlocks();
  std::vector<uint64_t> rows;
  for (size_t block = 0; block != blocks.size(); ++block) {
    if (blocks[block].byte_size > reader.File()->BlockSize()) {
      rows.push_back(column->DataBlockFirstRow(block) + 5);
    }
  }
  ASSERT_EQ(kRows / kRgSize, rows.size());

  auto& cache = irs::Runtime::Get().FileCache();
  const auto gather = [&] {
    irs::ReadContext ctx{reader};
    auto state = column->InitScan(ctx);
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    irs::column_internal::GatherRows(*column, state, Rows{rows}, out, 0);
    out.Flatten();
    const auto* data = duckdb::FlatVector::GetData<int64_t>(out);
    for (size_t i = 0; i != rows.size(); ++i) {
      EXPECT_EQ(Mixed(rows[i]), data[i]) << rows[i];
    }
  };
  DropCachedBlocks(cache);
  gather();
  const auto fetches = cache.GetStatistics().fetches;
  gather();
  EXPECT_EQ(fetches, cache.GetStatistics().fetches);
}

TEST(ObjectStoreIndexTest, collected_variant_blocks_serve_gathers) {
  constexpr uint32_t kRgSize = 64 * 1024;
  constexpr irs::field_id kVariant = 4;
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    irs::ColWriter writer{dir.Tracker("seg")};
    auto& variants = writer.OpenColumn(kVariant, duckdb::LogicalType::VARIANT(),
                                       {.row_group_size = kRgSize});
    const auto source_type =
      duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::BIGINT},
                                   {"b", duckdb::LogicalType::VARCHAR}});
    for (uint64_t start = 0; start < 4 * kRgSize;
         start += STANDARD_VECTOR_SIZE) {
      const auto count =
        std::min<uint64_t>(STANDARD_VECTOR_SIZE, 4 * kRgSize - start);
      duckdb::Vector source{source_type, count};
      for (duckdb::idx_t row = 0; row != count; ++row) {
        const auto i = static_cast<int64_t>(start + row);
        source.SetValue(
          row, i % 7 == 0 ? duckdb::Value{source_type}
                          : duckdb::Value::STRUCT(
                              source_type,
                              {duckdb::Value::BIGINT(i),
                               duckdb::Value{absl::StrCat("v", i % 1000)}}));
      }
      duckdb::Vector variant{duckdb::LogicalType::VARIANT(), count};
      duckdb::VectorOperations::DefaultCast(source, variant, count);
      variants.Append(variant, count);
    }
    writer.Commit(0);
    dir.Seal("seg", *writer.TakeReader());
  }
  const irs::SegmentReader reader = tests::OpenColReader(dir, "seg");
  const auto* column = reader.Column(kVariant);
  ASSERT_NE(nullptr, column);

  const std::vector<uint64_t> rows{kRgSize + 10, kRgSize + 30000,
                                   2 * kRgSize + 5};
  std::vector<duckdb::FileRange> extents;
  column->CollectBlocks(rows.front(), rows.back(), {}, extents);
  ASSERT_FALSE(extents.empty());
  auto& cache = irs::Runtime::Get().FileCache();
  DropCachedBlocks(cache);
  for (auto& extent : extents) {
    reader.File()->Prefetch({&extent, 1});
  }
  const auto prefetched = cache.GetStatistics().misses;

  irs::ReadContext ctx{reader};
  auto state = column->InitScan(ctx);
  duckdb::Vector out{duckdb::LogicalType::VARIANT(), STANDARD_VECTOR_SIZE};
  irs::column_internal::GatherRows(*column, state, Rows{rows}, out, 0);
  for (size_t i = 0; i != rows.size(); ++i) {
    EXPECT_EQ(rows[i] % 7 == 0, out.GetValue(i).IsNull()) << rows[i];
  }
  EXPECT_EQ(prefetched, cache.GetStatistics().misses);
}

TEST(ObjectStoreIndexTest, reads_past_the_end_are_refused) {
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    auto out = dir.Create("short");
    out->Write<uint32_t>(42);
    out->Close();
  }
  const auto file = dir.Open("short", duckdb::MappedFileAccess::NORMAL);
  duckdb::InputFileReader in{*file};
  EXPECT_EQ(42, in.Read<int32_t>());
  EXPECT_THROW(in.Read<irs::byte_type>(), irs::DataCorrupted);
  in.Seek(2);
  irs::byte_type buf[8];
  EXPECT_THROW(in.ReadData(buf, sizeof(buf)), irs::DataCorrupted);
}

TEST(ObjectStoreIndexTest, a_listing_skips_nested_objects) {
  tests::ObjectStore();
  const auto root = Root();
  const tests::IndexDir dir{root};
  dir.Create("top")->Close();
  const tests::IndexDir nested{absl::StrCat(root, "/nested")};
  nested.Create("inner")->Close();

  EXPECT_EQ(std::vector<std::string>{"top"}, dir.Files());
}

TEST(ObjectStoreIndexTest, posting_heads_prefetch_every_clause) {
  constexpr size_t kDocs = 20000;
  constexpr irs::field_id kWords = 1;
  constexpr irs::field_id kText = 2;
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    auto writer = dir.Session();
    tests::Document doc;
    auto words =
      std::make_shared<tests::StringField>("words", irs::IndexFeatures::Freq);
    words->id = kWords;
    auto text = std::make_shared<tests::TextField<std::string>>("text");
    text->id = kText;
    doc.insert(words);
    doc.insert(text);
    for (size_t i = 0; i != kDocs; ++i) {
      words->value(i % 2 == 0 ? "long" : (i % 100 == 1 ? "short" : "other"));
      text->value(i % 50 == 0 ? "quick fox" : "fox quick");
      ASSERT_TRUE(tests::Insert(writer, doc));
    }
    dir.Commit(writer);
  }
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& segment = reader[0];

  const auto meta = [&](irs::field_id field, std::string_view term) {
    const auto* terms = segment.Field(field);
    EXPECT_NE(nullptr, terms);
    return std::pair{terms->Handles(),
                     terms->Lookup(irs::ViewCast<irs::byte_type>(term))};
  };
  const auto [words, long_list] = meta(kWords, "long");
  const auto short_list = meta(kWords, "short").second;
  ASSERT_LT(irs::doc_limits::kBlockSize, long_list.docs_count);
  ASSERT_LT(1, short_list.docs_count);

  const auto clause = [](std::string_view term) {
    return irs::TermClause{
      .field = kWords,
      .term = irs::bstring{irs::ViewCast<irs::byte_type>(term)}};
  };
  irs::BooleanFilter only;
  only.Add(clause("long"), irs::Occur::Must);
  const auto only_query = only.PrepareSegment(segment, {});
  irs::BooleanFilter either;
  either.Add(clause("long"), irs::Occur::Should);
  either.Add(clause("short"), irs::Occur::Should);
  either.SetMinShouldMatch(1);
  const auto terms_query = either.PrepareSegment(segment, {});
  auto& cache = irs::Runtime::Get().FileCache();
  DropCachedBlocks(cache);
  irs::PrefetchPostingHeads(*only_query, 2);
  EXPECT_FALSE(words.doc->IsResident(long_list.doc_start, 1));
  irs::PrefetchPostingHeads(*terms_query, 2);
  EXPECT_TRUE(words.doc->IsResident(long_list.doc_start, 1));
  EXPECT_TRUE(words.doc->IsResident(long_list.doc_start + long_list.index, 1));
  EXPECT_TRUE(words.doc->IsResident(short_list.doc_start, 1));

  irs::ByPhrase phrase;
  *phrase.mutable_field_id() = kText;
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  const auto phrase_query = phrase.PrepareSegment(segment, {});
  const auto [text, quick] = meta(kText, "quick");
  const auto quick_pos =
    segment.Field(kText)
      ->LookupRecord(irs::ViewCast<irs::byte_type>(std::string_view{"quick"}))
      .pos;
  ASSERT_NE(nullptr, text.pos);
  DropCachedBlocks(cache);
  EXPECT_FALSE(text.pos->IsResident(quick_pos.pos_start, 1));
  irs::PrefetchPostingHeads(*phrase_query, 1);
  EXPECT_TRUE(text.doc->IsResident(quick.doc_start, 1));
  EXPECT_TRUE(text.pos->IsResident(quick_pos.pos_start, 1));

  irs::ByPrefix prefix;
  *prefix.mutable_field_id() = kWords;
  prefix.mutable_options()->term =
    irs::ViewCast<irs::byte_type>(std::string_view{"sh"});
  const auto prefix_query = prefix.PrepareSegment(segment, {});
  DropCachedBlocks(cache);
  EXPECT_FALSE(words.doc->IsResident(short_list.doc_start, 1));
  irs::PrefetchPostingHeads(*prefix_query, 1);
  EXPECT_TRUE(words.doc->IsResident(short_list.doc_start, 1));

  irs::ByPhrase variadic;
  *variadic.mutable_field_id() = kText;
  variadic.mutable_options()->push_back<irs::ByPrefixOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"qui"});
  variadic.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  const auto variadic_query = variadic.PrepareSegment(segment, {});
  DropCachedBlocks(cache);
  EXPECT_FALSE(text.pos->IsResident(quick_pos.pos_start, 1));
  irs::PrefetchPostingHeads(*variadic_query, 1);
  EXPECT_TRUE(text.doc->IsResident(quick.doc_start, 1));
  EXPECT_TRUE(text.pos->IsResident(quick_pos.pos_start, 1));
}

TEST(ObjectStoreIndexTest, random_reads_fetch_only_their_blocks) {
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  const auto file = WriteUncached(dir);
  duckdb::InputFileReader in{*file};
  for (uint64_t block = 0; block < kBlocks; block += 2) {
    in.Seek(block * kBlock);
    std::ignore = in.Read<irs::byte_type>();
  }
  EXPECT_EQ(kBlocks / 2, tests::ObjectStore().Requests().get);

  irs::bstring buf(2 * kBlock + 2, 0);
  in.Seek(3 * kBlock - 1);
  in.ReadData(buf.data(), buf.size());
  EXPECT_EQ(kBlocks / 2 + 1, tests::ObjectStore().Requests().get);
}

TEST(ObjectStoreIndexTest, a_long_one_time_read_fetches_every_block_in_runs) {
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  constexpr uint64_t kSize = uint64_t{200} << 20;
  const std::vector<irs::byte_type> block(kBlock, 0x5A);
  {
    auto out = dir.Create("long");
    for (uint64_t written = 0; written < kSize; written += kBlock) {
      out->WriteData(block.data(), block.size());
    }
    out->Close();
  }
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  const auto file = dir.Open("long", duckdb::MappedFileAccess::NORMAL);
  tests::ObjectStore().ResetRequests();
  duckdb::InputFileReader in{*file};
  std::vector<irs::byte_type> read(kSize);
  in.ReadOnce(read.data(), kSize);
  EXPECT_EQ(kSize, static_cast<uint64_t>(absl::c_count(read, 0x5A)));
  EXPECT_LE(tests::ObjectStore().Requests().get, 2 * kSize / kPieceSize);
}

struct LeafSink {
  static constexpr bool kOrdered = true;

  void Run(irs::doc_id_t prev, uint32_t len) {
    for (uint32_t i = 1; i <= len; ++i) {
      docs.push_back(prev + i);
    }
  }

  void Bitset(irs::doc_id_t prev, const irs::UnalignedWord* bits,
              uint32_t words, irs::doc_id_t) {
    positions.push_back(in->Position());
    const auto origin = irs::block_codec::BitsetBase(prev);
    for (uint32_t i = 0; i != words * 64; ++i) {
      if ((bits[i / 64] >> (i % 64)) & 1) {
        docs.push_back(origin + i);
      }
    }
  }

  void Doc(irs::doc_id_t doc) { docs.push_back(doc); }

  const duckdb::InputFileReader* in = nullptr;
  std::vector<irs::doc_id_t> docs;
  std::vector<uint64_t> positions;
};

TEST(ObjectStoreIndexTest,
     a_bitset_leaf_reaches_its_sink_in_the_block_it_lies_in) {
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  constexpr uint32_t kLen = irs::doc_limits::kBlockSize;
  std::vector<irs::doc_id_t> sparse(kLen);
  std::vector<irs::doc_id_t> dense;
  for (uint32_t i = 0; i != kLen; ++i) {
    sparse[i] = 1 + 1000 * i;
  }
  for (uint32_t i = 0; i != kLen; ++i) {
    dense.push_back((i == 0 ? sparse.back() : dense.back()) + 1 + i % 4);
  }
  std::vector<uint32_t> freqs(kLen);
  for (uint32_t i = 0; i != kLen; ++i) {
    freqs[i] = 0x40000000U | ((i * 2654435761U) >> 2);
  }
  uint32_t buf[irs::block_io::kEncWords];
  duckdb::MemoryStream leaves;
  irs::block_io::WriteTailDelta(kLen, leaves, sparse.data(),
                                irs::doc_limits::kInvalid, buf);
  irs::block_io::WriteTail(kLen, leaves, freqs.data(), buf);
  const auto bitset_at = leaves.GetPosition();
  irs::block_io::WriteTailDelta(kLen, leaves, dense.data(), sparse.back(), buf);
  const auto freqs_at = leaves.GetPosition();
  irs::block_io::WriteTail(kLen, leaves, freqs.data(), buf);
  const auto end = leaves.GetPosition();
  irs::block_io::WriteSlack(leaves);
  ASSERT_TRUE(irs::block_codec::IsTokenBitset(leaves.GetData()[bitset_at]));
  ASSERT_GT(end - bitset_at, irs::block_io::kEncBytes);
  const uint64_t start = kBlock - irs::block_io::kEncBytes - bitset_at;
  {
    auto out = dir.Create("bitset.doc");
    const std::vector<irs::byte_type> filler(start, 0x5A);
    out->WriteData(filler.data(), filler.size());
    out->WriteData(leaves.GetData(), leaves.GetPosition());
    out->Close();
  }
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  const auto file = dir.Open("bitset.doc", duckdb::MappedFileAccess::NORMAL);
  ASSERT_EQ(nullptr, file->Data());
  irs::PostingMeta meta;
  meta.docs_count = 2 * kLen;
  meta.doc_start = start;
  duckdb::InputFileReader in{*file};
  in.Seek(start);
  in.ReadAheadUntil(start + end);
  irs::detail::EncBuf enc;
  irs::detail::HoleBuf holes;
  irs::DocsBuf docs;
  LeafSink sink{.in = &in};
  irs::detail::ReadPosting(meta, in, enc.data, holes.data, docs,
                           /*has_freq=*/true, sink);

  auto expected = sparse;
  expected.insert(expected.end(), dense.begin(), dense.end());
  EXPECT_EQ(expected, sink.docs);
  ASSERT_EQ(1, sink.positions.size());
  EXPECT_LT(sink.positions[0], kBlock);
  EXPECT_LT(start + freqs_at, kBlock);
}

constexpr uint64_t kValues = 100000;
constexpr uint64_t kChunkEvery = 25000;

const irs::bstring& Chunk() {
  static const irs::bstring chunk(2 * kBlock + 100, irs::byte_type{0x5A});
  return chunk;
}

void WriteValues(duckdb::WriteStream& out, uint64_t from, uint64_t to) {
  for (uint64_t i = from; i != to; ++i) {
    out.WriteVarint<uint64_t>(i * 2654435761);
    out.Write<uint32_t>(static_cast<uint32_t>(i));
    out.Write<irs::byte_type>(static_cast<irs::byte_type>(i));
    if (i % kChunkEvery == 0) {
      out.WriteData(Chunk().data(), Chunk().size());
    }
  }
}

void ReadValues(const tests::IndexDir& dir, uint32_t checksum) {
  const auto file = dir.Open("values", duckdb::MappedFileAccess::NORMAL);
  duckdb::InputFileReader in{*file};
  irs::bstring read(Chunk().size(), irs::byte_type{0});
  for (uint64_t i = 0; i != kValues; ++i) {
    ASSERT_EQ(i * 2654435761, irs::ReadV64(in));
    ASSERT_EQ(static_cast<int32_t>(i), in.Read<int32_t>());
    ASSERT_EQ(static_cast<irs::byte_type>(i), in.Read<irs::byte_type>());
    if (i % kChunkEvery == 0) {
      in.ReadData(read.data(), read.size());
      ASSERT_EQ(Chunk(), read);
    }
  }
  const auto body = in.Position();
  ASSERT_EQ(static_cast<int64_t>(kValues), in.Read<int64_t>());
  ASSERT_EQ(file->GetSize(), in.Position());
  duckdb::InputFileReader whole{*file};
  irs::bstring bytes(body, irs::byte_type{0});
  whole.ReadData(bytes.data(), bytes.size());
  absl::crc32c_t crc{0};
  crc = absl::ExtendCrc32c(
    crc, {reinterpret_cast<const char*>(bytes.data()), bytes.size()});
  EXPECT_EQ(static_cast<uint32_t>(crc), checksum);
}

TEST(ObjectStoreIndexTest, written_files_read_back_from_their_cache_blocks) {
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  uint32_t checksum = 0;
  {
    auto out = dir.Create("values");
    WriteValues(*out, 0, kValues);
    checksum = out->Checksum();
    out->Write<uint64_t>(kValues);
    out->Close();
  }
  tests::ObjectStore().ResetRequests();
  ReadValues(dir, checksum);
  EXPECT_EQ(0, tests::ObjectStore().Requests().get);

  DropCachedBlocks(irs::Runtime::Get().FileCache());
  ReadValues(dir, checksum);
  EXPECT_NE(0, tests::ObjectStore().Requests().get);
}

TEST(ObjectStoreIndexTest, a_merge_reads_its_segments_ahead) {
  constexpr size_t kSegments = 2;
  constexpr size_t kDocs = 150000;
  constexpr size_t kWords = 24;
  constexpr irs::field_id kText = 1;
  auto& store = tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  {
    auto writer = dir.Session();
    tests::Document doc;
    auto text = std::make_shared<tests::TextField<std::string>>("text");
    text->id = kText;
    doc.insert(text);
    std::string value;
    for (size_t segment = 0; segment != kSegments; ++segment) {
      for (size_t i = 0; i != kDocs; ++i) {
        value.clear();
        for (size_t word = 0; word != kWords; ++word) {
          absl::StrAppend(&value, "w", (i * 31 + word * 17) % 5003, " ");
        }
        text->value(value);
        ASSERT_TRUE(tests::Insert(writer, doc));
      }
      dir.Commit(writer);
    }
  }
  const auto restarted = dir.Reopen();
  const auto reader = restarted.Read();
  ASSERT_EQ(kSegments, reader.size());
  uint64_t blocks = 0;
  for (const auto& segment : reader) {
    const auto* terms = segment.Field(kText);
    ASSERT_NE(nullptr, terms);
    const auto handles = terms->Handles();
    for (const auto* file : {handles.doc, handles.pos, handles.pay}) {
      ASSERT_NE(nullptr, file);
      blocks += (file->GetSize() + kBlock - 1) / kBlock;
    }
  }
  ASSERT_LT(128, blocks);
  DropCachedBlocks(irs::Runtime::Get().FileCache());
  store.ResetRequests();
  const tests::IndexDir merged{TestEnv::MemoryRoot()};
  irs::MergeWriter merger{merged.Directory(), irs::SegmentWriterOptions{}};
  merger.Reset(reader);
  const tests::merge::MergeSession session{1};
  const auto flushed =
    merger.Flush(session.Context(), irs::NextSegmentId(merged.SegmentIds()));
  ASSERT_TRUE(flushed);
  ASSERT_NE(nullptr, flushed->segment);
  EXPECT_LT(store.Requests().get, blocks / 3);
}

#ifdef SDB_FAULT_INJECTION
TEST(ObjectStoreIndexTest, a_write_short_of_cache_blocks_uploads_every_byte) {
  tests::ObjectStore();
  const tests::IndexDir dir{Root()};
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  uint32_t checksum = 0;
  {
    auto out = dir.Create("values");
    WriteValues(*out, 0, kValues / 2);
    ASSERT_TRUE(duckdb::FaultPoints::Arm("remote_write_cache_block"));
    WriteValues(*out, kValues / 2, kValues);
    checksum = out->Checksum();
    out->Write<uint64_t>(kValues);
    out->Close();
  }
  duckdb::FaultPoints::Clear();
  tests::ObjectStore().ResetRequests();
  ReadValues(dir, checksum);
  EXPECT_NE(0, tests::ObjectStore().Requests().get);
}
#endif

}  // namespace
