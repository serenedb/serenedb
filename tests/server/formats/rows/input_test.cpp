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
#include <absl/strings/str_cat.h>

#if defined(__linux__)
#include <fcntl.h>
#include <unistd.h>
#endif

#include <algorithm>
#include <atomic>
#include <compare>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/cache/read_ahead.hpp"
#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/io/files/map_for_reading.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/csv/reader/buffer.hpp"
#include "server/formats/csv/reader/buffer_manager.hpp"
#include "server/formats/rows/input.hpp"
#include "server/formats/rows/lexer.hpp"
#include "server/formats/rows/ranges.hpp"
#include "server/formats/rows/remote.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/formats/rows/stream_test_utils.hpp"

namespace {

using duckdb::Allocator;
using duckdb::CSVBufferManager;
using duckdb::CSVReaderOptions;
using duckdb::FileCompressionType;
using duckdb::FileFlags;
using duckdb::FileRowSource;
using duckdb::FileSystem;
using duckdb::idx_t;
using duckdb::MAPPED_FILE_MIN_BYTES;
using duckdb::MappedRowSource;
using duckdb::OpenFileInfo;
using duckdb::RemoteRowSource;
using duckdb::ROW_PREFETCH_BYTES;
using duckdb::ROW_PREFETCH_STEP;
using duckdb::RowRanges;
using duckdb::RowReadResult;
using duckdb::RowView;
using duckdb::RowWindow;

class RowInputTest : public TestBase {};

// A full GoogleTest diff of millions of CSV records needs quadratic memory.
::testing::AssertionResult SameBytes(std::string_view actual,
                                     std::string_view expected) {
  if (actual == expected) {
    return ::testing::AssertionSuccess();
  }
  const auto mismatch = std::ranges::mismatch(actual, expected);
  const auto offset = static_cast<size_t>(mismatch.in1 - actual.begin());
  return ::testing::AssertionFailure()
         << "First difference at byte " << offset << ", got "
         << actual.substr(offset, 32) << ", expected "
         << expected.substr(offset, 32);
}

void WriteCsv(duckdb::Connection& con, const std::string& path, idx_t rows) {
  con
    .Query(absl::StrCat(
      "COPY (SELECT i AS a, 'value number ' || i AS b FROM range(", rows,
      ") t(i)) TO ", duckdb::Value{path}.ToSQLString(), " (HEADER false)"))
    ->ThrowIfError();
}

idx_t HeldCsvBytes(duckdb::ClientContext& context) {
  auto& manager = duckdb::BufferManager::GetBufferManager(context);
  for (const auto& info : manager.GetMemoryUsageInfo()) {
    if (info.tag == duckdb::MemoryTag::CSV_READER) {
      return info.size;
    }
  }
  ADD_FAILURE() << "Missing CSV reader memory accounting";
  return 0;
}

TEST_F(RowInputTest, SingleThreadedScanReleasesConsumedBuffers) {
  duckdb::Connection con;
  const auto path = (test_dir() / "release_buffers.csv.gz").string();
  WriteCsv(con, path, 1000000);
  con.Query("SET threads = 1")->ThrowIfError();
  // Retaining the query result would hide memory use during the scan.
  duckdb::QueryResultStream<> stream{con.Submit(absl::StrCat(
    "SELECT a, b FROM read_csv(", duckdb::Value{path}.ToSQLString(),
    ", parallel = false, buffer_size = 1048576, header = false, "
    "auto_detect = false, columns = {'a': 'BIGINT', 'b': 'VARCHAR'})"))};
  idx_t rows = 0;
  idx_t held = 0;
  while (auto chunk = stream.Fetch()) {
    rows += chunk->size();
    held = std::max(held, HeldCsvBytes(*con.context));
  }
  ASSERT_FALSE(stream.HasError()) << stream.GetError();
  EXPECT_EQ(rows, 1000000);
  EXPECT_LE(held, 8 * 1048576);
}

TEST_F(RowInputTest, StreamViewsReadAheadAndRestartAfterBackwardSeek) {
  duckdb::Connection con;
  con.Query("SET threads = 1")->ThrowIfError();
  const auto path = (test_dir() / "stream_row_source.csv.gz").string();
  con
    .Query(absl::StrCat("COPY (SELECT i % 1000 FROM range(3000000) t(i)) TO ",
                        duckdb::Value{path}.ToSQLString(), " (HEADER false)"))
    ->ThrowIfError();
  std::string expected;
  expected.reserve(3000000 * 4);
  for (idx_t i = 0; i < 3000000; ++i) {
    absl::StrAppend(&expected, i % 1000, "\n");
  }
  ASSERT_GT(expected.size(), 3 * FileRowSource::STREAM_CHUNK_BYTES);
  sdb::test::BeginStatement(*con.context);
  CSVReaderOptions options;
  auto manager =
    CSVBufferManager::Open(*con.context, options, OpenFileInfo{path});
  std::atomic<idx_t> bytes_read{0};
  duckdb::RowInput input{*con.context, *manager, path, true, &bytes_read};
  ASSERT_TRUE(input.file);
  ASSERT_FALSE(input.Rows().Viewable());
  input.ReadInOrder();
  auto& rows = input.Rows();
  ASSERT_TRUE(rows.Viewable());
  std::string read;
  read.reserve(expected.size());
  std::vector<RowView> views;
  for (idx_t at = 0;;) {
    views.clear();
    const auto got = rows.View(at, 3 << 20, views);
    if (!got) {
      break;
    }
    for (const auto& view : views) {
      ASSERT_EQ(view.offset, read.size());
      ASSERT_LE(view.size, FileRowSource::STREAM_CHUNK_BYTES);
      read.append(view.data, view.size);
    }
    at += got;
    ASSERT_EQ(read.size(), at);
    rows.Release(at);
  }
  ASSERT_TRUE(SameBytes(read, expected));
  ASSERT_TRUE(rows.End().IsValid());
  EXPECT_EQ(rows.End().GetIndex(), expected.size());
  char head[1000];
  ASSERT_EQ(rows.Read(head, sizeof(head), 0), sizeof(head));
  EXPECT_EQ(std::string_view(head, sizeof(head)),
            std::string_view(expected).substr(0, sizeof(head)));
  char middle[5000];
  const auto from = expected.size() / 2 + 3;
  ASSERT_EQ(rows.Read(middle, sizeof(middle), from), sizeof(middle));
  EXPECT_EQ(std::string_view(middle, sizeof(middle)),
            std::string_view(expected).substr(from, sizeof(middle)));
}

TEST_F(RowInputTest, SequentialBuffersReleaseAfterEarlierBuffersReturn) {
  duckdb::Connection con;
  const auto path = (test_dir() / "release_out_of_order.csv.gz").string();
  WriteCsv(con, path, 1000000);
  sdb::test::BeginStatement(*con.context);
  CSVReaderOptions options;
  options.buffer_size_option.Set(1048576);
  auto manager = CSVBufferManager::Open(*con.context, options,
                                        OpenFileInfo{path}, false, nullptr);
  ASSERT_FALSE(manager->HasKnownBufferRanges());
  for (idx_t buffer = 0; buffer < 3; ++buffer) {
    ASSERT_TRUE(manager->GetBuffer(buffer));
  }
  const auto loaded = HeldCsvBytes(*con.context);
  manager->ResetBuffer(1);
  EXPECT_EQ(HeldCsvBytes(*con.context), loaded);
  manager->ResetBuffer(0);
  EXPECT_LE(HeldCsvBytes(*con.context) + 1048576, loaded);
}

class FailingReadFileSystem final : public duckdb::LocalFileSystem {
 public:
  explicit FailingReadFileSystem(std::string path) : _path{std::move(path)} {}
  using LocalFileSystem::Read;
  std::string GetName() const final { return "FailingReadFileSystem"; }
  bool CanHandleFile(const std::string& path) final { return path == _path; }
  void FailNextRead() { _fail = true; }
  bool FailurePending() const { return _fail.load(); }

  void Read(duckdb::FileHandle& handle, void* buffer, int64_t bytes,
            idx_t location) final {
    if (_fail.exchange(false)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected read failure"));
    }
    LocalFileSystem::Read(handle, buffer, bytes, location);
  }

 private:
  std::string _path;
  std::atomic<bool> _fail{false};
};

TEST_F(RowInputTest, NextPinRetriesFailedCsvBufferLoad) {
  const auto path = (test_dir() / "load_failure.csv").string();
  duckdb::Connection con;
  WriteCsv(con, path, 50000);
  auto local = FileSystem::CreateLocal();
  auto file = local->OpenFile(path, FileFlags::FILE_FLAGS_READ);
  const auto size = file->GetFileSize();
  ASSERT_GT(size, 262144);
  auto content = std::make_unique_for_overwrite<char[]>(size);
  file->Read(content.get(), size, 0);
  auto failing = std::make_unique<FailingReadFileSystem>(path);
  auto& source = *failing;
  auto& files = irs::Runtime::Get().Files();
  files.RegisterSubSystem(std::move(failing));
  const absl::Cleanup unregister = [&] {
    files.UnregisterSubSystem(source.GetName());
  };
  sdb::test::BeginStatement(*con.context);
  CSVReaderOptions options;
  options.buffer_size_option.Set(262144);
  auto manager = CSVBufferManager::Open(*con.context, options,
                                        OpenFileInfo{path}, false, nullptr);
  ASSERT_TRUE(manager->HasKnownBufferRanges());
  source.FailNextRead();
  EXPECT_ANY_THROW(manager->GetBuffer(1));
  EXPECT_FALSE(source.FailurePending());
  auto buffer = manager->GetBuffer(1);
  ASSERT_TRUE(buffer);
  EXPECT_EQ(
    std::string_view(buffer->Ptr(), buffer->actual_size),
    std::string_view(content.get(), size).substr(262144, buffer->actual_size));
}

struct Range {
  idx_t begin;
  idx_t end;
  auto operator<=>(const Range&) const = default;
};

struct RecordingRowSource final : duckdb::RowSource {
  explicit RecordingRowSource(std::string input)
    : data{std::move(input)}, size{data.size()} {
    data.append(RowWindow::PADDING, '\0');
  }

  idx_t Read(char* out, idx_t count, idx_t offset) const final {
    return tests::CopyRowBytes({data.data(), size}, out, count, offset);
  }

  duckdb::RowMemory Memory() const final {
    return {.buffer = std::make_shared<duckdb::RowBuffer>(),
            .data = data.data()};
  }
  void Want(idx_t begin, idx_t end) final { wants.emplace_back(begin, end); }
  void ReadInPlace(idx_t begin, idx_t end) final {
    reads.emplace_back(begin, end);
  }
  void Done(idx_t begin, idx_t end) final { dones.emplace_back(begin, end); }
  duckdb::optional_idx End() const final { return size; }

  std::string data;
  idx_t size;
  std::vector<Range> wants;
  std::vector<Range> reads;
  std::vector<Range> dones;
};

TEST_F(RowInputTest, RangesPrefetchAheadAndReleaseFinishedBytes) {
  constexpr std::string_view kRow = "12345,abcdefgh\n";
  constexpr idx_t kRows = 700000;
  constexpr idx_t kSize = kRow.size() * kRows;
  std::string data;
  data.reserve(kSize + RowWindow::PADDING);
  for (idx_t i = 0; i < kRows; ++i) {
    data += kRow;
  }
  RecordingRowSource source{std::move(data)};
  duckdb::RowLexer lexer{duckdb::RowDialect::PostgresCsv(',', '"', '"'), 2,
                         1 << 20, true};
  RowRanges ranges{Allocator::DefaultAllocator(), lexer, source, 0, kSize,
                   3 * 1024 * 1024 + 7,           true};
  ASSERT_TRUE(ranges.WholeFile());
  duckdb::RowRangeReader reader{ranges};
  idx_t rows = 0;
  idx_t range = 0;
  while (ranges.Claim(range)) {
    reader.Start(range, true, false, false);
    while (true) {
      const auto result = reader.Advance(STANDARD_VECTOR_SIZE);
      if (result == RowReadResult::DONE) {
        break;
      }
      ASSERT_EQ(result, RowReadResult::ROWS);
      const auto ready = reader.Ready();
      rows += ready;
      reader.Emit(ready);
    }
    ranges.Finish(range);
  }
  ASSERT_EQ(rows, kRows);
  ASSERT_EQ(source.dones.size(), ranges.RangeCount());
  for (idx_t i = 0; i < ranges.RangeCount(); ++i) {
    EXPECT_EQ(source.dones[i],
              (Range{ranges.RangeBegin(i), ranges.RangeEnd(i)}));
  }
  EXPECT_LE(source.wants.size(),
            kSize / ROW_PREFETCH_STEP + 2 * ranges.RangeCount());
  for (const auto& want : source.wants) {
    EXPECT_LE(want.end - want.begin, ROW_PREFETCH_BYTES + RowWindow::PIECE);
  }
  for (auto* requests : {&source.wants, &source.reads}) {
    absl::c_sort(*requests);
    idx_t covered = 0;
    for (const auto& request : *requests) {
      ASSERT_LT(request.begin, request.end);
      ASSERT_LE(request.end, kSize);
      ASSERT_LE(request.begin, covered);
      covered = std::max(covered, request.end);
    }
    EXPECT_EQ(covered, kSize);
    requests->clear();
  }
  duckdb::RowBytes bytes;
  ranges.ReadInto(bytes, 100, 50);
  EXPECT_EQ(bytes.data, source.Memory().data + 100);
  EXPECT_EQ(bytes.size, 50);
  ranges.ReadInto(bytes, kSize, 50);
  EXPECT_EQ(bytes.size, 0);
  EXPECT_EQ(source.wants, (std::vector<Range>{{100, 150}}));
  EXPECT_EQ(source.reads, (std::vector<Range>{{100, 150}}));
}

void WriteBytes(const std::string& path, std::string& bytes) {
  duckdb::LocalFileSystem local;
  auto file = local.OpenFile(
    path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
  file->Write(duckdb::QueryContext{}, bytes.data(), bytes.size(), 0);
}

void CheckCursor(duckdb::RowSourceCursor& cursor, std::span<char> step,
                 idx_t start, std::string_view expected) {
  std::string streamed;
  streamed.reserve(expected.size());
  for (idx_t offset = start;;) {
    const auto got = cursor.Read(step.data(), step.size(), offset);
    if (!got) {
      break;
    }
    streamed.append(step.data(), got);
    offset += got;
  }
  EXPECT_TRUE(SameBytes(streamed, expected));
}

TEST_F(RowInputTest, RemoteCursorReadsSequentiallyAndPastExpectedSpans) {
  duckdb::Connection con;
  sdb::test::BeginStatement(*con.context);
  auto& context = *con.context;
  auto& fs = FileSystem::GetFileSystem(context);
  const auto path = (test_dir() / "remote_cursor.bin").string();
  std::mt19937 random{7};
  std::string bytes;
  constexpr idx_t kSize = 3 * duckdb::ReadAhead::CHUNK_BYTES + 12345;
  bytes.resize_and_overwrite(kSize, [&](char* out, size_t) {
    for (idx_t i = 0; i < kSize; ++i) {
      out[i] = static_cast<char>(random());
    }
    return kSize;
  });
  WriteBytes(path, bytes);
  auto handle = fs.OpenFile(
    path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
  RemoteRowSource source{*handle, bytes.size(), Allocator::DefaultAllocator(),
                         irs::Runtime::Get().Scheduler()};
  EXPECT_EQ(source.End().GetIndex(), bytes.size());
  auto whole = std::make_unique_for_overwrite<char[]>(bytes.size());
  ASSERT_EQ(source.Read(whole.get(), bytes.size() + 10, 0), bytes.size());
  EXPECT_TRUE(SameBytes({whole.get(), bytes.size()}, bytes));
  auto cursor = source.Cursor();
  ASSERT_TRUE(cursor);
  char step[100000];
  CheckCursor(*cursor, step, 0, bytes);
  for (idx_t jump = 0; jump < 50; ++jump) {
    const auto begin = random() % bytes.size();
    const auto span = random() % (2 * duckdb::ReadAhead::FIRST_BATCH_BYTES);
    SCOPED_TRACE(begin);
    SCOPED_TRACE(span);
    cursor->Expect(begin, begin + span);
    const auto count = std::min<idx_t>(
      span + duckdb::ReadAhead::FIRST_BATCH_BYTES + 77, bytes.size() - begin);
    // Keep each destination at the requested size so an overrun cannot hide
    // in the buffer for the whole file.
    auto out = std::make_unique_for_overwrite<char[]>(count);
    for (idx_t done = 0; done < count;) {
      const auto got = cursor->Read(
        out.get() + done, std::min<idx_t>(count - done, 65536), begin + done);
      ASSERT_GT(got, 0);
      done += got;
    }
    EXPECT_TRUE(SameBytes({out.get(), count},
                          std::string_view(bytes).substr(begin, count)));
  }
  EXPECT_EQ(cursor->Read(step, sizeof(step), bytes.size()), 0);
}

struct Segments final : duckdb::RowSource {
  explicit Segments(std::span<const std::string> pieces) {
    auto owner = std::make_shared<tests::LiveSegments>(1 << 16);
    idx_t offset = 0;
    views.reserve(pieces.size());
    for (const auto& piece : pieces) {
      views.emplace_back(owner, owner->Add(piece), offset, piece.size());
      offset += piece.size();
    }
  }

  idx_t Read(char*, idx_t, idx_t) const final { return 0; }
  bool Viewable() const final { return true; }
  idx_t View(idx_t offset, idx_t, std::vector<RowView>& out) const final {
    ++pulls;
    for (const auto& view : views) {
      if (offset >= view.offset && offset < view.offset + view.size) {
        const auto within = offset - view.offset;
        out.emplace_back(view.owner, view.data + within, offset,
                         view.size - within);
        return view.size - within;
      }
    }
    return 0;
  }
  std::vector<RowView> views;
  mutable idx_t pulls = 0;
};

TEST_F(RowInputTest, WindowStitchesOnlyRowsCrossingSegments) {
  const std::string pieces[]{"abc\ndefg", "hij\nklmnop\n",
                             absl::StrCat("q\n", std::string(298, 'r'))};
  const auto whole = absl::StrCat(pieces[0], pieces[1], pieces[2]);
  const std::string_view expected{whole};
  Segments source{pieces};
  RowRanges ranges{Allocator::DefaultAllocator(), source, 0,
                   std::numeric_limits<idx_t>::max(),
                   duckdb::DConstants::INVALID_INDEX};
  RowWindow window{ranges};
  window.StartViews(2);
  EXPECT_EQ(window.read_to, 2);
  window.Read(2);
  EXPECT_EQ(window.bytes->data, source.views[0].data + 2);
  EXPECT_EQ(window.read_to, pieces[0].size());
  EXPECT_EQ(source.pulls, 1);

  window.Read(4);
  EXPECT_EQ(source.pulls, 2);
  ASSERT_GT(window.read_to, pieces[0].size());
  EXPECT_EQ(window.bytes->offset, 4);
  EXPECT_EQ(std::string_view(window.bytes->data, window.read_to - 4),
            expected.substr(4, window.read_to - 4));
  RowWindow shared{ranges};
  shared.Share(window);
  EXPECT_EQ(shared.bytes, window.bytes);
  EXPECT_EQ(shared.read_to, window.read_to);
  const auto second_end = pieces[0].size() + pieces[1].size();
  ASSERT_EQ(window.read_to, second_end);
  window.Read(pieces[0].size() + 4);
  EXPECT_EQ(source.pulls, 3);
  EXPECT_NE(window.bytes, shared.bytes);
  ASSERT_GT(window.read_to, second_end);
  ASSERT_LT(window.read_to, whole.size());
  EXPECT_EQ(std::string_view(window.bytes->data, window.read_to - 12),
            expected.substr(12, window.read_to - 12));
  EXPECT_EQ(std::string_view(shared.bytes->data, shared.read_to - 4),
            expected.substr(4, shared.read_to - 4));

  window.Read(second_end + 1);
  EXPECT_EQ(window.bytes->data, source.views[2].data + 1);
  EXPECT_EQ(window.read_to, whole.size());
  window.Read(whole.size() - 1);
  EXPECT_EQ(source.pulls, 4);
  EXPECT_EQ(window.read_to, whole.size());
}

TEST_F(RowInputTest, CursorRestartsSteppedPrefetchAfterJump) {
  constexpr idx_t kSize = 3 * ROW_PREFETCH_BYTES;
  RecordingRowSource source{std::string(kSize, 'x')};
  auto cursor = source.Cursor();
  ASSERT_TRUE(cursor);
  cursor->ReadInPlace(0, RowWindow::PIECE);
  EXPECT_EQ(source.reads, (std::vector<Range>{{0, RowWindow::PIECE}}));
  constexpr idx_t kEnd = RowWindow::PIECE + ROW_PREFETCH_BYTES;
  EXPECT_EQ(source.wants, (std::vector<Range>{{0, kEnd}}));
  for (idx_t at = RowWindow::PIECE; at <= ROW_PREFETCH_STEP;
       at += RowWindow::PIECE) {
    cursor->ReadInPlace(at, at + RowWindow::PIECE);
  }
  ASSERT_EQ(source.wants.size(), 2);
  EXPECT_EQ(source.wants[1], (Range{kEnd, ROW_PREFETCH_STEP + kEnd}));
  source.wants.clear();
  constexpr idx_t kJump = 2 * ROW_PREFETCH_BYTES + 100;
  cursor->ReadInPlace(kJump, kJump + RowWindow::PIECE);
  EXPECT_EQ(source.wants, (std::vector<Range>{{kJump, kSize}}));
  cursor->ReadInPlace(kJump + RowWindow::PIECE, kSize);
  EXPECT_EQ(source.wants.size(), 1);
  char out[16];
  EXPECT_EQ(cursor->Read(out, sizeof(out), kSize - 4), 4);
}

class TestMapping : public duckdb::MemoryMappedFile {
 public:
  explicit TestMapping(std::string& bytes)
    : MemoryMappedFile{"test", FileFlags::FILE_FLAGS_READ,
                       duckdb::data_ptr_cast(bytes.data()), bytes.size()} {}
  void Sync() final {}
  bool Trim(idx_t, idx_t) final { return false; }
  void Close() final {}
};

struct Extent {
  idx_t offset;
  idx_t size;
  bool operator==(const Extent&) const = default;
};

struct RecordingMapping final : TestMapping {
  using TestMapping::TestMapping;
  void Prefetch(idx_t location, idx_t bytes) final {
    prefetched.emplace_back(location, bytes);
  }
  void Release(idx_t location, idx_t bytes) final {
    released.emplace_back(location, bytes);
  }
  bool IsCached(idx_t, idx_t) final { return cached; }

  bool cached = false;
  std::vector<Extent> prefetched;
  std::vector<Extent> released;
};

TEST_F(RowInputTest, ReadArbitrarySpansOfCompressedPieces) {
  duckdb::Connection con;
  auto compressed =
    FileSystem::GetFileSystem(*con.context)
      .GetCompressedFileSystem(FileCompressionType::ZSTD, "pieces.zst");
  ASSERT_TRUE(compressed);
  auto compressor = compressed->CreatePieces(std::nullopt)->CreateCompressor();
  std::string expected;
  std::string file;
  for (idx_t piece = 0; piece < 5; ++piece) {
    std::string input;
    if (piece != 2) {
      input.reserve(3000 * (piece + 1) * 9);
      for (idx_t row = 0; row < 3000 * (piece + 1); ++row) {
        absl::StrAppend(&input, piece, ",", row * 7919 % 100003, "\n");
      }
    }
    duckdb::CompressedPiece bytes;
    compressor->Compress(duckdb::const_data_ptr_cast(input.data()),
                         input.size(), bytes);
    file.append(duckdb::const_char_ptr_cast(bytes.data.get()), bytes.size);
    expected += input;
    if (piece == 1) {
      constexpr char kSkippable[]{'\x5a', '\x2a', '\x4d', '\x18',
                                  '\x03', '\x00', '\x00', '\x00',
                                  'a',    'b',    'c'};
      file.append(kSkippable, sizeof(kSkippable));
    }
  }

  irs::TrackedVector<duckdb::PieceSpan> pieces;
  const auto find = [&](std::string_view data) {
    return compressed->FindPieces(duckdb::const_data_ptr_cast(data.data()),
                                  data.size(), pieces);
  };
  ASSERT_TRUE(find(file));
  ASSERT_EQ(pieces.size(), 5);
  EXPECT_EQ(pieces[2].output_size, 0);
  EXPECT_FALSE(find(std::string_view(file).substr(0, file.size() - 1)));
  constexpr std::string_view kUnknownSize{
    "\x28\xb5\x2f\xfd\x00\x00\x19\x00\x00"
    "abc",
    12};
  constexpr std::string_view kHugeSize{
    "\x28\xb5\x2f\xfd\xe0\x00\x00\x00\x08\x00\x00\x00\x00", 13};
  constexpr std::string_view kShortSkippable{
    "\x50\x2a\x4d\x18\x64\x00\x00\x00"
    "abc",
    11};
  for (const auto tail :
       {kUnknownSize, kHugeSize, kShortSkippable, std::string_view{"xyz"}}) {
    EXPECT_FALSE(find(absl::StrCat(file, tail)));
  }
  constexpr std::string_view kShortFrame{
    "\x28\xb5\x2f\xfd\x20\x06\x19\x00\x00"
    "abc",
    12};
  auto lying = absl::StrCat(file, kShortFrame);
  ASSERT_TRUE(find(lying));
  ASSERT_FALSE(pieces.empty());
  ASSERT_EQ(pieces.back().output_size, 6);
  {
    auto mapping = std::make_shared<RecordingMapping>(lying);
    duckdb::PiecedRowSource invalid{mapping, *compressed, pieces};
    char out[6];
    EXPECT_THROW(invalid.Read(out, 6, expected.size()), irs::BadCopyFileFormat);
    EXPECT_THROW(invalid.Read(out, 5, expected.size() + 1),
                 irs::BadCopyFileFormat);
  }

  auto mapping = std::make_shared<RecordingMapping>(file);
  ASSERT_TRUE(find(file));
  duckdb::PiecedRowSource source{mapping, *compressed, std::move(pieces)};
  EXPECT_EQ(source.Size(), expected.size());
  EXPECT_EQ(source.End().GetIndex(), expected.size());
  std::mt19937 random{42};
  for (idx_t read = 0; read < 300; ++read) {
    const auto offset = random() % (expected.size() + 1);
    const idx_t count = random() % 40000;
    SCOPED_TRACE(offset);
    SCOPED_TRACE(count);
    auto out = std::make_unique_for_overwrite<char[]>(count);
    const auto got = source.Read(out.get(), count, offset);
    ASSERT_EQ(got, std::min<idx_t>(count, expected.size() - offset));
    EXPECT_TRUE(SameBytes({out.get(), got},
                          std::string_view(expected).substr(offset, got)));
  }
  auto whole = std::make_unique_for_overwrite<char[]>(expected.size());
  ASSERT_EQ(source.Read(whole.get(), expected.size(), 0), expected.size());
  EXPECT_TRUE(SameBytes({whole.get(), expected.size()}, expected));
  EXPECT_FALSE(mapping->prefetched.empty());
  auto cursor = source.Cursor();
  ASSERT_TRUE(cursor);
  char step[1000];
  for (const idx_t start : {0, 12345, 100}) {
    SCOPED_TRACE(start);
    CheckCursor(*cursor, step, start, std::string_view(expected).substr(start));
  }
}

TEST_F(RowInputTest, BytesOfCompressedPiecesAreAskedForOnce) {
  duckdb::Connection con;
  auto compressed =
    FileSystem::GetFileSystem(*con.context)
      .GetCompressedFileSystem(FileCompressionType::ZSTD, "pieces.zst");
  ASSERT_TRUE(compressed);
  auto compressor = compressed->CreatePieces(std::nullopt)->CreateCompressor();
  constexpr idx_t kPiece = idx_t(1) << 18;
  std::mt19937 random{11};
  std::string expected;
  std::string file;
  while (file.size() < ROW_PREFETCH_BYTES + 3 * ROW_PREFETCH_STEP) {
    std::string input;
    input.resize_and_overwrite(kPiece, [&](char* out, size_t size) {
      for (size_t i = 0; i < size; ++i) {
        out[i] = static_cast<char>(random());
      }
      return size;
    });
    duckdb::CompressedPiece bytes;
    compressor->Compress(duckdb::const_data_ptr_cast(input.data()),
                         input.size(), bytes);
    file.append(duckdb::const_char_ptr_cast(bytes.data.get()), bytes.size);
    expected += input;
  }
  irs::TrackedVector<duckdb::PieceSpan> pieces;
  ASSERT_TRUE(compressed->FindPieces(duckdb::const_data_ptr_cast(file.data()),
                                     file.size(), pieces));
  auto mapping = std::make_shared<RecordingMapping>(file);
  duckdb::PiecedRowSource source{mapping, *compressed, std::move(pieces)};
  auto cursor = source.Cursor();
  char step[RowWindow::PIECE];
  CheckCursor(*cursor, step, 0, expected);
  ASSERT_FALSE(mapping->prefetched.empty());
  EXPECT_EQ(mapping->prefetched.front(), (Extent{0, ROW_PREFETCH_BYTES}));
  idx_t asked = 0;
  for (const auto& extent : mapping->prefetched) {
    EXPECT_EQ(extent.offset, asked);
    asked += extent.size;
  }
  EXPECT_EQ(asked, file.size());
}

std::string Alphabet(idx_t size) {
  std::string data;
  data.resize_and_overwrite(size, [size](char* out, size_t) {
    for (idx_t i = 0; i < size; ++i) {
      out[i] = static_cast<char>('a' + i % 26);
    }
    return size;
  });
  return data;
}

TEST_F(RowInputTest, MappedSourcePrefetchesOnlyMissingBytes) {
  auto data = Alphabet(10000);
  auto mapping = std::make_shared<RecordingMapping>(data);
  MappedRowSource source{mapping};
  EXPECT_EQ(source.Memory().data, data.data());
  EXPECT_EQ(source.End().GetIndex(), data.size());
  source.Want(100, 300);
  ASSERT_EQ(mapping->prefetched, (std::vector<Extent>{{100, 200}}));
  char out[64];
  ASSERT_EQ(source.Read(out, sizeof(out), data.size() - 10), 10);
  EXPECT_EQ(std::memcmp(out, data.data() + data.size() - 10, 10), 0);
  EXPECT_EQ(mapping->prefetched.back(), (Extent{data.size() - 10, 10}));
  EXPECT_EQ(source.Read(out, sizeof(out), data.size()), 0);
  ASSERT_EQ(mapping->prefetched.size(), 2);

  mapping->cached = true;
  source.Want(0, 5000);
  ASSERT_EQ(source.Read(out, 8, 0), 8);
  EXPECT_EQ(std::memcmp(out, data.data(), 8), 0);
  EXPECT_EQ(mapping->prefetched.size(), 2);

  mapping->cached = false;
  source.Want(0, 4000);
  ASSERT_EQ(mapping->prefetched.size(), 2);
  source.Want(4000, 6000);
  EXPECT_EQ(mapping->prefetched.back(), (Extent{5000, 1000}));
  source.ReadInPlace(0, 6000);
  source.Done(0, 4096);
  EXPECT_EQ(mapping->released, (std::vector<Extent>{{0, 4096}}));

  TestMapping plain{data};
  EXPECT_FALSE(plain.IsCached(0, data.size()));
  plain.Release(0, data.size());
  EXPECT_EQ(
    std::memcmp(plain.GetData(0, data.size()), data.data(), data.size()), 0);
}

TEST_F(RowInputTest, SmallRemovedAndGrownFilesAreNotMapped) {
  duckdb::Connection con;
  sdb::test::BeginStatement(*con.context);
  auto& context = *con.context;
  auto& fs = FileSystem::GetFileSystem(context);
  CSVReaderOptions options;
  const auto open = [&](const std::string& path) {
    return duckdb::CSVFileHandle::OpenFile(context, OpenFileInfo{path}, options,
                                           duckdb::CachingMode::NO_CACHING);
  };
  const auto map = [&](const std::string& path, duckdb::CSVFileHandle& file) {
    return MappedRowSource::Open(context, file.Handle(), path, file.FileSize());
  };
  const auto write = [](const std::string& path, idx_t rows) {
    std::string data{"a,b\n"};
    data.reserve(4 + 4 * rows);
    for (idx_t i = 0; i < rows; ++i) {
      data += "1,2\n";
    }
    WriteBytes(path, data);
  };
  constexpr idx_t kRows = MAPPED_FILE_MIN_BYTES / 4;
  const auto small = (test_dir() / "small_unmapped.csv").string();
  write(small, kRows - 2);
  auto small_handle = open(small);
  ASSERT_LT(small_handle->FileSize(), MAPPED_FILE_MIN_BYTES);
  EXPECT_FALSE(map(small, *small_handle));

  const auto gone = (test_dir() / "gone_after_open.csv").string();
  write(gone, kRows);
  auto gone_handle = open(gone);
  fs.RemoveFile(gone);
  EXPECT_FALSE(map(gone, *gone_handle));

  const auto path = (test_dir() / "grown_after_open.csv").string();
  write(path, kRows);
  auto handle = open(path);
  {
    auto append = fs.OpenFile(
      path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_APPEND);
    char extra[] = "3,4\n";
    append->Write(extra, sizeof(extra) - 1);
  }
  EXPECT_FALSE(map(path, *handle));
  auto reopened = open(path);
  auto mapped = map(path, *reopened);
  ASSERT_TRUE(mapped);
  EXPECT_EQ(mapped->End().GetIndex(), 4 + kRows * 4 + 4);
}

TEST_F(RowInputTest, WholeFileHolderKeepsReadAndMappedBytesAlive) {
  duckdb::Connection con;
  sdb::test::BeginStatement(*con.context);
  auto& context = *con.context;
  auto& fs = FileSystem::GetFileSystem(context);
  constexpr idx_t kSizes[]{0, 100, MAPPED_FILE_MIN_BYTES - 1,
                           MAPPED_FILE_MIN_BYTES, MAPPED_FILE_MIN_BYTES + 4097};
  for (const auto size : kSizes) {
    SCOPED_TRACE(size);
    const auto path = (test_dir() / absl::StrCat("whole_file_", size)).string();
    auto bytes = Alphabet(size);
    WriteBytes(path, bytes);
#if defined(__linux__)
    {
      const auto fd = open(path.c_str(), O_RDONLY);
      ASSERT_GE(fd, 0);
      absl::Cleanup release = [fd] { close(fd); };
      ASSERT_EQ(fdatasync(fd), 0);
      ASSERT_EQ(posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED), 0);
    }
#endif
    auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
    auto file = duckdb::ReadWholeFile(context, *handle, path);
    ASSERT_EQ(file->End().GetIndex(), size);
    auto memory = file->Memory();
    const auto* data = memory.data;
    ASSERT_TRUE(data);
    duckdb::RowBufferHolder holder{std::move(memory.buffer)};
    file.reset();
    handle.reset();
    ASSERT_TRUE(SameBytes({data, size}, bytes));
    if (!size) {
      continue;
    }
    {
      auto update = fs.OpenFile(
        path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE);
      char replacement = '#';
      update->Write(duckdb::QueryContext{}, &replacement, 1, 0);
    }
    EXPECT_EQ(data[0] == '#', size >= MAPPED_FILE_MIN_BYTES);
  }
}

TEST_F(RowInputTest, DecompressedWholeFileHasLexerPadding) {
  duckdb::Connection con;
  auto& context = *con.context;
  auto& fs = FileSystem::GetFileSystem(context);
  const auto path = (test_dir() / "whole_file_compressed.csv.gz").string();
  // Parallel COPY can reorder batches here. The expected bytes start at row 0.
  con
    .Query(absl::StrCat(
      "COPY (SELECT i FROM range(300000) t(i) ORDER BY i) TO ",
      duckdb::Value{path}.ToSQLString(), " (FORMAT csv, HEADER false)"))
    ->ThrowIfError();
  std::string expected;
  expected.reserve(300000 * 7);
  for (idx_t i = 0; i < 300000; ++i) {
    absl::StrAppend(&expected, i, "\n");
  }
  sdb::test::BeginStatement(*con.context);
  auto handle = fs.OpenFile(
    path, FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT);
  auto file = duckdb::ReadWholeFile(context, *handle, path);
  ASSERT_EQ(file->End().GetIndex(), expected.size());
  const auto memory = file->Memory();
  EXPECT_TRUE(SameBytes({memory.data, expected.size()}, expected));
  EXPECT_EQ(std::string_view(memory.data + expected.size(), RowWindow::PADDING),
            std::string(RowWindow::PADDING, '\0'));
  char piece[100];
  ASSERT_EQ(file->Read(piece, sizeof(piece), expected.size() - 10), 10);
  EXPECT_EQ(std::string_view(piece, 10),
            std::string_view(expected).substr(expected.size() - 10));
}

}  // namespace
