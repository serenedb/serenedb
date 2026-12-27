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
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <future>
#include <iresearch/avro/avro_binary.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/file_open_flags.hpp>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/common/serializer/buffered_file_writer.hpp>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/formats/row_input.hpp>
#include <iresearch/formats/row_stream.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/main/query_result_stream.hpp>
#include <iresearch/utils/default_init_allocator.hpp>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "row_stream_test_utils.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::FileFlags;
using duckdb::idx_t;
using duckdb::Value;
using tests::LiveRowStream;

struct Splits {
  uint64_t seed;
  idx_t largest;
  idx_t cut = 0;
  idx_t delay_frequency = 0;
  idx_t delay_us = 0;
};

void Feed(LiveRowStream& live, std::string_view data, Splits splits) {
  // A reader waiting for more data must also wake if the writer fails.
  absl::Cleanup close = [&] { live.Close(); };
  std::mt19937_64 rng{splits.seed};
  if (splits.largest == 0) {
    live.Append(data);
    return;
  }
  for (idx_t at = 0; at < data.size();) {
    auto piece = std::min<idx_t>(1 + rng() % splits.largest, data.size() - at);
    if (at < splits.cut && at + piece > splits.cut) {
      piece = splits.cut - at;
    }
    live.Append(data.substr(at, piece));
    at += piece;
    // At a forced cut or after every CSV piece the pinned writer draws only
    // the delay, so an extra random draw would also change subsequent splits.
    if (at == splits.cut || splits.delay_frequency == 1 ||
        (splits.delay_frequency && rng() % splits.delay_frequency == 0)) {
      absl::SleepFor(absl::Microseconds(rng() % splits.delay_us));
    }
  }
}

class RowStreamTest : public TestBase {
 protected:
  std::string WriteFile(std::string_view name, std::string_view data) {
    auto path = (test_dir() / name).string();
    duckdb::BufferedFileWriter writer{
      _fs, path,
      FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW};
    writer.WriteData(duckdb::const_data_ptr_cast(data.data()), data.size());
    writer.Close();
    return path;
  }

  void Register(const std::string& path,
                std::shared_ptr<duckdb::RowSource> source) {
    _connection.context->row_stream = {path, std::move(source)};
  }

  void CheckQuery(std::string_view sql, std::span<const Value> expected = {}) {
    duckdb::QueryResultStream<> result{_connection.Submit(sql)};
    idx_t rows = 0;
    while (auto chunk = result.Fetch()) {
      if (!expected.empty() && rows == 0 && chunk->size() != 0) {
        EXPECT_EQ(chunk->ColumnCount(), expected.size());
        for (idx_t i = 0;
             i < std::min<idx_t>(chunk->ColumnCount(), expected.size()); ++i) {
          EXPECT_EQ(chunk->GetValue(i, 0), expected[i]) << "column " << i;
        }
      }
      rows += chunk->size();
    }
    ASSERT_FALSE(result.HasError()) << result.GetError();
    if (!expected.empty()) {
      ASSERT_EQ(rows, 1);
    }
  }

  void CheckLive(const std::string& path,
                 const std::shared_ptr<LiveRowStream>& live,
                 std::string_view data, Splits splits, std::string_view sql,
                 std::span<const Value> expected = {}) {
    Register(path, live);
    absl::Cleanup remove = [&] { _connection.context->row_stream = {}; };
    auto writer =
      std::async(std::launch::async, [&] { Feed(*live, data, splits); });
    CheckQuery(sql, expected);
    writer.get();
  }

  duckdb::LocalFileSystem _fs;
  duckdb::Connection _connection;
};

TEST_F(RowStreamTest, ParallelCsvReadsALiveStreamAsItArrives) {
  _connection.Query("SET SESSION threads = 16")->ThrowIfError();
  std::mt19937_64 rng{53};
  std::string data;
  data.reserve(200000 * 52);
  int64_t sum = 0;
  for (idx_t row = 0; row < 200000; ++row) {
    const auto value = rng() % 1000000;
    sum += static_cast<int64_t>(value);
    absl::StrAppend(&data, value, ",\"");
    data.append(rng() % 40, 'x');
    data += ",y\"\n";
  }
  const auto path = WriteFile("live_row_stream.csv", "0,a\n");
  const auto sql =
    absl::StrCat("SELECT count(*), sum(a), count(DISTINCT b) FROM read_csv(",
                 Value{path}.ToSQLString(),
                 ", auto_detect = false, header = false, columns = {'a': "
                 "'BIGINT', 'b': 'VARCHAR'})");
  const std::array expected{Value::BIGINT(200000), Value::BIGINT(sum),
                            Value::BIGINT(40)};
  for (idx_t round = 0; round < 4; ++round) {
    SCOPED_TRACE(round);
    auto live = std::make_shared<LiveRowStream>();
    ASSERT_NO_FATAL_FAILURE(CheckLive(
      path, live, data,
      {.seed = round, .largest = 200000, .delay_frequency = 1, .delay_us = 500},
      sql, expected));
    ASSERT_FALSE(live->ReadReleased());
  }
}

TEST_F(RowStreamTest, RejectedCsvRowsKeepBlankLinesAcrossRangeStarts) {
  std::string data;
  data.reserve(3000 * 12);
  for (idx_t i = 0; i < 3000; ++i) {
    absl::StrAppend(&data, i, i % 5 == 0 ? ",bad" : ",1");
    data.append(i % 4 + 1, '\n');
  }
  const auto reference = WriteFile("blank_runs_reference.csv", data);
  const auto path = WriteFile("blank_runs_live.csv", "");
  constexpr std::string_view kOptions =
    "columns = {'a': 'INTEGER', 'b': 'INTEGER'}, header = false, "
    "auto_detect = false, delim = ',', store_rejects = true, ";
  ASSERT_NO_FATAL_FAILURE(CheckQuery(absl::StrCat(
    "SELECT * FROM read_csv(", Value{reference}.ToSQLString(), ", ", kOptions,
    "rejects_table = 'reference', rejects_scan = 'reference_scans', "
    "max_line_size = 16, parallel = false)")));
  ASSERT_NO_FATAL_FAILURE(
    CheckQuery("SELECT count(*) FILTER (WHERE csv_line LIKE chr(10) || "
               "'%,bad') > 100 FROM reference",
               std::array{Value::BOOLEAN(true)}));
  std::mt19937_64 rng{29};
  idx_t round = 0;
  for (const auto threads : {4, 1}) {
    _connection.Query(absl::StrCat("SET SESSION threads = ", threads))
      ->ThrowIfError();
    for (const auto* parallel : {"true", "false"}) {
      for (idx_t split = 0; split < 3; ++split, ++round) {
        SCOPED_TRACE(absl::StrCat("threads ", threads, " parallel ", parallel,
                                  " split ", split));
        const auto table = absl::StrCat("live_", round);
        auto live = std::make_shared<LiveRowStream>(true, 1 + split);
        ASSERT_NO_FATAL_FAILURE(CheckLive(
          path, live, data, {.seed = rng(), .largest = 300},
          absl::StrCat(
            "SELECT * FROM read_csv(", Value{path}.ToSQLString(), ", ",
            kOptions, "rejects_table = '", table, "', rejects_scan = '", table,
            "_scans', buffer_size = 16, parallel = ", parallel, ")")));
        ASSERT_NO_FATAL_FAILURE(CheckQuery(
          absl::StrCat(
            "SELECT count(*) FROM ((SELECT * EXCLUDE (scan_id) FROM ", table,
            " EXCEPT ALL SELECT * EXCLUDE (scan_id) FROM reference) UNION ALL "
            "(SELECT * EXCLUDE (scan_id) FROM reference EXCEPT ALL "
            "SELECT * EXCLUDE (scan_id) FROM ",
            table, "))"),
          std::array{Value::BIGINT(0)}));
      }
    }
  }
}

TEST_F(RowStreamTest, RejectedCsvRowsKeepBlankLinesThatArriveAlone) {
  const auto path = WriteFile("blank_lines_alone.csv", "");
  constexpr std::string_view kPieces[] = {"0,1\n", "\n", "\n", "\n1,bad\n"};
  for (const auto threads : {4, 1}) {
    SCOPED_TRACE(threads);
    _connection.Query(absl::StrCat("SET SESSION threads = ", threads))
      ->ThrowIfError();
    auto live = std::make_shared<LiveRowStream>(true);
    Register(path, live);
    absl::Cleanup remove = [&] { _connection.context->row_stream = {}; };
    auto writer = std::async(std::launch::async, [&] {
      absl::Cleanup close = [&] { live->Close(); };
      for (const auto piece : kPieces) {
        if (!live->AwaitReader()) {
          ADD_FAILURE() << "Reader stopped requesting data";
          return;
        }
        live->Append(piece);
      }
      EXPECT_TRUE(live->AwaitReader());
    });
    const auto table = absl::StrCat("alone_", threads);
    ASSERT_NO_FATAL_FAILURE(CheckQuery(absl::StrCat(
      "SELECT * FROM read_csv(", Value{path}.ToSQLString(),
      ", columns = {'a': 'INTEGER', 'b': 'INTEGER'}, header = false, "
      "auto_detect = false, store_rejects = true, buffer_size = 16, "
      "rejects_table = '",
      table, "', rejects_scan = '", table, "_scans')")));
    writer.get();
    ASSERT_NO_FATAL_FAILURE(
      CheckQuery(absl::StrCat("SELECT line::INTEGER, csv_line FROM ", table),
                 std::array{Value::INTEGER(5), Value{"\n\n\n1,bad"}}));
  }
}

TEST_F(RowStreamTest, JsonReadsLiveLinesAndArraysAcrossArbitrarySplits) {
  _connection.Query("SET SESSION threads = 8")->ThrowIfError();
  std::mt19937_64 rng{71};
  std::string lines;
  std::string array = "\xEF\xBB\xBF \n[ \n";
  lines.reserve(30000 * 64);
  array.reserve(30000 * 68);
  int64_t sum = 0;
  for (idx_t row = 0; row < 30000; ++row) {
    const auto value = rng() % 1000000;
    sum += static_cast<int64_t>(value);
    const auto start = lines.size();
    absl::StrAppend(&lines, "{\"a\": ", value, ", \"b\": \"");
    lines.append(rng() % 40, 'x');
    lines += "\"}";
    if (row) {
      array += " ,\n ";
    }
    array.append(lines, start, lines.size() - start);
    lines += '\n';
  }
  array += " \n]\n";
  const auto path = WriteFile("live_row_stream.json", "{}\n");
  struct Input {
    std::string_view data;
    std::string_view format;
  };
  const Input inputs[] = {
    {.data = lines, .format = "newline_delimited"},
    {.data = array, .format = "array"},
  };
  const std::array expected{Value::BIGINT(30000), Value::BIGINT(sum),
                            Value::BIGINT(40)};
  for (const auto& [data, format] : inputs) {
    const auto sql =
      absl::StrCat("SELECT count(*), sum(a), count(DISTINCT b) FROM read_json(",
                   Value{path}.ToSQLString(), ", format = '", format,
                   "', columns = {'a': 'BIGINT', 'b': 'VARCHAR'})");
    for (idx_t round = 0; round < 3; ++round) {
      SCOPED_TRACE(absl::StrCat(format, " round ", round));
      auto live = std::make_shared<LiveRowStream>();
      ASSERT_NO_FATAL_FAILURE(CheckLive(path, live, data,
                                        {.seed = round,
                                         .largest = round == 0 ? 3U : 100000U,
                                         .delay_frequency = 64,
                                         .delay_us = 200},
                                        sql, expected));
      ASSERT_FALSE(live->ReadReleased());
    }
  }
}

TEST_F(RowStreamTest, JsonHoldsTheWindowForNestedStrings) {
  _connection.Query("SET SESSION threads = 8")->ThrowIfError();
  std::mt19937_64 rng{73};
  std::string lines;
  lines.reserve(30000 * 136);
  for (idx_t row = 0; row < 30000; ++row) {
    const auto size = 13 + rng() % 40;
    lines += "{\"s\": {\"b\": \"";
    lines.append(size, 'x');
    lines += "\"}, \"l\": [\"";
    lines.append(size, 'x');
    lines += "\"]}\n";
  }
  const auto path = WriteFile("live_nested_stream.json", "{}\n");
  const auto sql = absl::StrCat(
    "SELECT count(*), count(DISTINCT s.b), count(DISTINCT l[1]) FROM "
    "read_json(",
    Value{path}.ToSQLString(),
    ", format = 'newline_delimited', columns = {'s': 'STRUCT(b VARCHAR)', 'l': "
    "'VARCHAR[]'})"
    " WHERE s.b LIKE 'x%' AND l[1] LIKE 'x%'");
  const std::array expected{Value::BIGINT(30000), Value::BIGINT(40),
                            Value::BIGINT(40)};
  for (idx_t round = 0; round < 3; ++round) {
    SCOPED_TRACE(round);
    auto live = std::make_shared<LiveRowStream>();
    ASSERT_NO_FATAL_FAILURE(CheckLive(
      path, live, lines, {.seed = round, .largest = 100000}, sql, expected));
  }
}

constexpr std::string_view kAvroSync{
  "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f", 16};

void AppendAvroLong(std::string& data, int64_t value) {
  uint8_t bytes[duckdb::AVRO_MAX_VARINT_SIZE];
  const auto size = duckdb::AvroWriteLong(value, bytes);
  data.append(duckdb::const_char_ptr_cast(bytes), size);
}

std::string AvroBlock(int64_t first, int64_t count) {
  std::string data;
  data.reserve(count * 8);
  for (int64_t x = first; x < first + count; ++x) {
    const auto label = absl::StrCat("v", x);
    AppendAvroLong(data, x);
    AppendAvroLong(data, static_cast<int64_t>(label.size()));
    data += label;
  }
  std::string block;
  AppendAvroLong(block, count);
  AppendAvroLong(block, static_cast<int64_t>(data.size()));
  absl::StrAppend(&block, data, kAvroSync);
  return block;
}

std::string AvroFiller(idx_t total) {
  // Find the same block boundary without allocating a multi-megabyte string
  // for every candidate length.
  for (int64_t length = static_cast<int64_t>(total); length > 0; --length) {
    const auto size =
      duckdb::AvroLongSize(0) + duckdb::AvroLongSize(length) + length;
    if (duckdb::AvroLongSize(1) +
          duckdb::AvroLongSize(static_cast<int64_t>(size)) + size +
          kAvroSync.size() !=
        total) {
      continue;
    }
    std::string block;
    block.reserve(total);
    AppendAvroLong(block, 1);
    AppendAvroLong(block, static_cast<int64_t>(size));
    AppendAvroLong(block, 0);
    AppendAvroLong(block, length);
    block.append(length, 'f');
    block += kAvroSync;
    EXPECT_EQ(block.size(), total);
    return block;
  }
  ADD_FAILURE() << "No Avro filler block of " << total << " bytes";
  return {};
}

TEST_F(RowStreamTest, AvroReadsBlocksAcrossLiveStreamTurns) {
  std::string header;
  duckdb::AvroWriteHeader(
    {
      {.key = "avro.schema",
       .value =
         R"({"type": "record", "name": "r", "fields": [{"name": "x", "type": "int"}, )"
         R"({"name": "label", "type": "string"}]})"},
      {.key = "avro.codec", .value = "null"},
    },
    kAvroSync.data(), header);
  constexpr auto kTurn = duckdb::RowInput::HOST_STREAM_BYTES;
  const auto five = AvroBlock(1, 5);
  const auto last = AvroBlock(1000, 3);
  const auto first = AvroFiller(kTurn - 1);
  struct Stream {
    std::string data;
    int64_t rows;
    int64_t sum;
  };
  const Stream streams[] = {
    {.data = absl::StrCat(header, first, AvroBlock(1, 100), last),
     .rows = 104,
     .sum = 8053},
    {.data = absl::StrCat(header, first, five, last), .rows = 9, .sum = 3018},
    {.data =
       absl::StrCat(header, AvroFiller(kTurn - (five.size() - 8)), five, last),
     .rows = 9,
     .sum = 3018},
  };
  const auto path = WriteFile("live_row_stream.avro", "");
  const auto sql = absl::StrCat("SELECT count(*), sum(x) FROM read_avro(",
                                Value{path}.ToSQLString(), ")");
  const auto turn_end = header.size() + kTurn;
  std::mt19937_64 rng{5};
  for (const auto threads : {8, 1}) {
    _connection.Query(absl::StrCat("SET SESSION threads = ", threads))
      ->ThrowIfError();
    for (const auto& [data, rows, sum] : streams) {
      const std::array expected{Value::BIGINT(rows), Value::HUGEINT(sum)};
      for (idx_t round = 0; round < 40; ++round) {
        auto live = std::make_shared<LiveRowStream>(true, 1 + round % 3);
        const auto cut = turn_end - 24 + rng() % 48;
        SCOPED_TRACE(absl::StrCat("threads ", threads, " rows ", rows,
                                  " round ", round, " cut ", cut));
        ASSERT_NO_FATAL_FAILURE(CheckLive(path, live, data,
                                          {.seed = rng(),
                                           .largest = 1 << 16,
                                           .cut = cut,
                                           .delay_frequency = 16,
                                           .delay_us = 2000},
                                          sql, expected));
      }
    }
  }
}

TEST_F(RowStreamTest, ArrowReadsLiveReceiveBuffersInPlace) {
  const auto written = (test_dir() / "host_stream_source.arrows").string();
  _connection
    .Query(absl::StrCat("COPY (SELECT i::BIGINT AS x, (i * 2)::BIGINT AS y "
                        "FROM range(200000) t(i)) TO ",
                        Value{written}.ToSQLString(),
                        " (FORMAT ARROWS, ROW_GROUP_SIZE 20000)"))
    ->ThrowIfError();
  const auto input = _fs.OpenFile(written, FileFlags::FILE_FLAGS_READ);
  irs::ScratchVector<char> bytes(input->GetFileSize());
  input->Read(bytes.data(), bytes.size(), 0);
  input->Close();
  const std::string_view data{bytes.data(), bytes.size()};
  ASSERT_GT(data.size(), 3200000);
  const auto path = WriteFile("live_row_stream.arrows", "");
  const auto sql =
    absl::StrCat("SELECT count(*), sum(x), sum(y) FROM read_arrow(",
                 Value{path}.ToSQLString(), ")");
  const std::array expected{Value::BIGINT(200000), Value::HUGEINT(19999900000),
                            Value::HUGEINT(39999800000)};
  std::mt19937_64 rng{11};
  for (const auto threads : {8, 1}) {
    _connection.Query(absl::StrCat("SET SESSION threads = ", threads))
      ->ThrowIfError();
    for (idx_t round = 0; round < 12; ++round) {
      SCOPED_TRACE(absl::StrCat("threads ", threads, " round ", round));
      auto live = std::make_shared<LiveRowStream>(true, 1 + round % 3);
      ASSERT_NO_FATAL_FAILURE(CheckLive(path, live, data,
                                        {.seed = rng(),
                                         .largest = round == 0 ? 0U : 1U << 18,
                                         .delay_frequency = 8,
                                         .delay_us = 2000},
                                        sql, expected));
      if (round == 0) {
        ASSERT_LT(live->Copied(), data.size() / 16);
      }
    }
  }
}

TEST_F(RowStreamTest, CsvReusesTheStreamRegisteredForItsPath) {
  std::string data;
  data.reserve(1000 * 9);
  for (idx_t row = 0; row < 1000; ++row) {
    absl::StrAppend(&data, row, ",", row * 2, "\n");
  }
  const auto path = WriteFile("host_row_stream.csv", "0,0\n");
  Register(path, std::make_shared<tests::PlainRowStream>(std::move(data)));
  const auto read = absl::StrCat("read_csv(", Value{path}.ToSQLString(),
                                 ", auto_detect = false, header = false, "
                                 "columns = {'a': 'BIGINT', 'b': 'BIGINT'}, "
                                 "buffer_size = 1024)");
  ASSERT_NO_FATAL_FAILURE(
    CheckQuery(absl::StrCat("SELECT count(*), sum(a), sum(b) FROM ", read),
               std::array{Value::BIGINT(1000), Value::BIGINT(499500),
                          Value::BIGINT(999000)}));
  CheckQuery(absl::StrCat("SELECT count(*) FROM ", read),
             std::array{Value::BIGINT(1000)});
}

TEST_F(RowStreamTest, HostStreamRowWindowCountsAgainstTheMemoryLimit) {
  std::string data;
  data.reserve(20000000 + 200000 * 8);
  for (idx_t row = 0; row < 200000; ++row) {
    if (row == 1000) {
      data.append(20000000, 'x');
    } else {
      absl::StrAppend(&data, "y", row);
    }
    data += '\n';
  }
  const auto path = WriteFile("host_row_stream_big_row.csv", "y\n");
  Register(path, std::make_shared<tests::PlainRowStream>(std::move(data)));
  const auto sql = absl::StrCat(
    "SELECT max(length(s)) FROM read_csv(", Value{path}.ToSQLString(),
    ", columns = {'s': 'VARCHAR'}, header = false, auto_detect = false, "
    "new_line = '\\n', "
    "max_line_size = 32000000, buffer_size = 32000000)");
  _connection.Query("SET SESSION threads = 1")->ThrowIfError();
  // memory_limit is global. The embedded database may start with a non-default
  // limit, and a failed assertion must leave that limit intact too.
  const auto& config = duckdb::RuntimeConfig::GetConfig(*_connection.context);
  const auto previous = config.options.maximum_memory;
  absl::Cleanup restore = [&] {
    if (config.options.maximum_memory != previous) {
      auto result =
        _connection.Query(absl::StrCat("SET memory_limit = '", previous, "B'"));
      EXPECT_FALSE(result->HasError()) << result->GetError();
    }
  };
  _connection.Query("SET memory_limit = '10MiB'")->ThrowIfError();
  {
    // Only the retained result exposes the error type for the failed scan.
    auto result = _connection.Submit(sql);
    result->Complete();
    ASSERT_TRUE(result->HasError());
    ASSERT_EQ(result->GetErrorType(), duckdb::ExceptionType::OUT_OF_MEMORY)
      << result->GetError();
  }
  _connection.Query("RESET memory_limit")->ThrowIfError();
  CheckQuery(sql, std::array{Value::BIGINT(20000000)});
}

}  // namespace
