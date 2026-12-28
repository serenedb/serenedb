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

#pragma once

#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/log/logging.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/data_chunk.hpp"

namespace duckdb {

enum class LogTable : uint8_t {
  Entries,
  Contexts,
  All,
};

struct LogColumn {
  std::string_view name;
  LogicalTypeId type;
};

std::span<const LogColumn> LogColumns(LogTable table);

struct LogEntry {
  timestamp_t timestamp;
  LogLevel level;
  bool first_of_origin;
  std::string_view type;
  std::string_view message;
  const LogOrigin& origin;
};

struct LogStorageOptions {
  std::optional<std::string> path;
  std::optional<bool> normalize;
  std::optional<char> delim;
  std::optional<bool> only_flush_on_full_buffer;
  std::optional<uint64_t> buffer_size;

  bool operator==(const LogStorageOptions&) const = default;
};

void SetLogStorageOption(LogStorageOptions& options, std::string_view storage,
                         std::string_view name, const Value& value);
LogStorageOptions Merged(LogStorageOptions options,
                         const LogStorageOptions& change);

class LogStorage {
 public:
  virtual ~LogStorage() = default;

  virtual void Write(const LogEntry& entry) = 0;
  virtual bool IsFull() const noexcept { return false; }
  virtual void Flush() {}
  virtual void Truncate() {}
};

std::shared_ptr<LogStorage> MakeLogStorage(std::string_view name,
                                           const LogStorageOptions& options);

class MemoryLogStorage final : public LogStorage {
 public:
  explicit MemoryLogStorage(const LogStorageOptions& options);

  void Write(const LogEntry& entry) final;
  bool IsFull() const noexcept final {
    return _entries.written - _entries.flushed >= _limit;
  }
  void Flush() final;
  void Truncate() final;

  idx_t Rows(LogTable table) const noexcept { return Of(table).flushed; }
  void Read(LogTable table, idx_t& next, idx_t end, DataChunk& output) const;

 private:
  struct Written {
    DataChunk& NextRow(LogTable table);

    std::deque<DataChunk> chunks;
    idx_t written = 0;
    idx_t flushed = 0;
  };

  const Written& Of(LogTable table) const noexcept {
    return table == LogTable::Contexts ? _contexts : _entries;
  }

  const uint64_t _limit;
  Written _contexts;
  Written _entries;
};

struct LogScan {
  LogTable table;
  std::shared_ptr<const MemoryLogStorage> log;
  idx_t next = 0;
  idx_t rows = 0;
};

struct LogFile {
  std::string path;
  char delimiter;
  LogTable table;
};

class CsvLogStorage final : public LogStorage {
 public:
  CsvLogStorage(const LogStorageOptions& options, bool to_file);

  void Write(const LogEntry& entry) final;
  bool IsFull() const noexcept final { return _rows >= _limit; }
  void Flush() final;
  void Truncate() final;

  std::optional<LogFile> FileOf(LogTable table) const;

 private:
  struct Output {
    LogTable table;
    std::string path;
    std::unique_ptr<FileHandle> file;
    std::string text;
  };

  void Open(Output& output, std::string path) const;
  void WriteHeader(Output& output) const;

  const char _delimiter;
  bool _split = false;
  const uint64_t _limit;
  uint64_t _rows = 0;
  const ByteSet _specials;
  Output _contexts{.table = LogTable::Contexts};
  Output _entries{.table = LogTable::All};
};

}  // namespace duckdb
