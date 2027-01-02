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

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/network/pg/conninfo.hpp"
#include "server/network/pg/frame_reader.hpp"
#include "server/network/pg/handshake.hpp"
#include "server/network/stream.hpp"

namespace irs::pg {

struct Field {
  std::string name;
  uint32_t table = 0;
  int16_t column = 0;
  uint32_t type = 0;
  int16_t size = 0;
  int32_t modifier = -1;
  int16_t format = 0;
};

class Result {
 public:
  size_t Rows() const noexcept { return _rows; }
  size_t Columns() const noexcept { return _fields.size(); }
  const Field& GetField(size_t column) const noexcept {
    return _fields[column];
  }
  std::span<const Field> Fields() const noexcept { return _fields; }
  std::span<const uint32_t> ParameterTypes() const noexcept {
    return _parameter_types;
  }
  bool HasRows() const noexcept { return _described; }
  bool IsNull(size_t row, size_t column) const noexcept {
    return _cells[row * _fields.size() + column].size < 0;
  }
  std::string_view Value(size_t row, size_t column) const noexcept {
    const auto& cell = _cells[row * _fields.size() + column];
    return cell.size < 0
             ? std::string_view{}
             : std::string_view{_data}.substr(_row_starts[row] + cell.offset,
                                              static_cast<size_t>(cell.size));
  }
  std::string_view RowData() const noexcept { return _data; }
  std::string_view CommandTag() const noexcept { return _tag; }
  int64_t AffectedRows() const noexcept;

  void Clear() noexcept;

 private:
  friend class Connection;

  struct Cell {
    uint32_t offset;
    int32_t size;
  };

  bool AddRow(std::string_view payload);
  bool Describe(std::string_view payload);
  void ClearRows() noexcept;

  std::vector<Field> _fields;
  std::vector<uint32_t> _parameter_types;
  std::vector<uint64_t> _row_starts;
  std::vector<Cell> _cells;
  std::string _data;
  std::string _tag;
  size_t _rows = 0;
  bool _described = false;
};

struct Parameters {
  std::span<const uint32_t> types;
  std::span<const std::string_view> values;
  std::span<const int16_t> formats;
};

struct CopyCheck {
  std::string_view before;
  std::string_view select;
  Result* described = nullptr;
};

enum class CopyStatus : uint8_t {
  Data,
  Done,
  Failed,
  Pending,
};

using Deadline = std::chrono::steady_clock::time_point;
inline constexpr Deadline kNoWait = Deadline::min();
inline constexpr Deadline kForever = Deadline::max();

class Connection final : public duckdb::InterruptListener {
 public:
  Connection();
  ~Connection();

  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;

  bool Connect(const ConnInfo& conninfo, const StartupOptions& options);
  bool Reset();
  void Close() noexcept;
  bool IsOpen() const noexcept { return _stream.IsOpen() && !_broken; }
  void Interrupt() noexcept;
  void Interrupted() noexcept final { Interrupt(); }
  void Wake() noexcept { _stream.Wake(); }
  void WatchInterrupts(const duckdb::ClientContext* context) noexcept {
    _watched = context;
  }
  void SetDeadline(Deadline until) noexcept {
    _stream.SetTimeouts(network::Clock::duration::max(), until);
  }
  bool Cancel();
  bool Alive();
  bool InCopy() const noexcept { return _copy != 0; }

  const SqlErrorData& Error() const noexcept { return _error; }
  const std::string& ErrorText() const noexcept { return _text; }

  char TransactionStatus() const noexcept { return _transaction; }
  std::string_view Parameter(std::string_view name) const noexcept {
    return FindParameter(_parameters, name);
  }
  int ServerVersion() const noexcept { return _server_version; }
  const std::string& PeerAddress() const noexcept { return _address; }
  const ConnHost& Host() const noexcept { return _host; }

  bool Execute(std::string_view sql, Result* result);
  bool Execute(std::string_view sql, std::vector<Result>& results);
  bool Execute(std::string_view sql, const Parameters& parameters,
               int16_t result_format, Result& result);
  bool Describe(std::string_view sql, Result& result);

  bool StartCopyOut(std::string_view sql, const CopyCheck& check = {});
  bool StartCopyBoth(std::string_view sql);
  CopyStatus NextCopyData(std::string_view& data, Deadline until);
  CopyStatus NextCopyPiece(std::string_view& piece, Deadline until,
                           size_t rows = 1);
  size_t TakeCopyRows(absl::FunctionRef<bool(std::string_view)> row);
  bool InPlace() const noexcept { return _borrowed != 0; }
  void RetainConsumed(duckdb::message::Chain* sink) noexcept {
    _in.RetainConsumed(sink);
  }
  void UsePool(duckdb::message::ChunkPool* pool) noexcept { _in.UsePool(pool); }

  bool StartCopyIn(std::string_view sql, const CopyCheck& check = {});
  bool PutCopyData(std::string_view data);
  duckdb::message::Buffer& SendBuffer() noexcept { return _out; }
  bool FlushBacklog();
  bool EndCopyIn(Result* result);
  bool Flush();

 private:
  Outcome Attempt(const ConnInfo& conninfo, const ConnHost& host,
                  Encryption encryption);
  Outcome Reach(const ConnInfo& conninfo, const ConnHost& host,
                Deadline deadline, bool& plain);
  bool Open(const ConnHost& host);
  bool NegotiateTls(const ConnInfo& conninfo, const ConnHost& host,
                    bool& plain);
  Outcome RunHandshake(const ConnInfo& conninfo, const ConnHost& host,
                       bool tls);
  Outcome CheckSession(const ConnInfo& conninfo, const ConnHost& host);
  void Configure(const ConnInfo& conninfo);
  bool Begin();
  bool StartCopy(std::string_view sql, char expected,
                 const CopyCheck& check = {});
  template<typename Wait>
  network::Stream::Status Watch(Deadline until, Wait&& wait);
  bool Send();
  bool TakeFrame(char& type, std::string_view& payload);
  bool Fill();
  CopyStatus FillUntil(Deadline until, size_t rows = 1);
  bool ReadFrame(char& type, std::string_view& payload);
  std::optional<CopyStatus> CopyMessage(char type, std::string_view payload);
  void Release() noexcept {
    if (_borrowed != 0) {
      _in.Consume(std::exchange(_borrowed, 0));
    }
  }
  bool Collect(std::string_view query, Result* result,
               std::vector<Result>* results, char* copy);
  bool Lost(bool sending);
  void ConnectFailed(std::string_view identity, std::string_view message,
                     int errcode);
  void ServerError(std::string_view body, std::string_view query);
  void ClientError(int errcode, std::string_view message);
  void ResetError() noexcept;

  network::Stream _stream;
  duckdb::message::Buffer _out{1 << 10, 1 << 20};
  size_t _flushed = 0;
  int _server_version = 0;
  char _transaction = 0;
  char _copy = 0;
  bool _broken = false;
  std::atomic<bool> _interrupted = false;
  duckdb::message::Buffer _in{1 << 16, 1 << 20};
  FrameReader _frames{_in};
  size_t _borrowed = 0;
  uint64_t _copy_left = 0;
  std::optional<ConnInfo> _conninfo;
  StartupOptions _options;
  std::vector<ServerParameter> _parameters;
  std::string _backend_key;
  ConnHost _host;
  std::string _address;
  std::string _query;
  const duckdb::ClientContext* _watched = nullptr;
  Deadline _connect_until = kForever;
  Deadline _give_up = kForever;
  SqlErrorData _error;
  std::string _text;
  absl::Mutex _socket_mutex;
  int _socket ABSL_GUARDED_BY(_socket_mutex) = -1;
};

}  // namespace irs::pg
