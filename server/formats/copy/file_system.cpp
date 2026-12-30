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

#include "server/formats/copy/file_system.hpp"

#include <algorithm>
#include <cstdint>

#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/copy/in_batches.hpp"
#include "server/formats/copy/in_stream.hpp"
#include "server/formats/rows/stream.hpp"
#include "server/network/send_gate.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

ConnectionContext& GetConnection(duckdb::FileOpener* opener,
                                 std::string_view path) {
  auto client_context = duckdb::FileOpener::TryGetClientContext(opener);
  if (!client_context) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("COPY ", path,
              " is only valid on a server-side PostgreSQL wire connection"));
  }
  return ConnectionContext::Get(*client_context);
}

}  // namespace

struct CopyInFileHandle final : public duckdb::FileHandle {
  CopyInFileHandle(duckdb::FileSystem& fs, ConnectionContext& state,
                   irs::pg::CopyInBatches& batches,
                   std::shared_ptr<duckdb::RowSource> stream)
    : duckdb::FileHandle(
        fs, std::string{kDevStdin},
        duckdb::FileOpenFlags(duckdb::FileOpenFlags::FILE_FLAGS_READ)),
      _owned{!stream},
      _reopened{state.copy_stdin_open_count.fetch_add(
                  1, std::memory_order_relaxed) != 0},
      _stream{_owned ? std::make_shared<irs::pg::CopyInStream>(
                         batches, batches.Capacity())
                     : std::move(stream)} {}

  ~CopyInFileHandle() final = default;
  void Close() final {}

  int64_t DoRead(void* buf, int64_t nr_bytes) {
    if (_owned && _reopened) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "COPY FROM STDIN: unexpected re-open of a non-seekable stream"));
    }
    const auto read = _stream->Read(
      static_cast<char*>(buf), static_cast<duckdb::idx_t>(nr_bytes), _position);
    _position += read;
    if (_owned) {
      _stream->Release(_position);
    }
    return static_cast<int64_t>(read);
  }

 private:
  const bool _owned;
  const bool _reopened;
  std::shared_ptr<duckdb::RowSource> _stream;
  duckdb::idx_t _position = 0;
};

struct CopyOutFileHandle final : public duckdb::FileHandle {
  CopyOutFileHandle(duckdb::FileSystem& fs, CopyOutput& output,
                    network::SendGate& gate)
    : duckdb::FileHandle(
        fs, std::string{kDevStdout},
        duckdb::FileOpenFlags(duckdb::FileOpenFlags::FILE_FLAGS_WRITE)),
      _output{output},
      _gate{gate} {}

  void Close() final {}

  void DoWrite(const void* buf, int64_t nr_bytes) {
    const auto size = static_cast<size_t>(nr_bytes);
    _largest_write = std::max(_largest_write, size);
    _gate.Wrote(_output.Write({static_cast<const char*>(buf), size}),
                _largest_write);
  }

 private:
  CopyOutput& _output;
  network::SendGate& _gate;
  size_t _largest_write = 0;
};

bool SereneDBCopyFileSystem::CanHandleFile(const std::string& fpath) {
  return fpath == kDevStdin || fpath == kDevStdout;
}

bool SereneDBCopyFileSystem::IsPipe(
  const std::string& filename,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  return filename == kDevStdin || filename == kDevStdout;
}

std::unique_ptr<duckdb::FileHandle> SereneDBCopyFileSystem::OpenFile(
  const std::string& path, duckdb::FileOpenFlags flags,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  if (path == kDevStdin) {
    auto& connection = GetConnection(opener.get(), path);
    auto* batches = connection.GetSideChannel<irs::pg::CopyInBatches>();
    if (!batches) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("COPY ", path,
                " requires a PG wire connection (transport not attached)"));
    }
    return std::make_unique<CopyInFileHandle>(
      *this, connection, *batches,
      duckdb::FindRowStream(
        *duckdb::FileOpener::TryGetClientContext(opener.get()), path));
  }
  if (path == kDevStdout) {
    auto& connection = GetConnection(opener.get(), path);
    auto* output = connection.GetSideChannel<CopyOutput>();
    auto* gate = connection.GetSendGate();
    if (output && gate) {
      return std::make_unique<CopyOutFileHandle>(*this, *output, *gate);
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("COPY ", path,
              " requires a PG wire connection (transport not attached)"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("SereneDBCopyFileSystem cannot open path '", path, "'"));
}

int64_t SereneDBCopyFileSystem::Read(duckdb::FileHandle& handle, void* buffer,
                                     int64_t nr_bytes) {
  return irs::utils::downCast<CopyInFileHandle>(handle).DoRead(buffer,
                                                               nr_bytes);
}

void SereneDBCopyFileSystem::Read(duckdb::FileHandle& handle, void* buffer,
                                  int64_t nr_bytes, duckdb::idx_t location) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Positional read not supported for COPY FROM STDIN"));
}

int64_t SereneDBCopyFileSystem::Write(duckdb::FileHandle& handle, void* buffer,
                                      int64_t nr_bytes) {
  irs::utils::downCast<CopyOutFileHandle>(handle).DoWrite(buffer, nr_bytes);
  return nr_bytes;
}

void SereneDBCopyFileSystem::Write(duckdb::FileHandle& handle, void* buffer,
                                   int64_t nr_bytes, duckdb::idx_t location) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Positional write not supported for COPY TO STDOUT"));
}

duckdb::FileExistence SereneDBCopyFileSystem::TryFileExists(
  const std::string& filename, duckdb::optional_ptr<duckdb::FileOpener> opener,
  duckdb::optional_ptr<duckdb::ErrorData> error) {
  return filename == kDevStdin || filename == kDevStdout
           ? duckdb::FileExistence::EXISTS
           : duckdb::FileExistence::MISSING;
}

irs::TrackedVector<duckdb::OpenFileInfo> SereneDBCopyFileSystem::Glob(
  const std::string& path, duckdb::FileOpener* opener) {
  if (path == kDevStdin) {
    return {{std::string{kDevStdin}}};
  }
  if (path == kDevStdout) {
    return {{std::string{kDevStdout}}};
  }
  return {};
}

int64_t SereneDBCopyFileSystem::GetFileSize(duckdb::FileHandle& handle) {
  // Mirror PipeFileSystem: a non-seekable stream reports 0, not -1 -- size is
  // read as unsigned idx_t downstream, where -1 becomes idx_t(-1) and blows up
  // MaxThreads (file_size/bytes_per_thread) into a huge over-spawn.
  return 0;
}

void SereneDBCopyFileSystem::Seek(duckdb::FileHandle& handle,
                                  duckdb::idx_t location) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Seek not supported for COPY STDIN/STDOUT"));
}

void SereneDBCopyFileSystem::Reset(duckdb::FileHandle& handle) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Reset not supported for COPY STDIN/STDOUT"));
}

duckdb::idx_t SereneDBCopyFileSystem::SeekPosition(duckdb::FileHandle& handle) {
  return 0;
}

duckdb::FileType SereneDBCopyFileSystem::GetFileType(
  duckdb::FileHandle& handle) {
  return duckdb::FileType::FILE_TYPE_FIFO;
}

}  // namespace sdb::connector
