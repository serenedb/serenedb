////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <functional>

#include "iresearch/arrow/ipc/stream_reader/base_stream_reader.hpp"
#include "iresearch/common/error_data.hpp"

namespace duckdb {
namespace ext_arrow {

//! Exposes an IPC reader as an Arrow C stream
class IpcArrayStream {
 public:
  explicit IpcArrayStream(std::unique_ptr<IPCStreamReader> reader);
  //! Streams from a reader that the caller keeps alive for longer than the
  //! stream; next, if given, makes the batches instead of the reader
  explicit IpcArrayStream(IPCStreamReader& borrowed_reader,
                          std::function<void(ArrowArray*)> next = nullptr);

  void ToArrayStream(ArrowArrayStream* stream);

 private:
  template<typename Func>
  int Wrap(Func&& func) {
    try {
      func();
      return 0;
    } catch (std::exception& e) {
      last_msg = ErrorData(e).RawMessage();
      return EIO;
    }
  }

  std::unique_ptr<IPCStreamReader> owned_reader;
  IPCStreamReader* reader;
  std::function<void(ArrowArray*)> next;
  std::string last_msg;
};

}  // namespace ext_arrow
}  // namespace duckdb
