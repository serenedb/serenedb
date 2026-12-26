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

#include "iresearch/arrow/ipc/stream_reader/base_stream_reader.hpp"

namespace duckdb {
namespace ext_arrow {

struct IPCBuffer {
  idx_t pos = 0;
  data_ptr_t ptr = nullptr;
  int64_t size = 0;
};

//! Buffer Stream
class IPCBufferStreamReader final : public IPCStreamReader {
 public:
  IPCBufferStreamReader(std::vector<ArrowIPCBuffer> buffers,
                        Allocator& allocator);

  ArrowIpcMessageType ReadNextMessage() override;

 private:
  data_ptr_t ReadData(data_ptr_t ptr, idx_t size) override;
  bool DecodeHeader(idx_t message_header_size) override;
  void DecodeBody() override;
  ArrowIpcBody GetBody() override;
  std::vector<ArrowIPCBuffer> buffers;
  idx_t cur_idx = 0;
  IPCBuffer header;
  IPCBuffer body;
  IPCBuffer cur_buffer;
  bool initialized = false;
};

}  // namespace ext_arrow
}  // namespace duckdb
