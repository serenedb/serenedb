////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/arrow/ipc/base_stream_reader.hpp"

namespace duckdb::ext_arrow {

struct IPCBuffer {
  idx_t pos = 0;
  data_ptr_t ptr = nullptr;
  int64_t size = 0;
};

//! Buffer Stream
class IPCBufferStreamReader final : public IPCStreamReader {
 public:
  IPCBufferStreamReader(irs::TrackedVector<ArrowIPCBuffer> buffers,
                        Allocator& allocator)
    : IPCStreamReader(allocator), buffers(std::move(buffers)) {}

  ArrowIpcMessageType ReadNextMessage() override;

 private:
  data_ptr_t ReadData(data_ptr_t ptr, idx_t size) override;
  bool DecodeHeader(idx_t message_header_size) override;
  void DecodeBody() override;
  ArrowIpcBody GetBody() override;
  bool initialized = false;
  irs::TrackedVector<ArrowIPCBuffer> buffers;
  idx_t cur_idx = 0;
  IPCBuffer header;
  IPCBuffer body;
  IPCBuffer cur_buffer;
};

}  // namespace duckdb::ext_arrow
