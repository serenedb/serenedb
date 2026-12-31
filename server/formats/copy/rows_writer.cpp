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

#include "server/formats/copy/rows_writer.hpp"

#include <span>

#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/formats/copy/file_writer.hpp"
#include "server/formats/encoding/encode.hpp"

namespace duckdb {
namespace {

constexpr size_t FLUSH_BYTES = size_t(1) << 20;
constexpr size_t BUFFER_CHUNK_MIN = size_t(64) << 10;
constexpr size_t BUFFER_CHUNK_MAX = size_t(1) << 20;

class ChunkPayload final : public AsyncWritePayload {
 public:
  explicit ChunkPayload(message::Chunk* chunk) : chunk(chunk) {}
  ~ChunkPayload() final { message::Chunk::Destroy(chunk); }

  data_ptr_t Ptr() final { return chunk->WritableData() + chunk->GetBegin(); }
  idx_t Size() const final { return chunk->Size(); }

 private:
  message::Chunk* chunk;
};

class StringPayload final : public AsyncWritePayload {
 public:
  explicit StringPayload(std::string bytes) : bytes(std::move(bytes)) {}

  data_ptr_t Ptr() final { return data_ptr_cast(bytes.data()); }
  idx_t Size() const final { return bytes.size(); }

 private:
  std::string bytes;
};

struct CopyRowsLocal final : public LocalFunctionData {
  std::unique_ptr<CopyRowsEncoder> encoder;
  message::Buffer buffer{BUFFER_CHUNK_MIN, BUFFER_CHUNK_MAX};
  size_t released = 0;
  idx_t rows = 0;
  std::unique_ptr<PieceCompressor> compressor;
};

struct CopyRowsGlobal final : public CopyFileGlobalState {
  CopyFileWriter& File() final { return *file; }

  std::unique_ptr<CopyFileWriter> file;
  std::optional<TextEncoding> encoding;
  std::atomic<bool> rows{false};
  size_t strip = 0;
  absl::Mutex batch_locals_lock;
  std::vector<std::unique_ptr<CopyRowsLocal>> batch_locals;
  std::unique_ptr<CopyRowsLocal> document;
};

struct CopyRowsBatch final : public PreparedBatchData {
  std::unique_ptr<ColumnDataCollection> document;
  bool rows = false;
  idx_t row_count = 0;
  irs::TrackedVector<std::unique_ptr<AsyncWritePayload>> payloads;
  std::unique_ptr<CompressedPiece> piece;
};

irs::TrackedVector<std::span<const data_t>> Spans(const message::Chain& chain,
                                                  size_t skip) {
  irs::TrackedVector<std::span<const data_t>> spans;
  for (auto* chunk = chain.head; chunk; chunk = chunk->Next()) {
    const auto data = chunk->Data(chunk->GetBegin(), chunk->GetEnd());
    const auto dropped = std::min(skip, data.size());
    skip -= dropped;
    if (data.size() > dropped) {
      spans.push_back(data.subspan(dropped));
    }
  }
  return spans;
}

std::string Join(const std::optional<TextEncoding>& encoding,
                 std::span<const std::span<const data_t>> spans) {
  std::string joined;
  if (!encoding) {
    for (const auto& span : spans) {
      joined.append(const_char_ptr_cast(span.data()), span.size());
    }
    return joined;
  }
  CopyEncoder encoder(*encoding);
  for (const auto& span : spans) {
    encoder.Encode({const_char_ptr_cast(span.data()), span.size()}, joined);
  }
  return joined;
}

void WriteFrame(CopyRowsGlobal& g, message::Buffer& buffer) {
  const auto chain = buffer.ReleaseChain();
  if (chain.bytes == 0) {
    return;
  }
  const auto frame = Join(g.encoding, Spans(chain, 0));
  g.file->WriteFrame(const_data_ptr_cast(frame.data()), frame.size());
}

void Prepare(const CopyRowsGlobal& g,
             std::unique_ptr<PieceCompressor>& compressor, message::Chain chain,
             idx_t rows, size_t strip, CopyRowsBatch& out) {
  out.rows = rows != 0 || chain.bytes != 0;
  if (chain.bytes == 0) {
    return;
  }
  if (g.encoding) {
    auto converted = Join(g.encoding, Spans(chain, strip));
    if (!g.file->Pieced()) {
      out.payloads.push_back(
        std::make_unique<StringPayload>(std::move(converted)));
      return;
    }
    const std::span<const data_t> bytes(const_data_ptr_cast(converted.data()),
                                        converted.size());
    out.piece = g.file->Compress({&bytes, 1}, compressor);
    return;
  }
  if (g.file->Pieced()) {
    out.piece = g.file->Compress(Spans(chain, strip), compressor);
    return;
  }
  auto* chunk = std::exchange(chain.head, nullptr);
  chain.tail = nullptr;
  chain.bytes = 0;
  while (chunk) {
    auto* next = chunk->DetachNext();
    const auto dropped = std::min(strip, chunk->Size());
    chunk->SetBegin(chunk->GetBegin() + dropped);
    strip -= dropped;
    if (chunk->Size() == 0) {
      message::Chunk::Destroy(chunk);
    } else {
      out.payloads.push_back(std::make_unique<ChunkPayload>(chunk));
    }
    chunk = next;
  }
}

void Write(CopyRowsGlobal& g, CopyRowsBatch& prepared) {
  if (!prepared.rows) {
    return;
  }
  if (prepared.piece) {
    g.file->WriteRows(std::move(prepared.piece));
  } else {
    g.file->WriteRows(std::move(prepared.payloads));
  }
  g.rows.store(true, std::memory_order_relaxed);
}

void Flush(CopyRowsGlobal& g, CopyRowsLocal& l) {
  l.released = l.buffer.TotalCommitted();
  CopyRowsBatch prepared;
  Prepare(g, l.compressor, l.buffer.ReleaseChain(), std::exchange(l.rows, 0),
          g.strip, prepared);
  Write(g, prepared);
}

std::unique_ptr<GlobalFunctionData> InitGlobal(ClientContext& context,
                                               FunctionData& bind_data,
                                               const std::string& file_path) {
  auto& bind = downCast<CopyRowsBindData>(bind_data);
  auto g = std::make_unique<CopyRowsGlobal>();
  g->encoding = bind.Encoding();
  const auto separator = bind.RowSeparator();
  const std::span<const data_t> separator_bytes(
    const_data_ptr_cast(separator.data()), separator.size());
  g->file = std::make_unique<CopyFileWriter>(
    context, file_path, bind.Compression(),
    Join(g->encoding, {&separator_bytes, 1}), bind.CompressionLevel());
  g->strip = separator.size();
  message::Buffer header{BUFFER_CHUNK_MIN, BUFFER_CHUNK_MAX};
  bind.WriteHeader(context, header);
  WriteFrame(*g, header);
  bind.WriteHeaderRows(context, header);
  CopyRowsBatch header_rows;
  std::unique_ptr<PieceCompressor> compressor;
  Prepare(*g, compressor, header.ReleaseChain(), 0, 0, header_rows);
  Write(*g, header_rows);
  return std::move(g);
}

std::unique_ptr<LocalFunctionData> InitLocal(ExecutionContext& context,
                                             FunctionData& bind_data) {
  auto l = std::make_unique<CopyRowsLocal>();
  l->encoder =
    downCast<CopyRowsBindData>(bind_data).MakeEncoder(context.client);
  return std::move(l);
}

void Sink(ExecutionContext&, FunctionData&, GlobalFunctionData& gstate,
          LocalFunctionData& lstate, DataChunk& input) {
  auto& l = downCast<CopyRowsLocal>(lstate);
  auto& g = downCast<CopyRowsGlobal>(gstate);
  l.encoder->Encode(input, l.buffer);
  l.rows += input.size();
  g.file->AddRows(input.size());
  if (l.buffer.TotalCommitted() - l.released >= FLUSH_BYTES) {
    Flush(g, l);
  }
}

void Combine(ExecutionContext&, FunctionData&, GlobalFunctionData& gstate,
             LocalFunctionData& lstate) {
  auto& l = downCast<CopyRowsLocal>(lstate);
  l.encoder->Finish(l.buffer);
  Flush(downCast<CopyRowsGlobal>(gstate), l);
}

void Finalize(ClientContext&, FunctionData& bind_data,
              GlobalFunctionData& gstate) {
  auto& g = downCast<CopyRowsGlobal>(gstate);
  if (g.document) {
    g.document->encoder->Finish(g.document->buffer);
    Flush(g, *g.document);
  }
  message::Buffer trailer{BUFFER_CHUNK_MIN, BUFFER_CHUNK_MAX};
  downCast<CopyRowsBindData>(bind_data).WriteTrailer(
    g.rows.load(std::memory_order_relaxed), trailer);
  WriteFrame(g, trailer);
  g.file->Close();
}

std::unique_ptr<CopyRowsLocal> TakeBatchLocal(ClientContext& context,
                                              const CopyRowsBindData& bind,
                                              CopyRowsGlobal& g) {
  {
    absl::MutexLock guard(g.batch_locals_lock);
    if (!g.batch_locals.empty()) {
      auto l = std::move(g.batch_locals.back());
      g.batch_locals.pop_back();
      return l;
    }
  }
  auto l = std::make_unique<CopyRowsLocal>();
  l->encoder = bind.MakeEncoder(context);
  return l;
}

std::unique_ptr<PreparedBatchData> PrepareBatch(
  ClientContext& context, FunctionData& bind_data, GlobalFunctionData& gstate,
  std::unique_ptr<ColumnDataCollection> collection) {
  auto& g = downCast<CopyRowsGlobal>(gstate);
  auto& bind = downCast<CopyRowsBindData>(bind_data);
  if (bind.WholeDocument()) {
    auto batch = std::make_unique<CopyRowsBatch>();
    batch->document = std::move(collection);
    return std::move(batch);
  }
  auto l = TakeBatchLocal(context, bind, g);
  for (auto& chunk : collection->Chunks()) {
    l->encoder->Encode(chunk, l->buffer);
  }
  l->encoder->Finish(l->buffer);
  auto batch = std::make_unique<CopyRowsBatch>();
  batch->row_count = collection->Count();
  Prepare(g, l->compressor, l->buffer.ReleaseChain(), collection->Count(),
          g.strip, *batch);
  absl::MutexLock guard(g.batch_locals_lock);
  g.batch_locals.push_back(std::move(l));
  return std::move(batch);
}

void FlushBatch(ClientContext& context, FunctionData& bind_data,
                GlobalFunctionData& gstate, PreparedBatchData& batch_p) {
  auto& g = downCast<CopyRowsGlobal>(gstate);
  auto& batch = downCast<CopyRowsBatch>(batch_p);
  if (!batch.document) {
    g.file->AddRows(batch.row_count);
    Write(g, batch);
    return;
  }
  if (!g.document) {
    g.document = std::make_unique<CopyRowsLocal>();
    g.document->encoder =
      downCast<CopyRowsBindData>(bind_data).MakeEncoder(context);
  }
  for (auto& chunk : batch.document->Chunks()) {
    g.document->encoder->Encode(chunk, g.document->buffer);
  }
  g.document->rows += batch.document->Count();
  g.file->AddRows(batch.document->Count());
}

optional_idx DesiredBatchSize(ClientContext&, FunctionData& bind_data) {
  return downCast<CopyRowsBindData>(bind_data).DesiredBatchSize();
}

}  // namespace

void SetCopyRowsCallbacks(CopyFunction& function) {
  function.copy_to_initialize_global = InitGlobal;
  function.copy_to_initialize_local = InitLocal;
  function.copy_to_sink = Sink;
  function.copy_to_combine = Combine;
  function.copy_to_finalize = Finalize;
  function.execution_mode = CopyFunction::ParallelUnlessOrdered;
  function.prepare_batch = PrepareBatch;
  function.flush_batch = FlushBatch;
  function.desired_batch_size = DesiredBatchSize;
  function.batch_content = CopyBatchContent::ROWS;
  SetCopyFileCallbacks(function);
  function.parallel_sink = true;
}

}  // namespace duckdb
