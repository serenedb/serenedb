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

#include "server/session/result/format.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/session/result/buffered_data.hpp"
#include "server/session/result/retained_result_collection.hpp"

namespace duckdb {

ResultFormatGlobalState::~ResultFormatGlobalState() = default;

ResultFormatLocalState::~ResultFormatLocalState() = default;

ResultFormat::~ResultFormat() = default;

bool ResultFormat::NameEquals(const char* name) const {
  return std::string_view{Name()} == name;
}

//===--------------------------------------------------------------------===//
// ChunkFormat
//===--------------------------------------------------------------------===//
class ChunkFormatLocalState : public ResultFormatLocalState {
 public:
  std::unique_ptr<ChunkUnit> unit;
};

ChunkFormat::ChunkFormat(QueryResultMemoryType memory_type_p)
  : memory_type(memory_type_p) {}

const std::shared_ptr<ResultFormat>& ChunkFormat::InMemory() {
  static const std::shared_ptr<ResultFormat> format =
    std::make_shared<ChunkFormat>(QueryResultMemoryType::IN_MEMORY);
  return format;
}

const std::shared_ptr<ResultFormat>& ChunkFormat::BufferManaged() {
  static const std::shared_ptr<ResultFormat> format =
    std::make_shared<ChunkFormat>(QueryResultMemoryType::BUFFER_MANAGED);
  return format;
}

QueryResultMemoryType ChunkFormat::MemoryType() const { return memory_type; }

const char* ChunkFormat::Name() const { return NAME; }

std::unique_ptr<ResultFormatGlobalState> ChunkFormat::InitGlobal(
  const ResultFormatContext& context) {
  return std::make_unique<ResultFormatGlobalState>();
}

std::unique_ptr<ResultFormatLocalState> ChunkFormat::InitLocal(
  ResultFormatGlobalState& gstate) {
  return std::make_unique<ChunkFormatLocalState>();
}

void ChunkFormat::AppendToUnit(ResultFormatGlobalState& gstate,
                               ResultFormatLocalState& lstate_p,
                               DataChunk& chunk) {
  auto& lstate = downCast<ChunkFormatLocalState>(lstate_p);
  D_ASSERT(!lstate.unit);
  // Copied outside the buffer's lock, so parallel producers copy concurrently
  lstate.unit =
    std::make_unique<ChunkUnit>(BufferedData::CopyForBuffering(chunk));
}

bool ChunkFormat::IsUnitFinished(ResultFormatLocalState& lstate_p) {
  auto& lstate = downCast<ChunkFormatLocalState>(lstate_p);
  return lstate.unit != nullptr;
}

std::unique_ptr<ResultUnit> ChunkFormat::FinishUnit(
  ResultFormatGlobalState& gstate, ResultFormatLocalState& lstate_p) {
  auto& lstate = downCast<ChunkFormatLocalState>(lstate_p);
  return std::move(lstate.unit);
}

std::unique_ptr<RetainedResultCollection> ChunkFormat::CreateCollection(
  ClientContext& context, ResultFormatGlobalState& gstate,
  const ResultFormatContext& format_context) {
  bool batch_ordered =
    format_context.ordering == ResultOrdering::BATCH_INDEX_ORDERED;
  return std::make_unique<ChunkRetainedCollection>(
    context, format_context.types, memory_type, batch_ordered);
}

std::unique_ptr<DataChunk> ChunkFormat::UnpackUnit(
  std::unique_ptr<ResultUnit> unit) {
  if (!unit) {
    return nullptr;
  }
  auto& chunk_unit = downCast<ChunkUnit>(*unit);
  for (idx_t i = 0; i < chunk_unit.chunk->ColumnCount(); i++) {
    // CopyForBuffering copies into a freshly initialized chunk, so every column
    // is already flat
    D_ASSERT(chunk_unit.chunk->data[i].GetVectorType() ==
             VectorType::FLAT_VECTOR);
  }
  return std::move(chunk_unit.chunk);
}

}  // namespace duckdb
