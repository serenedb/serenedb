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

#include "server/formats/arrow/scanner/file_scan.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/parallel/async_task.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/formats/arrow/ipc/file_stream_reader.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {
namespace ext_arrow {
namespace {

//! Claims below this many body bytes would spend more on setup than on decoding
constexpr idx_t kMinClaimBodyBytes = 1024 * 1024;
//! A remote claim is fetched with few requests, so it holds more to keep them
//! large
constexpr idx_t kRemoteMinClaimBodyBytes = 16 * 1024 * 1024;

//! Names children as DuckDB names columns, which the multi file reader maps by
//! name
void DeduplicateChildNames(ArrowSchema& schema) {
  std::vector<std::string> names;
  names.reserve(schema.n_children);
  for (int64_t i = 0; i < schema.n_children; i++) {
    const auto name = schema.children[i]->name;
    names.push_back(name && name[0] ? name : absl::StrCat("v", i));
  }
  QueryResult::DeduplicateColumns(names);
  for (int64_t i = 0; i < schema.n_children; i++) {
    auto& child = *schema.children[i];
    if (!child.name || names[i] != child.name) {
      ArrowSchemaSetName(child, names[i]);
    }
    DeduplicateChildNames(child);
  }
  if (schema.dictionary) {
    DeduplicateChildNames(*schema.dictionary);
  }
}

std::pair<idx_t, idx_t> PartRows(idx_t length, idx_t part, idx_t parts) {
  const auto rows =
    AlignValue<idx_t, STANDARD_VECTOR_SIZE>((length + parts - 1) / parts);
  const auto begin = std::min<idx_t>(rows * part, length);
  return {begin, std::min<idx_t>(begin + rows, length)};
}

struct BatchSlice {
  std::shared_ptr<ArrowArrayWrapper> batch;
  std::vector<ArrowArray> children;
  std::vector<ArrowArray*> child_pointers;
};

void ReleaseSliceChild(ArrowArray* array) { array->release = nullptr; }

void ReleaseSlice(ArrowArray* array) {
  delete static_cast<BatchSlice*>(array->private_data);
  array->release = nullptr;
}

void SliceBatch(std::shared_ptr<ArrowArrayWrapper> batch, idx_t begin,
                idx_t end, ArrowArray& out) {
  const auto& source = batch->arrow_array;
  auto slice = std::make_unique<BatchSlice>();
  slice->children.resize(static_cast<idx_t>(source.n_children));
  irs::containers::ReserveMore(slice->child_pointers, slice->children.size());
  for (idx_t i = 0; i < slice->children.size(); i++) {
    auto& child = slice->children[i];
    child = *source.children[i];
    child.offset += source.offset + static_cast<int64_t>(begin);
    child.length = static_cast<int64_t>(end - begin);
    if (child.null_count != 0) {
      child.null_count = -1;
    }
    child.release = ReleaseSliceChild;
    slice->child_pointers.push_back(&child);
  }
  out = source;
  out.length = static_cast<int64_t>(end - begin);
  out.offset = 0;
  out.null_count = 0;
  out.children = slice->child_pointers.data();
  out.release = ReleaseSlice;
  slice->batch = std::move(batch);
  out.private_data = slice.release();
}

}  // namespace

ArrowFile::ArrowFile(ClientContext& context, const OpenFileInfo& file)
  : path(file.path) {
  factory = std::make_shared<FileIPCStreamFactory>(context, file);

  factory->InitReader();
  auto& reader = static_cast<IPCFileStreamReader&>(*factory->reader);
  // A remote footer carries the schema, so reading it first skips the start of
  // the file
  const bool has_footer = reader.TryReadFooter();
  factory->GetFileSchema(schema_root);
  DeduplicateChildNames(schema_root.arrow_schema);
  ArrowTableFunction::PopulateArrowTableSchema(context, arrow_table,
                                               schema_root.arrow_schema);
  names = arrow_table.GetNames();
  types = arrow_table.GetTypes();
  if (types.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Provided table/dataframe must have at least one column"));
  }

  // Scans move this reader away, so progress and estimates keep their own
  // copies
  file_size = reader.FileSize();
  reader.TrackProgress(progress_offset);
  count_without_bodies = reader.CanCountWithoutBodies();
  factory->rows = reader.MapFile(context);
  if (has_footer || reader.TryIndexStream()) {
    PlanClaims(
      reader, reader.IsRemote() ? kRemoteMinClaimBodyBytes : kMinClaimBodyBytes,
      TaskScheduler::QueryThreads(context));
    dictionary_blocks = reader.DictionaryBlocks();
    block_lengths = reader.RecordBatchLengths();
    indexed_stream = !has_footer;
    const auto window =
      has_footer ? reader.FooterWindow() : reader.SchemaWindow();
    footer_window = factory->allocator.Allocate(window.size);
    std::memcpy(footer_window.get(), window.data, window.size);
  } else {
    factory->rows = nullptr;
    reader.DropMapping();
    if (reader.ClaimsStream()) {
      stream_claims = true;
      stream_threads = TaskScheduler::QueryThreads(context);
      indexed_stream = true;
      const auto window = reader.MessageWindow();
      footer_window = factory->allocator.Allocate(window.size);
      std::memcpy(footer_window.get(), window.data, window.size);
    }
  }
}

void ArrowFile::LoadIndex(IPCFileStreamReader& reader) {
  const IpcBytes window(footer_window.get(), footer_window.GetSize());
  if (indexed_stream) {
    reader.LoadSchemaMessage(window);
  } else {
    reader.LoadFooter(window);
  }
}

void ArrowFile::PlanClaims(IPCFileStreamReader& reader, idx_t min_claim_bytes,
                           idx_t threads) {
  const auto& file_blocks = reader.RecordBatchBlocks();
  idx_t begin = 0;
  idx_t body_bytes = 0;
  for (idx_t i = 0; i < file_blocks.size(); i++) {
    const auto block_bytes = static_cast<idx_t>(file_blocks[i].body_length);
    if (block_bytes >= 2 * min_claim_bytes && begin < i) {
      claims.push_back(BlockRange{begin, i});
      begin = i;
      body_bytes = 0;
    }
    body_bytes += block_bytes;
    if (body_bytes >= min_claim_bytes) {
      claims.push_back(BlockRange{begin, i + 1});
      begin = i + 1;
      body_bytes = 0;
    }
  }
  if (begin < file_blocks.size()) {
    claims.push_back(BlockRange{begin, file_blocks.size()});
  }
  // Even one claim reads its blocks with few large reads instead of following
  // the stream
  blocks = file_blocks;
  if (!factory->rows || claims.empty() || claims.size() >= threads) {
    return;
  }
  const auto parts_per_claim = threads / claims.size();
  std::vector<BlockRange> split;
  for (auto& claim : claims) {
    const auto parts = std::min<idx_t>(
      parts_per_claim,
      static_cast<idx_t>(blocks[claim.begin].body_length) / min_claim_bytes);
    if (claim.end != claim.begin + 1 || parts < 2 ||
        !reader.PlainRecordBatch(blocks[claim.begin])) {
      split.push_back(std::move(claim));
      continue;
    }
    auto shared = std::make_shared<SharedBatch>();
    irs::containers::ReserveMore(split, parts);
    for (idx_t part = 0; part < parts; part++) {
      split.push_back(BlockRange{claim.begin, claim.end, part, parts, shared});
    }
  }
  claims = std::move(split);
}

void ArrowFile::ReadBatchPart(ArrowFileLocalState& lstate, ArrowArray& out) {
  const auto& claim = claims[lstate.claim_index];
  auto& shared = *claim.shared;
  std::shared_ptr<ArrowArrayWrapper> batch;
  {
    absl::MutexLock guard(shared.lock);
    if (!shared.batch) {
      auto decoded = std::make_shared<ArrowArrayWrapper>();
      if (!lstate.block_reader->GetNextBatch(&decoded->arrow_array)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Arrow IPC file \"", GetFileName(),
                  "\" ended before a record batch its footer names"));
      }
      shared.batch = std::move(decoded);
    }
    batch = shared.batch;
    if (++shared.taken == claim.parts) {
      shared.batch.reset();
    }
  }
  const auto rows = PartRows(static_cast<idx_t>(batch->arrow_array.length),
                             claim.part, claim.parts);
  ArrowArrayWrapper slice;
  SliceBatch(std::move(batch), rows.first, rows.second, *slice.get());
  // The batch was decoded with minimal validation, each part checks its own
  // rows in parallel
  lstate.block_reader->ValidateBatch(*slice.get());
  slice.MoveTo(out);
}

idx_t ArrowFile::ClaimCount() const {
  if (stream_claims) {
    return stream_threads;
  }
  return std::max<idx_t>(claims.size(), 1);
}

bool ArrowFile::HasFooter() const { return !claims.empty(); }

void ArrowFile::InitializeScan(const TableFunctionInitInput& input) {
  column_indexes = input.column_indexes;
  filters = input.filters;
  auto& file_input = TableFunctionFileInitInput::Get(input);
  expression_map = file_input.expression_map;
  file_row_number = optional_idx();
  for (idx_t i = 0; i < input.column_ids.size(); i++) {
    if (file_input.VirtualColumn(input.column_ids[i]) ==
        MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
      file_row_number = i;
    }
  }
}

bool ArrowFile::Claim(ArrowFileLocalState& lstate) {
  lstate.prepared = false;
  if (StreamClaims()) {
    absl::MutexLock guard(claim_lock);
    auto& reader = static_cast<IPCFileStreamReader&>(*factory->reader);
    if (stream_done) {
      return false;
    }
    bool read = false;
    try {
      read = reader.ReadMessages(kMinClaimBodyBytes, lstate.stream_messages);
    } catch (...) {
      stream_done = true;
      throw;
    }
    if (!read) {
      stream_done = true;
      return false;
    }
    lstate.claim_index = next_claim++;
    return true;
  }
  if (!claims.empty()) {
    const auto claim = next_claim++;
    if (claim >= claims.size()) {
      return false;
    }
    lstate.claim_index = claim;
    return true;
  }
  return !taken.exchange(true);
}

//! The scan factory of the blocks a local state claimed. The state owns the
//! scan data that holds this factory, so the state outlives it
class ArrowFile::BlockScanFactory : public ArrowScanFactory {
 public:
  BlockScanFactory(ArrowFile& scan, ArrowFileLocalState& lstate)
    : scan(scan), lstate(lstate) {}

  void GetSchema(ArrowSchema& schema) override {
    ArrowSchemaCopy(*(&scan.schema_root.arrow_schema), *(&schema));
  }

  std::unique_ptr<ArrowArrayStreamWrapper> ProduceStream(
    ArrowStreamParameters&) override {
    // PrepareScan already gave the reader the projection these parameters carry
    auto out = std::make_unique<ArrowArrayStreamWrapper>();
    if (!scan.claims.empty() && scan.claims[lstate.claim_index].shared) {
      auto& scan_ref = scan;
      auto& state = lstate;
      auto done = std::make_shared<bool>(false);
      IpcArrayStream(*lstate.block_reader, [&scan_ref, &state,
                                            done](ArrowArray* array) {
        array->release = nullptr;
        if (!*done) {
          *done = true;
          scan_ref.ReadBatchPart(state, *array);
        }
      }).ToArrayStream(&out->arrow_array_stream);
    } else {
      IpcArrayStream(*lstate.block_reader)
        .ToArrayStream(&out->arrow_array_stream);
    }
    return out;
  }

 private:
  ArrowFile& scan;
  ArrowFileLocalState& lstate;
};

void ArrowFile::InitializeScanData(ArrowFileLocalState& lstate,
                                   std::shared_ptr<ArrowScanFactory> producer) {
  lstate.local_arrow_function_data =
    std::make_unique<ArrowScanFunctionData>(std::move(producer));
  // A memberwise copy shares the release pointer, so a second scan would free
  // it twice
  ArrowSchemaCopy(
    *(&schema_root.arrow_schema),
    *(&lstate.local_arrow_function_data->schema_root.arrow_schema));
  lstate.local_arrow_function_data->arrow_table = arrow_table;
  lstate.local_arrow_function_data->evaluate_filters = true;
  // Global column indexes and projection ids do not address this file's schema
  auto local_column_indexes = column_indexes;
  bool reads_file_column = false;
  for (idx_t i = 0; i < local_column_indexes.size(); i++) {
    if (file_row_number.IsValid() && file_row_number.GetIndex() == i) {
      local_column_indexes[i] = ColumnIndex(COLUMN_IDENTIFIER_ROW_NUMBER);
    } else {
      reads_file_column = true;
    }
  }
  if (!reads_file_column) {
    // Only virtual or constant columns are read, so any file column yields the
    // rows
    local_column_indexes.emplace_back(0);
  }
  const std::vector<idx_t> no_projection_ids;
  lstate.init_input = std::make_unique<TableFunctionInitInput>(
    *lstate.local_arrow_function_data, std::move(local_column_indexes),
    no_projection_ids, filters);
  lstate.file_input.expression_map = expression_map;
  lstate.init_input->multi_file_input = lstate.file_input;
}

void ArrowFile::ProjectColumns(const ArrowFileLocalState& lstate,
                               IPCFileStreamReader& reader) {
  std::vector<idx_t> projection;
  for (const auto column_id : lstate.init_input->column_ids) {
    if (!IsVirtualColumn(column_id)) {
      projection.push_back(column_id);
    }
  }
  if (!projection.empty()) {
    reader.SetColumnProjection(projection);
  }
}

void ArrowFile::OpenBlockReader(ArrowFileLocalState& lstate,
                                bool read_columns) {
  lstate.table_function_input.reset();
  lstate.local_arrow_local_state.reset();
  lstate.local_arrow_global_state.reset();
  lstate.block_reader_open = false;
  std::unique_ptr<IPCFileStreamReader> adopted;
  {
    absl::MutexLock guard(reader_lock);
    if (!StreamClaims() && factory->reader) {
      adopted = downCast<IPCFileStreamReader>(std::move(factory->reader));
    }
  }
  lstate.block_reader = adopted ? std::move(adopted) : factory->OpenReader();
  LoadIndex(*lstate.block_reader);
  InitializeScanData(lstate, std::make_shared<BlockScanFactory>(*this, lstate));
  if (read_columns) {
    ProjectColumns(lstate, *lstate.block_reader);
    if (lstate.block_reader->NeedsDictionaries()) {
      absl::MutexLock guard(dictionary_lock);
      if (dictionaries) {
        lstate.block_reader->ShareDictionaries(dictionaries);
      } else {
        lstate.block_reader->LoadDictionaries(dictionary_blocks);
        dictionaries = lstate.block_reader->Dictionaries();
      }
    }
  }
  lstate.block_reader_open = true;
}

void ArrowFile::StartScan(ClientContext& context, ArrowFileLocalState& lstate) {
  lstate.local_arrow_global_state =
    ArrowTableFunction::ArrowScanInitGlobal(context, *lstate.init_input);
  if (file_row_number.IsValid() && !claims.empty()) {
    const auto& claim = claims[lstate.claim_index];
    const auto& starts = BatchStarts();
    auto row = starts[claim.begin];
    if (claim.shared) {
      row += PartRows(starts[claim.end] - starts[claim.begin], claim.part,
                      claim.parts)
               .first;
    }
    downCast<ArrowScanGlobalState>(*lstate.local_arrow_global_state)
      .next_row_number = row;
  }
  lstate.local_arrow_local_state =
    ArrowTableFunction::ArrowScanInitLocalInternal(
      context, *lstate.init_input, lstate.local_arrow_global_state.get());
  if (lstate.local_arrow_local_state) {
    downCast<ArrowScanLocalState>(*lstate.local_arrow_local_state)
      .utf8_validation = utf8_validation;
  }
  lstate.table_function_input =
    std::make_unique<TableFunctionInput>(lstate.local_arrow_function_data.get(),
                                         lstate.local_arrow_local_state.get(),
                                         lstate.local_arrow_global_state.get());
}

void ArrowFile::PrepareScan(ClientContext& context,
                            ArrowFileLocalState& lstate) {
  lstate.prepared = true;
  lstate.scan_started = false;
  lstate.count_reader = nullptr;
  lstate.count_owned_reader.reset();
  lstate.count_rows_left = 0;
  // Only virtual or constant columns are read, so the headers alone give the
  // rows
  const bool count_only = column_indexes.empty() && count_without_bodies;
  if (StreamClaims()) {
    if (!lstate.block_reader_open) {
      OpenBlockReader(lstate, !count_only);
    }
    lstate.block_reader->SetMessages(std::move(lstate.stream_messages));
    if (count_only) {
      lstate.block_reader->CountOnly();
      lstate.count_reader = lstate.block_reader.get();
    }
    return;
  }
  if (claims.empty()) {
    lstate.block_reader_open = false;
    if (count_only) {
      if (!factory->reader) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("ArrowFile counted a file whose reader was moved"));
      }
      lstate.count_owned_reader =
        downCast<IPCFileStreamReader>(std::move(factory->reader));
      lstate.count_reader = lstate.count_owned_reader.get();
      return;
    }
    InitializeScanData(lstate, factory);
    return;
  }
  if (!lstate.block_reader_open) {
    OpenBlockReader(lstate, !count_only);
  }
  const auto& claim = claims[lstate.claim_index];
  const auto end = count_only && claim.part != 0 ? claim.begin : claim.end;
  lstate.block_reader->SetBlocks(
    blocks.data() + claim.begin, blocks.data() + end,
    count_only && !block_lengths.empty() ? block_lengths.data() + claim.begin
                                         : nullptr);
  lstate.block_reader->SetValidation(claim.shared ? ArrowIpcValidation::MINIMAL
                                                  : ArrowIpcValidation::FULL);
  if (count_only) {
    lstate.block_reader->CountOnly();
    lstate.count_reader = lstate.block_reader.get();
  }
}

AsyncResult ArrowFile::ScheduleIO(ArrowFileLocalState& lstate) {
  // Without a footer the reads follow the stream, so they cannot be planned
  // ahead
  if (claims.empty() || claims[lstate.claim_index].shared ||
      lstate.block_reader->KnowsLengths()) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  auto& reader = *lstate.block_reader;
  if (reader.TryFetchBlocksWithoutWaiting()) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  std::vector<std::unique_ptr<AsyncTask>> io_tasks;
  io_tasks.push_back(std::make_unique<CallbackAsyncTask>(
    [&reader] { reader.FetchBlocks(); }, reader.BlockBytes()));
  return AsyncResult::FromTasks(std::move(io_tasks), TaskSchedulerType::ASYNC);
}

void ArrowFile::Scan(ClientContext& context, ArrowFileLocalState& lstate,
                     optional_ptr<AdaptiveFilter> filter_order,
                     DataChunk& chunk) {
  if (!lstate.prepared) {
    PrepareScan(context, lstate);
  }
  if (!lstate.scan_started) {
    lstate.scan_started = true;
    if (!lstate.count_reader) {
      StartScan(context, lstate);
    }
  }
  if (lstate.count_reader) {
    while (lstate.count_rows_left == 0) {
      if (!lstate.count_reader->NextBatchLength(lstate.count_rows_left)) {
        FinishClaim(lstate);
        chunk.SetChildCardinality(0);
        return;
      }
    }
    const auto count =
      std::min<idx_t>(lstate.count_rows_left, STANDARD_VECTOR_SIZE);
    chunk.SetChildCardinality(count);
    lstate.count_rows_left -= count;
    return;
  }
  lstate.table_function_input->filter_order = filter_order;
  ArrowTableFunction::ArrowScanFunction(context, *lstate.table_function_input,
                                        chunk);
  if (chunk.size() == 0) {
    FinishClaim(lstate);
  }
}

void ArrowFile::FinishClaim(ArrowFileLocalState& lstate) {
  // A finished state can wait in a pool, so the last batch it scanned is freed
  // here
  lstate.table_function_input.reset();
  lstate.local_arrow_local_state.reset();
  lstate.local_arrow_global_state.reset();
  lstate.count_reader = nullptr;
  lstate.count_owned_reader.reset();
}

const std::vector<idx_t>& ArrowFile::BatchStarts() {
  absl::MutexLock guard(batch_starts_lock);
  if (!batch_starts.empty()) {
    return batch_starts;
  }
  auto reader = factory->OpenReader();
  LoadIndex(*reader);
  std::vector<idx_t> starts{0};
  if (count_without_bodies) {
    reader->SetBlocks(blocks.data(), blocks.data() + blocks.size(),
                      block_lengths.empty() ? nullptr : block_lengths.data());
    idx_t length;
    while (reader->NextBatchLength(length)) {
      starts.push_back(starts.back() + length);
    }
  } else {
    reader->SetColumnProjection({0});
    reader->LoadDictionaries(dictionary_blocks);
    reader->SetBlocks(blocks.data(), blocks.data() + blocks.size());
    ArrowArrayWrapper batch;
    while (reader->GetNextBatch(batch.get())) {
      starts.push_back(starts.back() + static_cast<idx_t>(batch->length));
      batch.reset();
    }
  }
  if (starts.size() != blocks.size() + 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Arrow IPC file \"", GetFileName(), "\" has ", starts.size() - 1,
              " record batches, its footer names ", blocks.size()));
  }
  batch_starts = std::move(starts);
  return batch_starts;
}

void ArrowFile::PrepareLookup(ClientContext& context,
                              ArrowFileLocalState& lstate,
                              const DataChunk& chunk) {
  if (claims.empty()) {
    lstate.table_function_input.reset();
    lstate.local_arrow_local_state.reset();
    lstate.local_arrow_global_state.reset();
    lstate.block_reader.reset();
    InitializeScanData(lstate, factory);
    lstate.block_reader_open = true;
  } else {
    OpenBlockReader(lstate, true);
  }
  lstate.local_arrow_local_state =
    ArrowTableFunction::ArrowScanCreateLocalState(context, *lstate.init_input);
  if (lstate.local_arrow_local_state) {
    downCast<ArrowScanLocalState>(*lstate.local_arrow_local_state)
      .utf8_validation = utf8_validation;
  }
  lstate.lookup_rows.Initialize(STANDARD_VECTOR_SIZE);
  lstate.lookup_reader.reset();
  lstate.lookup_chunk.Destroy();
  lstate.lookup_chunk.Initialize(context, chunk.GetTypes());
}

idx_t ArrowFile::LookupBatch(ArrowFileLocalState& lstate,
                             std::shared_ptr<ArrowArrayWrapper> batch,
                             idx_t batch_start, std::span<const int64_t> rows,
                             idx_t begin, idx_t end, std::span<idx_t> survivors,
                             DataChunk& chunk, idx_t found) {
  auto& scan_state =
    downCast<ArrowScanLocalState>(*lstate.local_arrow_local_state);
  scan_state.Reset();
  scan_state.chunk = std::move(batch);
  scan_state.row_number = batch_start;
  auto& columns = arrow_table.GetColumns();
  auto i = begin;
  while (i < end) {
    const auto window = (static_cast<idx_t>(rows[i]) - batch_start) /
                        STANDARD_VECTOR_SIZE * STANDARD_VECTOR_SIZE;
    idx_t count = 0;
    auto next = i;
    while (next < end && static_cast<idx_t>(rows[next]) - batch_start <
                           window + STANDARD_VECTOR_SIZE) {
      lstate.lookup_rows.set_index(
        count++, static_cast<idx_t>(rows[next]) - batch_start - window);
      next++;
    }
    scan_state.chunk_offset = window;
    lstate.lookup_chunk.Reset();
    const auto size = lstate.lookup_rows.get_index(count - 1) + 1;
    const auto passed = ArrowTableFunction::ArrowToDuckDBFiltered(
      scan_state, columns, lstate.lookup_chunk, size, lstate.lookup_rows,
      count);
    for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
      VectorOperations::Copy(lstate.lookup_chunk.data[c], chunk.data[c], passed,
                             0, found);
    }
    for (idx_t r = 0; r < passed; r++) {
      survivors[found + r] =
        i + (passed < count ? scan_state.scan_filters.Rows().get_index(r) : r);
    }
    found += passed;
    i = next;
  }
  return found;
}

void ArrowFile::Lookup(ClientContext& context, ArrowFileLocalState& lstate,
                       optional_ptr<AdaptiveFilter> filter_order,
                       std::span<const int64_t> rows,
                       std::span<idx_t> survivors, DataChunk& chunk) {
  if (!lstate.block_reader_open || !lstate.local_arrow_local_state) {
    PrepareLookup(context, lstate, chunk);
  }
  downCast<ArrowScanLocalState>(*lstate.local_arrow_local_state)
    .scan_filters.UseOrder(filter_order);
  idx_t found = 0;
  idx_t i = 0;
  while (i < rows.size() && rows[i] < 0) {
    i++;
  }
  if (claims.empty()) {
    if (!lstate.lookup_reader ||
        (i < rows.size() &&
         static_cast<idx_t>(rows[i]) < lstate.lookup_batch_start)) {
      lstate.lookup_reader = factory->OpenReader();
      ProjectColumns(lstate, *lstate.lookup_reader);
      lstate.lookup_batch.reset();
      lstate.lookup_batch_start = 0;
      lstate.lookup_batch_end = 0;
    }
    while (i < rows.size()) {
      if (static_cast<idx_t>(rows[i]) >= lstate.lookup_batch_end) {
        auto batch = std::make_shared<ArrowArrayWrapper>();
        if (!lstate.lookup_reader->GetNextBatch(&batch->arrow_array)) {
          break;
        }
        lstate.lookup_batch_start = lstate.lookup_batch_end;
        lstate.lookup_batch_end +=
          static_cast<idx_t>(batch->arrow_array.length);
        lstate.lookup_batch = std::move(batch);
        continue;
      }
      auto end = i;
      while (end < rows.size() &&
             static_cast<idx_t>(rows[end]) < lstate.lookup_batch_end) {
        end++;
      }
      found =
        LookupBatch(lstate, lstate.lookup_batch, lstate.lookup_batch_start,
                    rows, i, end, survivors, chunk, found);
      i = end;
    }
    chunk.SetChildCardinality(found);
    return;
  }
  const auto& starts = BatchStarts();
  const auto min_group_bytes = lstate.block_reader->IsRemote()
                                 ? kRemoteMinClaimBodyBytes
                                 : kMinClaimBodyBytes;
  while (i < rows.size() && static_cast<idx_t>(rows[i]) < starts.back()) {
    lstate.lookup_blocks.clear();
    lstate.lookup_ends.clear();
    idx_t group_bytes = 0;
    auto end = i;
    while (end < rows.size() && static_cast<idx_t>(rows[end]) < starts.back() &&
           (lstate.lookup_blocks.empty() || group_bytes < min_group_bytes)) {
      const auto row = static_cast<idx_t>(rows[end]);
      const auto batch = static_cast<idx_t>(absl::c_upper_bound(starts, row) -
                                            starts.begin() - 1);
      lstate.lookup_blocks.push_back(blocks[batch]);
      group_bytes += static_cast<idx_t>(blocks[batch].body_length);
      while (end < rows.size() &&
             static_cast<idx_t>(rows[end]) < starts[batch + 1]) {
        end++;
      }
      lstate.lookup_ends.push_back(end);
    }
    lstate.block_reader->SetBlocks(
      lstate.lookup_blocks.data(),
      lstate.lookup_blocks.data() + lstate.lookup_blocks.size());
    for (idx_t b = 0; b < lstate.lookup_blocks.size(); b++) {
      const auto row = static_cast<idx_t>(rows[i]);
      const auto batch_start = *(absl::c_upper_bound(starts, row) - 1);
      auto batch = std::make_shared<ArrowArrayWrapper>();
      if (!lstate.block_reader->GetNextBatch(&batch->arrow_array)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Arrow IPC file \"", GetFileName(),
                  "\" ended before a record batch its footer names"));
      }
      found = LookupBatch(lstate, std::move(batch), batch_start, rows, i,
                          lstate.lookup_ends[b], survivors, chunk, found);
      i = lstate.lookup_ends[b];
    }
  }
  chunk.SetChildCardinality(found);
}

double ArrowFile::Progress() const {
  if (!claims.empty()) {
    const auto started = std::min<idx_t>(next_claim.load(), claims.size());
    return 100.0 * static_cast<double>(started) /
           static_cast<double>(claims.size());
  }
  if (file_size == 0) {
    return 100;
  }
  const auto offset = std::min<idx_t>(progress_offset->load(), file_size);
  return 100.0 * static_cast<double>(offset) / static_cast<double>(file_size);
}

idx_t ArrowFile::EstimatedRowCount() const {
  // Without reading the footer the row count is the file size over the row
  // width
  idx_t row_width = 0;
  for (const auto& type : types) {
    auto width = GetTypeIdSize(type.InternalType());
    // A variable length value stores an offset here and its bytes elsewhere
    row_width +=
      type.InternalType() == PhysicalType::VARCHAR ? width + 16 : width;
  }
  if (row_width == 0) {
    return 0;
  }
  return file_size / row_width;
}

}  // namespace ext_arrow
}  // namespace duckdb
