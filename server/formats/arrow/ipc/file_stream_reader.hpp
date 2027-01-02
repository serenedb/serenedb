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

#include <optional>
#include <span>

#include "iresearch/io/cache/read_ahead.hpp"
#include "iresearch/io/files/buffered_file_reader.hpp"
#include "iresearch/io/files/concurrent_read.hpp"
#include "iresearch/io/files/file_range.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/arrow/ipc/codecs.hpp"
#include "server/formats/arrow/ipc/metadata.hpp"
#include "server/formats/arrow/wrapper.hpp"
#include "server/formats/rows/input.hpp"

namespace duckdb::ext_arrow {

//! Bytes some other object keeps alive
struct IpcBytes {
  IpcBytes() = default;
  template<typename SIZE>
  IpcBytes(const_data_ptr_t data, SIZE size)
    : data(data), size(NumericCast<idx_t>(size)) {}
  const_data_ptr_t data = nullptr;
  idx_t size = 0;
};

//! IPC File
class IPCFileStreamReader final {
 public:
  struct FetchedBlock {
    std::shared_ptr<void> data;
    const_data_ptr_t ptr = nullptr;
    std::shared_ptr<void> body;
    const_data_ptr_t body_ptr = nullptr;
  };
  struct StreamMessages {
    irs::TrackedVector<ArrowIpcBlock> blocks;
    irs::TrackedVector<FetchedBlock> fetched;
  };

  //! A scheduler lets the reads of one fetch of a remote file run at the same
  //! time
  IPCFileStreamReader(FileSystem& fs, std::unique_ptr<FileHandle> handle,
                      Allocator& allocator,
                      optional_ptr<TaskScheduler> scheduler = nullptr,
                      std::shared_ptr<MappedRowSource> rows = nullptr,
                      std::shared_ptr<RowSource> host = nullptr,
                      QueryContext context = QueryContext());

  //! Gets the output schema, which is the file schema with projection pushdown
  //! being considered
  const ArrowSchema* GetOutputSchema();
  //! Gets the next batch
  bool GetNextBatch(ArrowArray* out);
  //! Checks the values that address other data of a batch this reader made, or
  //! of a slice of it
  void ValidateBatch(const ArrowArray& batch) const {
    decoder->Validate(batch, projected_columns);
  }
  void SetValidation(ArrowIpcValidation level) {
    validation = level;
    if (decoder) {
      decoder->SetValidation(level);
    }
  }
  //! Sets the projection pushdown for this reader, by top level column index
  void SetColumnProjection(std::span<const idx_t> column_indexes);
  //! Gets the base schema with no projection pushdown
  const ArrowSchema* GetBaseSchema();

  std::shared_ptr<MappedRowSource> MapFile(ClientContext& context);

  //! Publishes the offset of each message it reaches, for progress read on
  //! another thread
  void TrackProgress(std::shared_ptr<std::atomic<idx_t>> offset) {
    progress_offset = std::move(offset);
  }

  //! The size of the file being read, for estimating a row count without a
  //! footer
  idx_t FileSize() { return file_reader.FileSize(); }
  //! Remote reads pay a round trip each, so they are merged and fetched
  //! differently
  bool IsRemote() const { return remote; }

  //! Reads the footer once, false when the file has none and the scan stays
  //! sequential
  bool TryReadFooter();
  //! The footer TryReadFooter decoded, with its size and magic
  IpcBytes FooterWindow() const {
    return IpcBytes(footer_window.get(), footer_window.GetSize());
  }
  //! Takes the schema from the footer another reader of the file read, instead
  //! of reading
  void LoadFooter(IpcBytes window);
  bool TryIndexStream();
  IpcBytes SchemaWindow() const;
  void LoadSchemaMessage(IpcBytes window);
  //! The record batch blocks named by the footer, empty when there is no footer
  const irs::TrackedVector<ArrowIpcBlock>& RecordBatchBlocks() const {
    return record_batch_blocks;
  }
  const irs::TrackedVector<idx_t>& RecordBatchLengths() const {
    return record_batch_lengths;
  }
  //! The dictionary batch blocks named by the footer
  const irs::TrackedVector<ArrowIpcBlock>& DictionaryBlocks() const {
    return dictionary_blocks;
  }
  //! Whether a field the scan reads is dictionary encoded
  bool NeedsDictionaries();
  //! Decodes these dictionary blocks, which the record batch blocks need first
  void LoadDictionaries(std::span<const ArrowIpcBlock> blocks);
  //! The decoded dictionaries, for the other claim readers of the file to take
  const std::shared_ptr<ArrowIpcDictionaries>& Dictionaries() const {
    return decoder->Dictionaries();
  }
  //! Takes the dictionaries another claim reader decoded, which a file cannot
  //! replace
  void ShareDictionaries(std::shared_ptr<ArrowIpcDictionaries> shared) {
    decoder->ShareDictionaries(std::move(shared));
  }
  bool PlainRecordBatch(const ArrowIpcBlock& block);
  //! Reads only the record batches of these footer blocks, then reports the end
  void SetBlocks(const ArrowIpcBlock* begin, const ArrowIpcBlock* end,
                 const idx_t* lengths = nullptr);
  void DropMapping() { rows.reset(); }
  bool KnowsLengths() const { return next_length != nullptr; }
  //! Reads the blocks left to scan into memory from any thread, whole bodies if
  //! asked
  void FetchBlocks(bool whole = false) { FetchBlocks(whole, false); }
  bool TryFetchBlocksWithoutWaiting();
  //! The most bytes FetchBlocks reads, for budgeting reads scheduled ahead
  idx_t BlockBytes() const;
  //! Whether batch lengths can be read from the headers alone
  bool CanCountWithoutBodies();
  //! Reads only headers from here on, so fetching skips the bodies
  void CountOnly();
  //! Reads the length of the next record batch and skips its body, false at the
  //! end
  bool NextBatchLength(idx_t& length);
  bool ClaimsStream();
  IpcBytes MessageWindow() const {
    return IpcBytes(message_header.get(), header_size_bytes);
  }
  bool ReadMessages(idx_t min_body_bytes, StreamMessages& out);
  void SetMessages(StreamMessages messages);

 private:
  ArrowIpcValidation validation = ArrowIpcValidation::FULL;
  bool big_endian = false;
  bool finished{false};
  //! Pipes and character devices must keep the sequential read
  bool positional = false;
  bool remote = false;
  bool footer_read = false;
  //! Whether the end of the file was looked at, and whether it lacks the
  //! closing magic
  bool file_end_read = false;
  bool missing_footer = false;
  //! Whether the blocks being read are the dictionary blocks of the footer
  bool reading_dictionaries = false;
  //! Counting reads headers only, so regular files seek past the bodies
  bool skip_bodies = false;
  //! Whether a column without dictionaries bounds a batch's length, so a count
  //! reads no body
  bool countable = false;
  std::unique_ptr<ArrowIpcDecoder> decoder;
  //! The header of the current message, which points into the bytes the reader
  //! keeps for it
  ArrowIpcMessage message;
  //! The size of the current message's header, its prefix included
  idx_t header_size_bytes = 0;
  std::vector<idx_t> projected_columns;
  ArrowSchemaWrapper projected_schema;
  //! Schema without projection applied to it
  ArrowSchemaWrapper base_schema;

  //! Information on current buffer
  const_data_ptr_t cur_ptr{};
  int64_t cur_size{};

  //! Allocator used to allocate buffers with decoded arrow information
  Allocator& allocator;

  ArrowIpcMessagePrefix message_prefix{};

  BufferedFileReader file_reader;
  AllocatedData message_header;
  std::shared_ptr<void> message_body;
  std::shared_ptr<MappedRowSource> rows;
  //! Runs the reads of a remote file at the same time, none for a local one
  optional_ptr<TaskScheduler> scheduler;
  //! Fetches a remote stream ahead of the sequential reads, made on the first
  //! one
  std::optional<ReadAheadFile> remote_file;
  std::optional<ReadAhead> read_ahead;
  idx_t read_offset = 0;
  std::shared_ptr<RowSource> host;
  QueryContext context;
  //! The claimed blocks in memory, empty until FetchBlocks runs
  irs::TrackedVector<FetchedBlock> fetched_blocks;
  idx_t fetched_index = 0;
  irs::TrackedVector<ArrowIpcBlock> message_blocks;
  std::shared_ptr<std::atomic<idx_t>> progress_offset;
  irs::TrackedVector<ArrowIpcBlock> record_batch_blocks;
  irs::TrackedVector<ArrowIpcBlock> dictionary_blocks;
  //! The footer, its size and the magic, for claim readers to take the schema
  //! from
  AllocatedData footer_window;
  AllocatedData schema_window;
  //! The claimed blocks still to read, both null outside a block scan
  const ArrowIpcBlock* next_block = nullptr;
  const ArrowIpcBlock* end_block = nullptr;
  const idx_t* next_length = nullptr;
  irs::TrackedVector<idx_t> record_batch_lengths;
  //! Stands in for skipped bodies, untouched and outside the memory limit
  AllocatedData unread_body;
  idx_t count_column = 0;

  ArrowIpcMessageType ReadNextMessage();
  ArrowIpcMessageType ReadNextMessage(
    std::span<const ArrowIpcMessageType> expected_types,
    bool end_of_stream_ok = true);
  //! Decode Message is composed of 3 steps
  ArrowIpcMessageType DecodeMessage();
  //! 1. We decode the message prefix, and return the size of the header, the
  //! prefix included
  idx_t DecodeMetadata();
  //! 2. We decode the message head, if message is finished we return true
  bool DecodeHeader(idx_t message_header_size);
  //! 3. We decode the message body
  void DecodeBody();
  //! Decodes a complete header, its prefix included, returning true for end of
  //! stream
  bool DecodeHeaderBuffer(const_data_ptr_t header, idx_t size);
  //! Decodes the schema message the reader holds and prepares it for batches
  void DecodeSchema() { SetSchema(ArrowIpcDecodeSchema(message.schema)); }
  //! Prepares the reader for batches of a schema, which a schema message or a
  //! file's footer carries
  void SetSchema(ArrowIpcSchema schema);
  //! The body of the current message and what keeps it alive
  ArrowIpcBody GetBody();
  bool HasProjection() const { return !projected_columns.empty(); }
  //! Whether the decoder byte swaps buffers, which rewrites them outside the
  //! body
  bool NeedsEndianSwap() const { return big_endian; }
  static const char* MessageTypeString(ArrowIpcMessageType message_type);

  void EnsureInputStreamAligned();
  //! Reads the closing magic of a file whose end TryReadFooter skipped
  void ReadFileEnd();
  //! Rejects a message part that runs past the end of a file whose size is
  //! known
  void CheckInFile(idx_t start, idx_t size);
  //! Reads a whole body, small ones through the buffer and large ones
  //! positionally
  void ReadBodyPositionally(data_ptr_t body, idx_t body_start, idx_t body_size);
  //! Reads only the buffers the projection needs, returns false to read the
  //! whole body
  bool TryReadProjectedBody(data_ptr_t body, idx_t body_start, idx_t body_size);
  //! The merged body ranges the projection needs, false when the whole body is
  //! cheaper
  bool ProjectedRanges(idx_t body_size, std::vector<FileRange>& ranges);
  //! Ranges closer than this are read together
  idx_t CoalesceGap() const;
  //! Verifies and decodes a footer window into the decoder
  static std::unique_ptr<ArrowIpcFooter> DecodeFooter(IpcBytes window);
  //! Plans one read per run of neighbouring blocks, or of only their headers
  void PlanRuns(std::span<const idx_t> indexes, bool headers_only,
                std::span<FetchedBlock> fetched,
                irs::TrackedVector<FileRead>& reads);
  //! Plans the body ranges a projection needs once the block header is in
  //! memory
  void PlanProjectedBlock(const ArrowIpcBlock& block, FetchedBlock& fetched,
                          irs::TrackedVector<FileRead>& reads);
  //! Runs planned reads, at the same time when the file is remote
  bool ReadAll(std::span<const FileRead> reads, bool without_waiting);
  bool FetchBlocks(bool whole, bool without_waiting);
  bool BlocksResident() const;
  void ReadInPlace(idx_t location, idx_t size);
  const_data_ptr_t Mapped(idx_t location, idx_t size) const {
    return rows->Mapping()->GetData(location, size);
  }
  std::shared_ptr<void> MappedOwner(idx_t begin, idx_t end) const {
    return std::make_shared<MappedRange>(rows->Mapping(), begin, end);
  }
  //! Points the current body at the stand in a count reads no bytes of
  void SetUnreadBody(idx_t size);
  //! Decodes the header of a fetched block, false for an end of stream marker
  bool DecodeBlockHeader(const ArrowIpcBlock& block,
                         const FetchedBlock& fetched);
  ArrowIpcMessageType DecodeFetchedBlock(const ArrowIpcBlock& block,
                                         const FetchedBlock& fetched);

  //! Reads the stream in order, through the read ahead for remote files
  void SequentialRead(data_ptr_t target, idx_t size);
  bool ViewHostBody(idx_t body_size);
  idx_t SequentialOffset() {
    return read_ahead || host ? read_offset : file_reader.CurrentOffset();
  }
  void SequentialSeek(idx_t location);
};

}  // namespace duckdb::ext_arrow
