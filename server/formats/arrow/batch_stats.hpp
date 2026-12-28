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

// Computes, while an Arrow IPC file or stream is written (or from one already
// written), the per-file record batch statistics RETURN_STATS reports, in
// particular peak_read_memory_bytes: an upper bound on the memory a reader that
// allocates in powers of two (arrow-java's DefaultRoundingPolicy) needs at any
// point while it decodes the output, also large enough to size an arena that
// aligns each allocation to 64 bytes.
//
// Contract: a streaming observer.
//   ArrowBatchStatsInit(&stats, buffers, file_format)             once, from
//   the schema ArrowBatchStatsMeasure(batch, &m) per record batch, as collected
//   ArrowBatchStatsAdd(&stats, &m, metadata_length, body_length,  once its
//   block is known
//                      compressed)
//   ArrowBatchStatsPeakReadMemoryBytes(&stats)                    at the end
// batch lists the buffers of the record batch as written, uncompressed, with a
// validity buffer the writer left out at size 0. metadata_length and
// body_length are the block's (the message's encapsulated metadata, prefix and
// padding included, and its body as stored).
//
// Cost: no allocation, no data access. Measure walks the batch's buffer sizes
// once, O(number of buffers), and the state is a handful of integers.
//
// The reader model it bounds, verified against arrow-java 16.1 with the netty
// and unsafe allocators (test/java):
//   * a stream reader allocates an uncompressed body as one buffer; a file
//   reader
//     (ArrowFileReader) reads the batch metadata in that same allocation
//   * a compressed body is read into one scratch buffer for the whole message,
//   then
//     every buffer is decompressed into its own allocation
//   * every allocation is rounded up to a power of two, and at least 2 bytes
//   * a reader that keeps a bitmap for every field allocates ceil(length / 8)
//   bytes for
//     each bitmap the writer left out because the field has no nulls
//   * loading batch i releases batch i - 1 field by field, so at most two
//   adjacent
//     batches are resident at once

#include <bit>
#include <cstring>

#include "iresearch/utils/helper.hpp"
#include "server/formats/arrow/ipc/metadata.hpp"

namespace duckdb {
namespace ext_arrow {

#define ARROW_BATCH_STATS_MIN_ESTIMATE 64
#define ARROW_BATCH_STATS_ALLOCATION_ALIGNMENT 64

struct ArrowBatchStats {
  // Set by ArrowBatchStatsInit
  int file_format;
  int64_t allocations_per_batch;
  // Accumulated by ArrowBatchStatsObserve
  int64_t record_batch_count;
  int64_t row_count;
  int64_t total_compressed_size;
  int64_t total_uncompressed_size;
  int64_t previous_batch_peak;
  int64_t max_batch_pair_peak;
};

// The smallest power of two that is at least size, 1 for sizes up to 1
static inline int64_t ArrowBatchStatsRoundUpToPowerOfTwo(int64_t size) {
  return static_cast<int64_t>(std::bit_ceil(static_cast<uint64_t>(size)));
}

// buffers is the number of buffers the record batch schema (a struct) lays out,
// its own and its children's. file_format is non-zero for the IPC file format,
// which a reader decodes with ArrowFileReader.
static inline void ArrowBatchStatsInit(struct ArrowBatchStats* stats,
                                       int64_t buffers, int file_format) {
  memset(stats, 0, sizeof(*stats));
  stats->file_format = file_format;
  // Every buffer of a batch, plus the block or scratch buffer its message is
  // read into, plus one of margin. The root struct's own validity buffer is
  // counted but never allocated, so this overcounts by one more.
  stats->allocations_per_batch = buffers + 2;
}

// What one batch contributes, taken from its buffers as written. Split from
// ArrowBatchStatsAdd so a writer can measure while the batch is at hand and add
// once the message's block lengths are known (possibly on another thread, under
// a lock).
struct ArrowBatchMeasure {
  int64_t length;
  int64_t uncompressed_bytes;
  int64_t buffer_allocations;
  int64_t dropped_validity;
};

static inline void ArrowBatchStatsMeasure(const ArrowIpcCollectedBatch& batch,
                                          struct ArrowBatchMeasure* out) {
  out->length = batch.length;
  out->uncompressed_bytes = 0;
  out->buffer_allocations = 0;
  out->dropped_validity = 0;
  for (const auto& buffer : batch.buffers) {
    const auto size = static_cast<int64_t>(AlignValue<idx_t, 8>(buffer.size));
    out->uncompressed_bytes += size;
    out->buffer_allocations += ArrowBatchStatsRoundUpToPowerOfTwo(size);
    if (buffer.validity && buffer.size == 0 && buffer.field_length > 0) {
      const int64_t bitmap = (buffer.field_length + 7) / 8;
      out->dropped_validity +=
        ArrowBatchStatsRoundUpToPowerOfTwo(bitmap < 2 ? 2 : bitmap);
    }
  }
}

static inline void ArrowBatchStatsAdd(struct ArrowBatchStats* stats,
                                      const struct ArrowBatchMeasure* batch,
                                      int64_t metadata_length,
                                      int64_t body_length, int compressed) {
  const int64_t message_bytes = metadata_length + body_length;
  stats->record_batch_count++;
  stats->row_count += batch->length;
  stats->total_compressed_size += body_length;
  stats->total_uncompressed_size += batch->uncompressed_bytes;

  int64_t peak;
  if (compressed) {
    peak = ArrowBatchStatsRoundUpToPowerOfTwo(message_bytes) +
           batch->buffer_allocations;
  } else {
    peak = ArrowBatchStatsRoundUpToPowerOfTwo(stats->file_format ? message_bytes
                                                                 : body_length);
  }
  peak += batch->dropped_validity;
  if (peak + stats->previous_batch_peak > stats->max_batch_pair_peak) {
    stats->max_batch_pair_peak = peak + stats->previous_batch_peak;
  }
  stats->previous_batch_peak = peak;
}

static inline int64_t ArrowBatchStatsPeakReadMemoryBytes(
  const struct ArrowBatchStats* stats) {
  const int64_t pair =
    stats->max_batch_pair_peak > ARROW_BATCH_STATS_MIN_ESTIMATE
      ? stats->max_batch_pair_peak
      : ARROW_BATCH_STATS_MIN_ESTIMATE;
  return pair + (ARROW_BATCH_STATS_ALLOCATION_ALIGNMENT - 1) *
                  stats->allocations_per_batch;
}

}  // namespace ext_arrow
}  // namespace duckdb
