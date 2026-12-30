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

#include <absl/synchronization/mutex.h>

#include <deque>
#include <map>
#include <set>
#include <span>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/order_preservation_type.hpp"
#include "server/execution/partition_info.hpp"
#include "server/execution/progress_data.hpp"

namespace duckdb {

class ClientContext;
class Pipeline;
class PipelineBroadcastExchange;
class PipelineBroadcastExchangeScanState;
class PipelineExecutor;
class PhysicalOperator;

enum class PipelineBroadcastExchangeCompletionMode : uint8_t {
  STOP_WHEN_UNCONSUMED,
  RUN_TO_COMPLETION,
};
//! THROTTLE_PRODUCER blocks the producer while the consumers cannot keep up.
//! BUFFER_ALL never blocks the producer and buffers the rows instead (spilling
//! to disk if required) - required when the consumer of the exchange cannot run
//! until the producer is done, e.g. because its pipeline depends on a pipeline
//! that the producer feeds
enum class PipelineBroadcastExchangeBufferMode {
  THROTTLE_PRODUCER,
  BUFFER_ALL,
};
enum class PipelineBroadcastExchangeOrderMode : uint8_t {
  UNORDERED,
  SEQUENTIAL,
  BATCH_INDEX,
};
enum class PipelineBroadcastExchangeLocalMode : uint8_t {
  DIRECT_ONLY,
  BUFFERED,
};
enum class PipelineBroadcastExchangeDirectPushState : uint8_t {
  NOT_STARTED,
  RESUMING,
  ACTIVE,
  FINISHED,
};
enum class PipelineBroadcastExchangeConsumerMode : uint8_t {
  UNRESOLVED,
  BUFFERED,
  DIRECT,
  MATERIALIZED,
};
enum class PipelineBroadcastExchangeScanMode : uint8_t {
  CHUNK,
  BATCH,
};

struct PipelineBroadcastExchangeConsumerSummary {
  idx_t unresolved = 0;
  idx_t buffered = 0;
  idx_t direct = 0;
  idx_t materialized = 0;

  idx_t ExchangeConsumerCount() const { return buffered + direct; }
};

class PipelineBroadcastExchangeLocalState {
 public:
  PipelineBroadcastExchangeLocalState(ClientContext& context,
                                      const PipelineBroadcastExchange& exchange,
                                      idx_t producer_base_batch_index);
  ~PipelineBroadcastExchangeLocalState();

 private:
  friend class PipelineBroadcastExchange;
  PipelineExecutor& GetOrCreateDirectExecutor(idx_t index);
  SinkResultType Push(DataChunk& chunk,
                      const SourcePartitionInfo& partition_info,
                      const InterruptState& interrupt_state);
  SinkNextBatchType NextBatch(const SourcePartitionInfo& partition_info,
                              const InterruptState& interrupt_state);
  SinkNextBatchType UpdateMinBatchIndex(
    const SourcePartitionInfo& partition_info,
    const InterruptState& interrupt_state);
  SinkCombineResultType Finish(const SourcePartitionInfo& partition_info,
                               const InterruptState& interrupt_state);
  bool HasDirectConsumers() const { return !direct_executors.empty(); }
  bool DirectConsumersFinished() const;
  void ResetPush() {
    direct_push_state = PipelineBroadcastExchangeDirectPushState::NOT_STARTED;
  }
  OperatorPartitionData GetSourcePartitionData(
    const SourcePartitionInfo& partition_info) const;
  optional_idx GetSourceMinBatchIndex(
    const SourcePartitionInfo& partition_info) const;

  ClientContext& context;
  std::vector<std::reference_wrapper<Pipeline>> direct_pipeline_refs;
  std::vector<std::unique_ptr<PipelineExecutor>> direct_executors;
  std::vector<std::unique_ptr<DataChunk>> direct_input_chunks;
  idx_t direct_idx = 0;
  idx_t direct_next_batch_idx = 0;
  idx_t direct_min_batch_idx = 0;
  idx_t direct_finalize_idx = 0;
  idx_t producer_base_batch_index;
  bool supports_batch_index;
  PipelineBroadcastExchangeLocalMode mode =
    PipelineBroadcastExchangeLocalMode::BUFFERED;
  PipelineBroadcastExchangeDirectPushState direct_push_state =
    PipelineBroadcastExchangeDirectPushState::NOT_STARTED;
};

class PipelineBroadcastExchange {
  friend class PipelineBroadcastExchangeLocalState;

 public:
  PipelineBroadcastExchange(
    ClientContext& context, std::vector<LogicalType> types_p,
    PipelineBroadcastExchangeCompletionMode completion_mode_p,
    OrderPreservationType source_order_p, bool use_batch_index_p,
    PipelineBroadcastExchangeBufferMode buffer_mode_p =
      PipelineBroadcastExchangeBufferMode::THROTTLE_PRODUCER);

  const std::vector<LogicalType>& Types() const { return types; }
  bool RunToCompletion() const {
    return completion_mode ==
           PipelineBroadcastExchangeCompletionMode::RUN_TO_COMPLETION;
  }
  bool PreservesOrder() const {
    return order_mode != PipelineBroadcastExchangeOrderMode::UNORDERED;
  }
  bool SupportsBatchIndex() const {
    return order_mode == PipelineBroadcastExchangeOrderMode::BATCH_INDEX;
  }
  PipelineBroadcastExchangeOrderMode OrderMode() const { return order_mode; }
  OrderPreservationType SourceOrder() const { return source_order; }
  void DropOrder() {
    order_mode = PipelineBroadcastExchangeOrderMode::UNORDERED;
    source_order = OrderPreservationType::NO_ORDER;
  }

  std::unique_ptr<PipelineBroadcastExchangeLocalState> GetLocalState(
    ClientContext& context, idx_t producer_base_batch_index) const;
  std::shared_ptr<PipelineBroadcastExchangeScanState> GetScanState() const;

  void SetProducerPipelines(
    std::span<const std::shared_ptr<Pipeline>> pipelines);
  idx_t RegisterConsumer();
  bool CanRegisterDirectConsumer(Pipeline& pipeline) const;
  bool FeedsRowsInOrder() const;
  void SelectDirectConsumer(Pipeline& pipeline, idx_t consumer_idx);
  std::vector<std::reference_wrapper<Pipeline>> GetProducerPipelines() const;
  void SelectBufferedConsumer(idx_t consumer_idx,
                              PipelineBroadcastExchangeScanMode scan_mode);
  void SelectMaterializedConsumer(idx_t consumer_idx);
  void DemoteBufferedConsumerToMaterialized(idx_t consumer_idx);
  void ResetConsumerRegistrations();
  void Reset();
  void SetLogOperator(const PhysicalOperator& op);

  SinkResultType Push(DataChunk& chunk,
                      PipelineBroadcastExchangeLocalState& lstate,
                      const SourcePartitionInfo& partition_info,
                      const InterruptState& interrupt_state);
  SinkNextBatchType NextBatch(PipelineBroadcastExchangeLocalState& lstate,
                              const SourcePartitionInfo& partition_info,
                              const InterruptState& interrupt_state);
  SinkNextBatchType UpdateMinBatchIndex(
    PipelineBroadcastExchangeLocalState& lstate,
    const SourcePartitionInfo& partition_info,
    const InterruptState& interrupt_state);
  SinkCombineResultType FinishLocal(PipelineBroadcastExchangeLocalState& lstate,
                                    const SourcePartitionInfo& partition_info,
                                    const InterruptState& interrupt_state);
  void Finish();
  void FinishDirectConsumers();
  void Cancel();

  SourceResultType Scan(idx_t consumer_idx, DataChunk& chunk,
                        PipelineBroadcastExchangeScanState& scan_state,
                        optional_idx& batch_index,
                        SourceBatchIndexState& batch_index_state,
                        const InterruptState& interrupt_state);
  void FinishScan(idx_t consumer_idx,
                  PipelineBroadcastExchangeScanState& scan_state);
  void UnregisterConsumer(idx_t consumer_idx);

  ProgressData ScanProgress(idx_t consumer_idx,
                            idx_t estimated_cardinality) const;
  ProgressData SinkProgress(const ProgressData& source_progress,
                            idx_t estimated_cardinality) const;
  idx_t MaxThreads() const;
  idx_t RegisteredConsumerCount() const;
  PipelineBroadcastExchangeConsumerMode GetConsumerMode(
    idx_t consumer_idx) const;
  PipelineBroadcastExchangeScanMode GetConsumerScanMode(
    idx_t consumer_idx) const;
  PipelineBroadcastExchangeConsumerSummary GetConsumerSummary() const;

 private:
  friend class PipelineBroadcastExchangeScanState;

  struct ChunkPool;
  struct BroadcastSpool;
  struct BroadcastSpoolReader;
  struct AppendReservation;
  struct SpoolReadReservation;
  struct BufferedChunk;
  struct BufferState;

  enum class ConsumerLifecycle : uint8_t {
    ACTIVE,
    INACTIVE,
  };
  enum class ProducerState : uint8_t {
    ACTIVE,
    FINISHED,
    CANCELLED,
  };
  enum class AppendReservationState : uint8_t {
    IDLE,
    RESERVED,
  };
  enum class WatermarkState : uint8_t {
    BELOW_HIGH_WATERMARK,
    ABOVE_HIGH_WATERMARK,
  };
  enum class ReaderWakeMode : uint8_t {
    DATA_AVAILABLE,
    ALL,
  };
  enum class WriterWakeMode : uint8_t {
    LOW_WATERMARK,
    FORCE,
  };
  enum class AppendAdmission : uint8_t {
    READY,
    BLOCKED,
    UNCONSUMED,
    CANCELLED,
  };
  enum class BufferedPushState : uint8_t {
    NOT_REQUIRED,
    APPENDED,
    STAGED,
    BLOCKED,
    UNCONSUMED,
    CANCELLED,
  };
  enum class ExchangeLogEvent : uint8_t {
    SPOOL_CREATED,
    HIGH_WATERMARK_BLOCKED,
    LOW_WATERMARK_WAKE,
    CONSUMER_UNREGISTERED,
  };

  struct ExchangeLogEntry {
    ExchangeLogEvent event;
    idx_t consumer_count;
    idx_t buffered_chunks;
  };

  struct ConsumerState {
    ConsumerState();
    ~ConsumerState();
    ConsumerState(ConsumerState&& other) noexcept;
    ConsumerState(const ConsumerState& other) = delete;
    ConsumerState& operator=(const ConsumerState& other) = delete;

    idx_t position = 0;
    idx_t next_batch_sequence = 0;
    //! Lower bound for idle scan tasks after earlier ranges have all been
    //! claimed
    idx_t batch_index_floor = DConstants::INVALID_INDEX;
    idx_t rows_read = 0;
    PipelineBroadcastExchangeConsumerMode mode =
      PipelineBroadcastExchangeConsumerMode::UNRESOLVED;
    PipelineBroadcastExchangeScanMode scan_mode =
      PipelineBroadcastExchangeScanMode::CHUNK;
    ConsumerLifecycle lifecycle = ConsumerLifecycle::ACTIVE;
    bool exhausted = false;
    std::set<idx_t> in_flight_reads;
    //! Claimed batch sequence to next unread chunk position
    std::map<idx_t, idx_t> active_batch_positions;
  };

 public:
  ~PipelineBroadcastExchange();

 private:
  BufferedPushState Append(DataChunk& chunk, idx_t batch_index,
                           idx_t min_batch_index,
                           const InterruptState& interrupt_state);
  BufferedPushState FlushReadyBatches(idx_t min_batch_index,
                                      const InterruptState& interrupt_state);
  SinkResultType CompletePush(DataChunk& chunk,
                              PipelineBroadcastExchangeLocalState& lstate,
                              BufferedPushState buffered_state);
  void RecordProducedRows(idx_t count) {
    produced_rows.fetch_add(count, std::memory_order_relaxed);
  }
  void ResetExchangeStateLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void ResetConsumerReadStateLocked(ConsumerState& consumer, idx_t position)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void ResetConsumerRegistrationLocked(ConsumerState& consumer)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void ResetConsumerExecutionLocked(ConsumerState& consumer)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void DeactivateConsumerLocked(ConsumerState& consumer, idx_t position)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  PipelineBroadcastExchangeConsumerSummary GetConsumerSummaryLocked() const
    ABSL_SHARED_LOCKS_REQUIRED(lock);
  AppendAdmission PrepareAppendLocked(
    const InterruptState& interrupt_state,
    std::vector<ExchangeLogEntry>& log_entries)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  AppendAdmission ReserveAppendLocked(
    idx_t batch_index, const InterruptState& interrupt_state,
    AppendReservation& reservation, std::vector<ExchangeLogEntry>& log_entries)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  AppendAdmission PrepareStageLocked(idx_t batch_index,
                                     const InterruptState& interrupt_state,
                                     std::vector<ExchangeLogEntry>& log_entries)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  BufferedPushState CompleteAppendLocked(
    const AppendReservation& reservation, std::shared_ptr<DataChunk> copy,
    idx_t row_count, bool record_produced_rows,
    std::vector<InterruptState>& readers,
    std::vector<InterruptState>& appenders,
    std::vector<ExchangeLogEntry>& log_entries)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void AbortAppendReservation(std::vector<InterruptState>& readers,
                              std::vector<InterruptState>& writers,
                              std::vector<InterruptState>& appenders)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  SourceResultType ReserveScanLocked(
    idx_t consumer_idx, const InterruptState& interrupt_state,
    PipelineBroadcastExchangeScanState& scan_state,
    std::shared_ptr<DataChunk>& next_chunk, optional_idx& batch_index,
    SourceBatchIndexState& batch_index_state, SpoolReadReservation& spool_read,
    std::vector<InterruptState>& readers, std::vector<InterruptState>& writers,
    std::vector<ExchangeLogEntry>& log_entries)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  SourceResultType ReserveBatchScanLocked(
    idx_t consumer_idx, const InterruptState& interrupt_state,
    PipelineBroadcastExchangeScanState& scan_state,
    std::shared_ptr<DataChunk>& next_chunk, optional_idx& batch_index,
    SourceBatchIndexState& batch_index_state, SpoolReadReservation& spool_read,
    std::vector<InterruptState>& readers, std::vector<InterruptState>& writers,
    std::vector<ExchangeLogEntry>& log_entries)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void CompleteSpoolReadLocked(idx_t consumer_idx,
                               const SpoolReadReservation& spool_read,
                               DataChunk& chunk,
                               std::vector<InterruptState>& readers,
                               std::vector<InterruptState>& writers,
                               std::vector<ExchangeLogEntry>& log_entries)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  idx_t GetConsumerBatchFloorLocked(const ConsumerState& consumer) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  bool ShouldStopProducerLocked() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  bool ShouldThrottleProducerLocked() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  bool ShouldCreateSharedSpoolLocked() const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void CreateSharedSpoolLocked(std::vector<ExchangeLogEntry>& log_entries)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void RetireChunksLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void TryReleaseBufferedStorageLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void DeactivateAllConsumersLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void WakeReadersLocked(std::vector<InterruptState>& readers,
                         ReaderWakeMode mode = ReaderWakeMode::ALL)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void WakeWritersLocked(std::vector<InterruptState>& writers,
                         std::vector<ExchangeLogEntry>& log_entries,
                         WriterWakeMode mode = WriterWakeMode::LOW_WATERMARK)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void WakeAppendersLocked(std::vector<InterruptState>& appenders)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void LogTransitions(std::span<const ExchangeLogEntry> log_entries) const;

 private:
  ClientContext& context;
  std::vector<LogicalType> types;
  idx_t max_threads;
  std::vector<std::reference_wrapper<Pipeline>> producer_pipelines;
  std::unique_ptr<BufferState> buffer;

  mutable absl::Mutex lock;
  std::vector<ConsumerState> consumers;
  std::vector<std::reference_wrapper<Pipeline>> direct_pipelines;
  //! Readers waiting for data in the shared stream or their claimed batch
  std::vector<InterruptState> blocked_readers;
  //! Batch readers waiting for a new range to claim
  std::vector<InterruptState> blocked_batch_claim_readers;
  std::vector<InterruptState> blocked_writers;
  std::vector<InterruptState> blocked_appenders;
  AppendReservationState append_reservation_state ABSL_GUARDED_BY(lock) =
    AppendReservationState::IDLE;
  PipelineBroadcastExchangeCompletionMode completion_mode;
  PipelineBroadcastExchangeOrderMode order_mode;
  OrderPreservationType source_order;
  PipelineBroadcastExchangeBufferMode buffer_mode;
  idx_t active_consumers = 0;
  bool has_batch_scan_consumer ABSL_GUARDED_BY(lock) = false;
  ProducerState producer_state = ProducerState::ACTIVE;
  WatermarkState watermark_state = WatermarkState::BELOW_HIGH_WATERMARK;
  std::atomic<idx_t> produced_rows{0};
  optional_ptr<const PhysicalOperator> log_operator;
};

}  // namespace duckdb
