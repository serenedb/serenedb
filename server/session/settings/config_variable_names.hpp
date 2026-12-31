////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#pragma once

#include <string_view>

namespace sdb {

inline constexpr std::string_view kRowGroupSizeSetting = "row_group_size";
inline constexpr std::string_view kDefaultTableCompressionSetting =
  "default_table_compression";
inline constexpr std::string_view kReindexIntervalSetting = "reindex_interval";
inline constexpr std::string_view kCompactionIntervalSetting =
  "compaction_interval";
inline constexpr std::string_view kSegmentMemoryMaxSetting =
  "segment_memory_max";
inline constexpr std::string_view kObjectCacheSizeSetting =
  "sdb_object_cache_size";
inline constexpr std::string_view kSearchBackfillGroupBytesSetting =
  "search_backfill_group_bytes";
inline constexpr std::string_view kOptimizeTopKSetting = "optimize_top_k";
inline constexpr std::string_view kSegmentDocsMaxSetting = "segment_docs_max";
inline constexpr std::string_view kCompactionThreadsSetting =
  "compaction_threads";
inline constexpr std::string_view kCompactionMaxMergesSetting =
  "compaction_max_merges";
inline constexpr std::string_view kSdbMergesHistorySizeSetting =
  "sdb_merges_history_size";
inline constexpr std::string_view kCompactionMaxSegmentsSetting =
  "compaction_max_segments";
inline constexpr std::string_view kCompactionMaxSegmentsBytesSetting =
  "compaction_max_segments_bytes";
inline constexpr std::string_view kCompactionFloorSegmentBytesSetting =
  "compaction_floor_segment_bytes";
inline constexpr std::string_view kWalReceiverTimeoutSetting =
  "wal_receiver_timeout";
inline constexpr std::string_view kWalReceiverStatusIntervalSetting =
  "wal_receiver_status_interval";
inline constexpr std::string_view kWalRetrieveRetryIntervalSetting =
  "wal_retrieve_retry_interval";
inline constexpr std::string_view kMaxSyncWorkersPerSubscriptionSetting =
  "max_sync_workers_per_subscription";
inline constexpr std::string_view kMaxLogicalReplicationWorkersSetting =
  "max_logical_replication_workers";
inline constexpr std::string_view kMaxWalSizeSetting = "max_wal_size";
inline constexpr std::string_view kDefaultTablespaceSetting =
  "default_tablespace";

}  // namespace sdb
