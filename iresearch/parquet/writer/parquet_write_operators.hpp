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

#include "common/xxhash.h"
#include "iresearch/common/serializer/write_stream.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/uhugeint.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/parquet/parquet_interval.hpp"
#include "iresearch/parquet/parquet_timestamp.hpp"
#include "iresearch/parquet/writer/parquet_write_stats.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct BaseParquetOperator {
  template<typename SRC, typename TGT>
  static void WriteToStream(const TGT& input, WriteStream& ser) {
    ser.WriteData(const_data_ptr_cast(&input), sizeof(TGT));
  }

  template<typename SRC, typename TGT>
  static constexpr idx_t WriteSize(const TGT& input) {
    return sizeof(TGT);
  }

  template<typename SRC, typename TGT>
  static uint64_t XXHash64(const TGT& target_value) {
    return XXH64(&target_value, sizeof(target_value), 0);
  }

  template<typename SRC, typename TGT>
  static idx_t BloomFilterEntriesPerValue() {
    return 1;
  }

  template<typename SRC, typename TGT>
  static std::optional<uint64_t> GetExtraBloomFilterHash(const SRC&,
                                                         const TGT&) {
    return std::nullopt;
  }

  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return nullptr;
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats, TGT target_value) {}

  template<typename SRC, typename TGT>
  static idx_t GetRowSize(const Vector&, idx_t) {
    return sizeof(TGT);
  }
};

struct ParquetCastOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return TGT(input);
  }
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<
      NumericStatisticsState<SRC, TGT, BaseParquetOperator>>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats, TGT target_value) {
    auto& numeric_stats =
      downCast<NumericStatisticsState<SRC, TGT, BaseParquetOperator>>(*stats);
    if (LessThan::Operation(target_value, numeric_stats.min)) {
      numeric_stats.min = target_value;
    }
    if (GreaterThan::Operation(target_value, numeric_stats.max)) {
      numeric_stats.max = target_value;
    }
  }
};

struct FloatingPointOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return TGT(input);
  }

  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<
      FloatingPointStatisticsState<SRC, TGT, BaseParquetOperator>>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats, TGT target_value) {
    auto& numeric_stats =
      downCast<FloatingPointStatisticsState<SRC, TGT, BaseParquetOperator>>(
        *stats);
    if (Value::IsNan(target_value)) {
      numeric_stats.nan_count++;
      return;
    }
    if (LessThan::Operation(target_value, numeric_stats.min)) {
      numeric_stats.min = target_value;
    }
    if (GreaterThan::Operation(target_value, numeric_stats.max)) {
      numeric_stats.max = target_value;
    }
  }
};

struct ParquetTimestampNSOperator : public ParquetCastOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return TGT(input);
  }
};

struct ParquetTimestampSOperator : public ParquetCastOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return Timestamp::FromEpochSecondsPossiblyInfinite(input).value;
  }
};

struct ParquetTimestampInt96Operator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    timestamp_t ts(input);
    return TimestampToImpalaTimestamp(ts);
  }
};

struct ParquetTimestampSInt96Operator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    auto ts = Timestamp::FromEpochSecondsPossiblyInfinite(input);
    return TimestampToImpalaTimestamp(ts);
  }
};

struct ParquetTimestampMSInt96Operator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    auto ts = Timestamp::FromEpochMsPossiblyInfinite(input);
    return TimestampToImpalaTimestamp(ts);
  }
};

struct ParquetTimestampNSInt96Operator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    auto ts = Timestamp::FromEpochNanoSecondsPossiblyInfinite(input);
    return TimestampToImpalaTimestamp(ts);
  }
};

// We will need a different operator for GEOGRAPHY later, so we define a base
// geo operator
struct ParquetBaseGeoOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return input;
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats, TGT target_value) {
    auto& geo_stats = downCast<GeoStatisticsState>(*stats);
    geo_stats.Update(target_value);
  }

  template<typename SRC, typename TGT>
  static void WriteToStream(const TGT& target_value, WriteStream& ser) {
    ser.Write<uint32_t>(target_value.GetSize());
    ser.WriteData(const_data_ptr_cast(target_value.GetData()),
                  target_value.GetSize());
  }

  template<typename SRC, typename TGT>
  static idx_t WriteSize(const TGT& target_value) {
    return sizeof(uint32_t) + target_value.GetSize();
  }

  template<typename SRC, typename TGT>
  static uint64_t XXHash64(const TGT& target_value) {
    return XXH64(target_value.GetData(), target_value.GetSize(), 0);
  }

  template<typename SRC, typename TGT>
  static idx_t GetRowSize(const Vector& vector, idx_t index) {
    // This needs to add the 4 bytes (just like WriteSize) otherwise we
    // underestimate and we have to realloc This seriously harms performance,
    // mostly by making it very inconsistent (see internal issue #4990)
    return sizeof(uint32_t) +
           FlatVector::GetData<string_t>(vector)[index].GetSize();
  }
};

struct ParquetGeometryOperator : public ParquetBaseGeoOperator {
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<GeoStatisticsState>();
  }
};

struct ParquetBaseStringOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return input;
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats, TGT target_value) {
    auto& string_stats = downCast<StringStatisticsState>(*stats);
    string_stats.Update(target_value);
  }

  template<typename SRC, typename TGT>
  static void WriteToStream(const TGT& target_value, WriteStream& ser) {
    ser.Write<uint32_t>(target_value.GetSize());
    ser.WriteData(const_data_ptr_cast(target_value.GetData()),
                  target_value.GetSize());
  }

  template<typename SRC, typename TGT>
  static idx_t WriteSize(const TGT& target_value) {
    return sizeof(uint32_t) + target_value.GetSize();
  }

  template<typename SRC, typename TGT>
  static uint64_t XXHash64(const TGT& target_value) {
    return XXH64(target_value.GetData(), target_value.GetSize(), 0);
  }

  template<typename SRC, typename TGT>
  static idx_t GetRowSize(const Vector& vector, idx_t index) {
    // This needs to add the 4 bytes (just like WriteSize) otherwise we
    // underestimate and we have to realloc This seriously harms performance,
    // mostly by making it very inconsistent (see internal issue #4990)
    return sizeof(uint32_t) +
           FlatVector::GetData<string_t>(vector)[index].GetSize();
  }
};

struct ParquetBlobOperator : public ParquetBaseStringOperator {
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<StringStatisticsState>(LogicalTypeId::BLOB);
  }
};

struct ParquetStringOperator : public ParquetBaseStringOperator {
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<StringStatisticsState>();
  }
};

struct ParquetIntervalTargetType {
  static constexpr const idx_t PARQUET_INTERVAL_SIZE =
    ParquetIntervalUtils::PARQUET_INTERVAL_SIZE;
  data_t bytes[PARQUET_INTERVAL_SIZE];
};

struct ParquetIntervalOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    if (input.days < 0 || input.months < 0 || input.micros < 0) {
      throw NotImplementedException(
        "Parquet files do not support negative intervals");
    }
    TGT result;
    ParquetIntervalUtils::Encode(input, result.bytes);
    return result;
  }

  template<typename SRC, typename TGT>
  static void WriteToStream(const TGT& target_value, WriteStream& ser) {
    ser.WriteData(target_value.bytes,
                  ParquetIntervalTargetType::PARQUET_INTERVAL_SIZE);
  }

  template<typename SRC, typename TGT>
  static constexpr idx_t WriteSize(const TGT& target_value) {
    return ParquetIntervalTargetType::PARQUET_INTERVAL_SIZE;
  }

  template<typename SRC, typename TGT>
  static uint64_t XXHash64(const TGT& target_value) {
    return XXH64(target_value.bytes,
                 ParquetIntervalTargetType::PARQUET_INTERVAL_SIZE, 0);
  }

  template<typename SRC, typename TGT>
  static idx_t BloomFilterEntriesPerValue() {
    return 2;
  }

  template<typename SRC, typename TGT>
  static std::optional<uint64_t> GetExtraBloomFilterHash(
    const SRC& source_value, const TGT&) {
    // Preserve the Parquet plain-encoding hash and add the hash used by DuckDB
    // comparisons.
    return ParquetIntervalUtils::HashNormalized(source_value);
  }
};

struct ParquetUUIDOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    TGT result;
    // Use the utility function from BaseUUID
    BaseUUID::ToBlob(input, result.bytes);
    return result;
  }

  template<typename SRC, typename TGT>
  static void WriteToStream(const TGT& target_value, WriteStream& ser) {
    ser.WriteData(target_value.bytes, ParquetUUIDTargetType::PARQUET_UUID_SIZE);
  }

  template<typename SRC, typename TGT>
  static constexpr idx_t WriteSize(const TGT& target_value) {
    return ParquetUUIDTargetType::PARQUET_UUID_SIZE;
  }

  template<typename SRC, typename TGT>
  static uint64_t XXHash64(const TGT& target_value) {
    return XXH64(target_value.bytes, ParquetUUIDTargetType::PARQUET_UUID_SIZE,
                 0);
  }

  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<UUIDStatisticsState>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats_p, TGT target_value) {
    auto& stats = downCast<UUIDStatisticsState>(*stats_p);
    if (!stats.has_stats ||
        memcmp(target_value.bytes, stats.min.bytes,
               ParquetUUIDTargetType::PARQUET_UUID_SIZE) < 0) {
      stats.min = target_value;
    }
    if (!stats.has_stats ||
        memcmp(target_value.bytes, stats.max.bytes,
               ParquetUUIDTargetType::PARQUET_UUID_SIZE) > 0) {
      stats.max = target_value;
    }
    stats.has_stats = true;
  }
};

struct ParquetTimeTZOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return Time::NormalizeTimeTZ(input).value;
  }

  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<
      NumericStatisticsState<TGT, TGT, BaseParquetOperator>>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats, TGT target_value) {
    auto& numeric_stats =
      downCast<NumericStatisticsState<TGT, TGT, BaseParquetOperator>>(*stats);
    if (LessThan::Operation(target_value, numeric_stats.min)) {
      numeric_stats.min = target_value;
    }
    if (GreaterThan::Operation(target_value, numeric_stats.max)) {
      numeric_stats.max = target_value;
    }
  }
};

struct ParquetHugeintOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return Hugeint::Cast<double>(input);
  }

  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<ColumnWriterStatistics>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats, TGT target_value) {}
};

struct ParquetUhugeintOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return Uhugeint::Cast<double>(input);
  }

  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<ColumnWriterStatistics>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats, TGT target_value) {}
};

}  // namespace duckdb
