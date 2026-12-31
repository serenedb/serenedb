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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <span>

#include "common/xxhash.h"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/formats/parquet/fixed_bytes.hpp"
#include "server/formats/parquet/interval.hpp"
#include "server/formats/parquet/timestamp.hpp"
#include "server/formats/parquet/writer/stats.hpp"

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
  static void HandleStats(ColumnWriterStatistics*, std::span<const TGT>) {}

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
    return std::make_unique<NumericStatisticsState<SRC, TGT>>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats,
                          std::span<const TGT> values) {
    downCast<MinMaxStatistics<TGT>>(*stats).Update(values);
  }
};

struct FloatingPointOperator : public ParquetCastOperator {
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<FloatingPointStatisticsState<SRC, TGT>>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats,
                          std::span<const TGT> values) {
    auto& numeric_stats =
      downCast<FloatingPointStatisticsState<SRC, TGT>>(*stats);
    numeric_stats.nan_count += absl::c_count_if(values, Value::IsNan<TGT>);
    numeric_stats.Update(values);
  }
};

struct ParquetTimestampSOperator : public ParquetCastOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return Timestamp::FromEpochSecondsPossiblyInfinite(input).value;
  }
};

template<timestamp_t (*CONVERT)(int64_t)>
struct ParquetInt96Operator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return TimestampToImpalaTimestamp(CONVERT(input));
  }
};

template<typename STATS>
struct ParquetBytesOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return input;
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats,
                          std::span<const TGT> values) {
    auto& byte_stats = downCast<STATS>(*stats);
    for (const auto& value : values) {
      byte_stats.Update(value);
    }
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

struct ParquetGeometryOperator
  : public ParquetBytesOperator<GeoStatisticsState> {
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<GeoStatisticsState>();
  }
};

struct ParquetBlobOperator
  : public ParquetBytesOperator<StringStatisticsState> {
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<StringStatisticsState>(LogicalTypeId::BLOB);
  }
};

struct ParquetStringOperator
  : public ParquetBytesOperator<StringStatisticsState> {
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<StringStatisticsState>();
  }
};

struct ParquetIntervalOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    if (input.days < 0 || input.months < 0 || input.micros < 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Parquet files do not support negative intervals"));
    }
    TGT result;
    ParquetIntervalUtils::Encode(input, result.bytes);
    return result;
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

template<typename OP>
struct ParquetWideOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<WideStatistics<OP, TGT>>();
  }

  template<typename SRC, typename TGT>
  static void HandleStats(ColumnWriterStatistics* stats,
                          std::span<const TGT> values) {
    downCast<WideStatistics<OP, TGT>>(*stats).Update(values);
  }
};

struct ParquetUUIDOperator : public ParquetWideOperator<ParquetUUIDOperator> {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    TGT result;
    BaseUUID::ToBlob(input, result.bytes);
    return result;
  }

  static hugeint_t FromBytes(const_data_ptr_t bytes) {
    return BaseUUID::FromBlob(bytes);
  }
};

struct ParquetDecimalOperator
  : public ParquetWideOperator<ParquetDecimalOperator> {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    TGT result;
    Decimal::EncodeBigEndian(input, sizeof(result.bytes), result.bytes);
    return result;
  }

  static hugeint_t FromBytes(const_data_ptr_t bytes) {
    return {static_cast<int64_t>(absl::big_endian::Load64(bytes)),
            absl::big_endian::Load64(bytes + sizeof(uint64_t))};
  }
};

struct ParquetTimeTZOperator : public ParquetCastOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return Time::NormalizeTimeTZ(input).value;
  }

  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<NumericStatisticsState<TGT, TGT>>();
  }
};

struct ParquetHugeintOperator : public BaseParquetOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    if constexpr (std::is_same_v<SRC, hugeint_t>) {
      return Hugeint::Cast<double>(input);
    } else {
      return Uhugeint::Cast<double>(input);
    }
  }

  template<typename SRC, typename TGT>
  static std::unique_ptr<ColumnWriterStatistics> InitializeStats() {
    return std::make_unique<ColumnWriterStatistics>();
  }
};

}  // namespace duckdb
