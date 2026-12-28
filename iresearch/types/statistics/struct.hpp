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

#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/merge_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

class BaseStatistics;
struct SelectionVector;
class Vector;
class Value;
struct StorageIndex;

struct StructStats {
  static void Construct(BaseStatistics& stats);
  static BaseStatistics CreateUnknown(LogicalType type);
  static BaseStatistics CreateEmpty(LogicalType type);

  static const BaseStatistics* GetChildStats(const BaseStatistics& stats);
  static const BaseStatistics& GetChildStats(const BaseStatistics& stats,
                                             idx_t i);
  static BaseStatistics& GetChildStats(BaseStatistics& stats, idx_t i);
  static void SetChildStats(BaseStatistics& stats, idx_t i,
                            const BaseStatistics& new_stats);
  static void SetChildStats(BaseStatistics& stats, idx_t i,
                            std::unique_ptr<BaseStatistics> new_stats);

  static void Serialize(const BaseStatistics& stats, Serializer& serializer);
  static void Deserialize(Deserializer& deserializer, BaseStatistics& base);

  static child_list_t<Value> ToStruct(const BaseStatistics& stats);

  static void Merge(BaseStatistics& stats, const BaseStatistics& other,
                    StatsMergeType merge_type = StatsMergeType::MERGE_STATS);
  static void Copy(BaseStatistics& stats, const BaseStatistics& other);
  static void Verify(const BaseStatistics& stats, const Vector& vector,
                     const SelectionVector& sel, idx_t count);

  static std::unique_ptr<BaseStatistics> PushdownExtract(
    const BaseStatistics& stats, const StorageIndex& index);
};

}  // namespace duckdb
