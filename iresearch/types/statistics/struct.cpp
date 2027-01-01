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

#include "iresearch/types/statistics/struct.hpp"

#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/storage_index.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

void StructStats::Construct(BaseStatistics& stats) {
  auto& child_types = StructType::GetChildTypes(stats.GetType());
  stats.child_stats =
    std::unique_ptr<BaseStatistics[]>(new BaseStatistics[child_types.size()]);
  for (idx_t i = 0; i < child_types.size(); i++) {
    BaseStatistics::Construct(stats.child_stats[i], child_types[i].second);
  }
}

BaseStatistics StructStats::CreateUnknown(LogicalType type) {
  auto& child_types = StructType::GetChildTypes(type);
  std::vector<BaseStatistics> child_stats;
  child_stats.reserve(child_types.size());
  for (auto& child_type : child_types) {
    child_stats.push_back(BaseStatistics::CreateUnknown(child_type.second));
  }
  auto result = BaseStatistics::FromChildStats(std::move(type), child_stats);
  result.InitializeUnknown();
  return result;
}

BaseStatistics StructStats::CreateEmpty(LogicalType type) {
  auto& child_types = StructType::GetChildTypes(type);
  std::vector<BaseStatistics> child_stats;
  child_stats.reserve(child_types.size());
  for (auto& child_type : child_types) {
    child_stats.push_back(BaseStatistics::CreateEmpty(child_type.second));
  }
  auto result = BaseStatistics::FromChildStats(std::move(type), child_stats);
  result.InitializeEmpty();
  return result;
}

const BaseStatistics* StructStats::GetChildStats(const BaseStatistics& stats) {
  if (stats.GetStatsType() != StatisticsType::STRUCT_STATS) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "Calling StructStats::GetChildStats on stats that is not a struct"));
  }
  return stats.child_stats.get();
}

const BaseStatistics& StructStats::GetChildStats(const BaseStatistics& stats,
                                                 idx_t i) {
  D_ASSERT(stats.GetStatsType() == StatisticsType::STRUCT_STATS);
  if (i >= StructType::GetChildCount(stats.GetType())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Calling StructStats::GetChildStats but there are "
                            "no stats for this index"));
  }
  return stats.child_stats[i];
}

BaseStatistics& StructStats::GetChildStats(BaseStatistics& stats, idx_t i) {
  D_ASSERT(stats.GetStatsType() == StatisticsType::STRUCT_STATS);
  if (i >= StructType::GetChildCount(stats.GetType())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Calling StructStats::GetChildStats but there are "
                            "no stats for this index"));
  }
  return stats.child_stats[i];
}

void StructStats::SetChildStats(BaseStatistics& stats, idx_t i,
                                const BaseStatistics& new_stats) {
  D_ASSERT(stats.GetStatsType() == StatisticsType::STRUCT_STATS);
  D_ASSERT(i < StructType::GetChildCount(stats.GetType()));
  stats.child_stats[i].Copy(new_stats);
}

void StructStats::SetChildStats(BaseStatistics& stats, idx_t i,
                                std::unique_ptr<BaseStatistics> new_stats) {
  D_ASSERT(stats.GetStatsType() == StatisticsType::STRUCT_STATS);
  if (!new_stats) {
    StructStats::SetChildStats(stats, i,
                               BaseStatistics::CreateUnknown(
                                 StructType::GetChildType(stats.GetType(), i)));
  } else {
    StructStats::SetChildStats(stats, i, *new_stats);
  }
}

void StructStats::Copy(BaseStatistics& stats, const BaseStatistics& other) {
  auto count = StructType::GetChildCount(stats.GetType());
  for (idx_t i = 0; i < count; i++) {
    stats.child_stats[i].Copy(other.child_stats[i]);
  }
}

void StructStats::Merge(BaseStatistics& stats, const BaseStatistics& other,
                        StatsMergeType merge_type) {
  if (other.GetType().id() == LogicalTypeId::VALIDITY) {
    return;
  }
  D_ASSERT(stats.GetType().id() == other.GetType().id());
  D_ASSERT(StructType::GetChildCount(stats.GetType()) ==
           StructType::GetChildCount(other.GetType()));
  auto child_count = StructType::GetChildCount(stats.GetType());
  for (idx_t i = 0; i < child_count; i++) {
    stats.child_stats[i].Merge(other.child_stats[i], merge_type);
  }
}

void StructStats::Serialize(const BaseStatistics& stats,
                            Serializer& serializer) {
  auto child_stats = StructStats::GetChildStats(stats);
  auto child_count = StructType::GetChildCount(stats.GetType());

  serializer.WriteList(200, "child_stats", child_count,
                       [&](Serializer::List& list, idx_t i) {
                         list.WriteElement(child_stats[i]);
                       });
}

void StructStats::Deserialize(Deserializer& deserializer,
                              BaseStatistics& base) {
  auto& type = base.GetType();
  D_ASSERT(type.InternalType() == PhysicalType::STRUCT);

  auto& child_types = StructType::GetChildTypes(type);

  deserializer.ReadList(
    200, "child_stats", [&](Deserializer::List& list, idx_t i) {
      deserializer.Set<const LogicalType&>(child_types[i].second);
      auto stat = list.ReadElement<BaseStatistics>();
      base.child_stats[i].Copy(stat);
      deserializer.Unset<LogicalType>();
    });
}

child_list_t<Value> StructStats::ToStruct(const BaseStatistics& stats) {
  child_list_t<Value> result;
  child_list_t<Value> child_info;
  auto& child_types = StructType::GetChildTypes(stats.GetType());
  for (idx_t i = 0; i < child_types.size(); i++) {
    child_info.emplace_back(child_types[i].first,
                            stats.child_stats[i].ToStruct());
  }
  result.emplace_back("child_stats", Value::STRUCT(std::move(child_info)));
  return result;
}

void StructStats::Verify(const BaseStatistics& stats, const Vector& vector,
                         const SelectionVector& sel, idx_t count) {
  const auto& child_entries = StructVector::GetEntries(vector);
  for (idx_t i = 0; i < child_entries.size(); i++) {
    stats.child_stats[i].Verify(child_entries[i], sel, count, true);
  }
}

std::unique_ptr<BaseStatistics> StructStats::PushdownExtract(
  const BaseStatistics& stats, const StorageIndex& index) {
  D_ASSERT(index.GetPrimaryIndex() < StructType::GetChildCount(stats.type));
  auto child_index = index.GetPrimaryIndex();
  auto& child_types = StructType::GetChildTypes(stats.type);

  auto& child_stats = GetChildStats(stats, child_index);
  auto& child_type = child_types[child_index].second;

  auto& child_indexes = index.GetChildIndexes();
  if (child_indexes.empty()) {
    D_ASSERT(child_stats.type == child_type);
    if (index.GetType() != child_type) {
      //! FIXME: support try_cast
      return CastStatistics::TryPropagate(child_stats, child_type,
                                          index.GetType());
    } else {
      return child_stats.ToUnique();
    }
  } else {
    D_ASSERT(child_indexes.size() == 1);
    auto& child_index = child_indexes[0];
    return child_stats.PushdownExtract(child_index);
  }
}

}  // namespace duckdb
