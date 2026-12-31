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

#include "iresearch/types/statistics/list.hpp"

#include <ranges>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

template<typename TYPE>
static constexpr StatisticsType ELEMENT_STATS =
  std::is_same_v<TYPE, ListType> ? StatisticsType::LIST_STATS
                                 : StatisticsType::ARRAY_STATS;

template<typename TYPE>
void ElementStats<TYPE>::Construct(BaseStatistics& stats) {
  stats.child_stats = std::unique_ptr<BaseStatistics[]>(new BaseStatistics[1]);
  BaseStatistics::Construct(stats.child_stats[0],
                            TYPE::GetChildType(stats.GetType()));
}

template<typename TYPE>
BaseStatistics ElementStats<TYPE>::CreateUnknown(LogicalType type) {
  auto child_stats = BaseStatistics::CreateUnknown(TYPE::GetChildType(type));
  auto result =
    BaseStatistics::FromChildStats(std::move(type), {&child_stats, 1});
  result.InitializeUnknown();
  return result;
}

template<typename TYPE>
BaseStatistics ElementStats<TYPE>::CreateEmpty(LogicalType type) {
  auto child_stats = BaseStatistics::CreateEmpty(TYPE::GetChildType(type));
  auto result =
    BaseStatistics::FromChildStats(std::move(type), {&child_stats, 1});
  result.InitializeEmpty();
  return result;
}

template<typename TYPE>
BaseStatistics ElementStats<TYPE>::FromConstant(const Value& input) {
  using ElementsValue =
    std::conditional_t<std::is_same_v<TYPE, ListType>, ListValue, ArrayValue>;
  if (input.IsNull() || ElementsValue::GetChildren(input).empty()) {
    return CreateEmpty(input.type());
  }
  const auto& elements = ElementsValue::GetChildren(input);
  auto child_stats = BaseStatistics::FromConstant(elements.front());
  for (const auto& element : elements | std::views::drop(1)) {
    child_stats.Merge(BaseStatistics::FromConstant(element));
  }
  child_stats.SetDistinctCount(0);
  auto result = BaseStatistics::FromChildStats(input.type(), {&child_stats, 1});
  result.InitializeEmpty();
  return result;
}

template<typename TYPE>
void ElementStats<TYPE>::Copy(BaseStatistics& stats,
                              const BaseStatistics& other) {
  D_ASSERT(stats.child_stats);
  D_ASSERT(other.child_stats);
  stats.child_stats[0].Copy(other.child_stats[0]);
}

template<typename TYPE>
const BaseStatistics& ElementStats<TYPE>::GetChildStats(
  const BaseStatistics& stats) {
  if (stats.GetStatsType() != ELEMENT_STATS<TYPE>) {
    constexpr bool kIsList = std::is_same_v<TYPE, ListType>;
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("GetChildStats called on stats that is not ",
                            kIsList ? "a list" : "an array"));
  }
  D_ASSERT(stats.child_stats);
  return stats.child_stats[0];
}

template<typename TYPE>
BaseStatistics& ElementStats<TYPE>::GetChildStats(BaseStatistics& stats) {
  return const_cast<BaseStatistics&>(GetChildStats(std::as_const(stats)));
}

template<typename TYPE>
void ElementStats<TYPE>::SetChildStats(
  BaseStatistics& stats, std::unique_ptr<BaseStatistics> new_stats) {
  if (!new_stats) {
    stats.child_stats[0] =
      BaseStatistics::CreateUnknown(TYPE::GetChildType(stats.GetType()));
  } else {
    stats.child_stats[0].Copy(*new_stats);
  }
}

template<typename TYPE>
void ElementStats<TYPE>::Merge(BaseStatistics& stats,
                               const BaseStatistics& other,
                               StatsMergeType merge_type) {
  if (other.GetType().id() == LogicalTypeId::VALIDITY) {
    return;
  }

  auto& child_stats = GetChildStats(stats);
  auto& other_child_stats = GetChildStats(other);
  child_stats.Merge(other_child_stats, merge_type);
}

template<typename TYPE>
void ElementStats<TYPE>::Serialize(const BaseStatistics& stats,
                                   Serializer& serializer) {
  auto& child_stats = GetChildStats(stats);
  serializer.WriteProperty(200, "child_stats", child_stats);
}

template<typename TYPE>
void ElementStats<TYPE>::Deserialize(Deserializer& deserializer,
                                     BaseStatistics& base) {
  auto& type = base.GetType();
  D_ASSERT(base.GetStatsType() == ELEMENT_STATS<TYPE>);
  auto& child_type = TYPE::GetChildType(type);

  // Push the logical type of the child type to the deserialization context
  deserializer.Set<const LogicalType&>(child_type);
  base.child_stats[0].Copy(
    deserializer.ReadProperty<BaseStatistics>(200, "child_stats"));
  deserializer.Unset<LogicalType>();
}

template<typename TYPE>
child_list_t<Value> ElementStats<TYPE>::ToStruct(const BaseStatistics& stats) {
  auto& child_stats = GetChildStats(stats);
  child_list_t<Value> result;
  result.emplace_back("child_stats", child_stats.ToStruct());
  return result;
}

template struct ElementStats<ListType>;
template struct ElementStats<ArrayType>;

void ListStats::Verify(const BaseStatistics& stats, const Vector& vector,
                       const SelectionVector& sel, idx_t count) {
  auto& child_stats = ListStats::GetChildStats(stats);
  const auto& child_entry = ListVector::GetChild(vector);
  auto entries = vector.Values<list_entry_t>();

  idx_t total_list_count = 0;
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    auto entry = entries[idx];
    if (entry.IsValid()) {
      total_list_count += entry.GetValue().length;
    }
  }
  SelectionVector list_sel(total_list_count);
  idx_t list_count = 0;
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    auto entry = entries[idx];
    if (entry.IsValid()) {
      auto list = entry.GetValue();
      for (idx_t list_idx = 0; list_idx < list.length; list_idx++) {
        list_sel.set_index(list_count++, list.offset + list_idx);
      }
    }
  }

  child_stats.Verify(child_entry, list_sel, list_count);
}

}  // namespace duckdb
