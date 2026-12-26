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

#include "iresearch/storage/statistics/base_statistics.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/function/variant/variant_shredding.hpp"
#include "iresearch/storage/statistics/array_stats.hpp"
#include "iresearch/storage/statistics/list_stats.hpp"
#include "iresearch/storage/statistics/struct_stats.hpp"

namespace duckdb {

BaseStatistics::BaseStatistics()
  : type(LogicalType::INVALID),
    has_null(false),
    has_no_null(false),
    has_total(false),
    null_count(0),
    distinct_count(0) {
  static_assert(sizeof(BaseStatistics) == 120);
  memset(&stats_union, 0, sizeof(stats_union));
}

BaseStatistics::BaseStatistics(LogicalType type) {
  Construct(*this, std::move(type));
}

BaseStatistics BaseStatistics::FromChildStats(
  LogicalType type, std::span<BaseStatistics> child_stats) {
  BaseStatistics result;
  result.type = std::move(type);
  result.child_stats =
    std::unique_ptr<BaseStatistics[]>(new BaseStatistics[child_stats.size()]);
  for (idx_t i = 0; i < child_stats.size(); i++) {
    result.child_stats[i] = std::move(child_stats[i]);
  }
  return result;
}

void BaseStatistics::Construct(BaseStatistics& stats, LogicalType type) {
  stats.has_null = false;
  stats.has_no_null = false;
  stats.has_total = false;
  stats.null_count = 0;
  stats.distinct_count = 0;
  memset(&stats.stats_union, 0, sizeof(stats.stats_union));
  stats.type = std::move(type);
  switch (GetStatsType(stats.type)) {
    case StatisticsType::LIST_STATS:
      ListStats::Construct(stats);
      break;
    case StatisticsType::STRUCT_STATS:
      StructStats::Construct(stats);
      break;
    case StatisticsType::ARRAY_STATS:
      ArrayStats::Construct(stats);
      break;
    case StatisticsType::VARIANT_STATS:
      VariantStats::Construct(stats);
      break;
    default:
      break;
  }
}

BaseStatistics::~BaseStatistics() = default;

BaseStatistics::BaseStatistics(BaseStatistics&& other) noexcept {
  std::swap(type, other.type);
  CopyBase(other);
  has_total = other.has_total;
  stats_union = other.stats_union;
  std::swap(extra_data, other.extra_data);
  std::swap(child_stats, other.child_stats);
}

BaseStatistics& BaseStatistics::operator=(BaseStatistics&& other) noexcept {
  std::swap(type, other.type);
  CopyBase(other);
  has_total = other.has_total;
  stats_union = other.stats_union;
  std::swap(extra_data, other.extra_data);
  std::swap(child_stats, other.child_stats);
  return *this;
}

StatisticsType BaseStatistics::GetStatsType(const LogicalType& type) {
  if (type.id() == LogicalTypeId::SQLNULL) {
    return StatisticsType::BASE_STATS;
  }
  if (type.id() == LogicalTypeId::GEOMETRY) {
    return StatisticsType::GEOMETRY_STATS;
  }
  if (type.id() == LogicalTypeId::VARIANT) {
    return StatisticsType::VARIANT_STATS;
  }
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
    case PhysicalType::INT16:
    case PhysicalType::INT32:
    case PhysicalType::INT64:
    case PhysicalType::UINT8:
    case PhysicalType::UINT16:
    case PhysicalType::UINT32:
    case PhysicalType::UINT64:
    case PhysicalType::INT128:
    case PhysicalType::UINT128:
    case PhysicalType::FLOAT:
    case PhysicalType::DOUBLE:
    case PhysicalType::INTERVAL:
      return StatisticsType::NUMERIC_STATS;
    case PhysicalType::VARCHAR:
      return StatisticsType::STRING_STATS;
    case PhysicalType::STRUCT:
      return StatisticsType::STRUCT_STATS;
    case PhysicalType::LIST:
      return StatisticsType::LIST_STATS;
    case PhysicalType::ARRAY:
      return StatisticsType::ARRAY_STATS;
    case PhysicalType::BIT:
    default:
      return StatisticsType::BASE_STATS;
  }
}

StatisticsType BaseStatistics::GetStatsType() const {
  return GetStatsType(GetType());
}

void BaseStatistics::InitializeUnknown() {
  has_null = true;
  has_no_null = true;
}

void BaseStatistics::InitializeEmpty() {
  has_null = false;
  has_no_null = false;
}

bool BaseStatistics::CanHaveNull() const { return has_null; }

bool BaseStatistics::CanHaveNoNull() const { return has_no_null; }

static bool IsConstantType(const PhysicalType physical_type) {
  switch (physical_type) {
    case PhysicalType::BIT:
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
    case PhysicalType::INT16:
    case PhysicalType::INT32:
    case PhysicalType::INT64:
    case PhysicalType::UINT8:
    case PhysicalType::UINT16:
    case PhysicalType::UINT32:
    case PhysicalType::UINT64:
    case PhysicalType::INT128:
    case PhysicalType::UINT128:
    case PhysicalType::FLOAT:
    case PhysicalType::DOUBLE:
      return true;
    default:
      return false;
  }
}

bool BaseStatistics::IsConstant() const {
  if (type.id() == LogicalTypeId::VALIDITY) {
    // validity mask
    if (CanHaveNull() && !CanHaveNoNull()) {
      return true;
    }
    if (!CanHaveNull() && CanHaveNoNull()) {
      return true;
    }
    return false;
  }
  switch (GetStatsType()) {
    case StatisticsType::NUMERIC_STATS:
      return IsConstantType(type.InternalType()) &&
             NumericStats::IsConstant(*this);
    default:
      break;
  }
  return false;
}

void BaseStatistics::SetNullCount(idx_t count) {
  has_null = count != 0;
  null_count = count;
}

StatsTotal BaseStatistics::TotalOf(const LogicalType& type) {
  if (type.id() == LogicalTypeId::DECIMAL ||
      (type.IsIntegral() && type.id() != LogicalTypeId::UHUGEINT)) {
    return StatsTotal::VALUES;
  }
  return GetStatsType(type) == StatisticsType::STRING_STATS ? StatsTotal::BYTES
                                                            : StatsTotal::NONE;
}

void BaseStatistics::AddTotal(hugeint_t part) {
  has_total = has_total && Hugeint::TryAddInPlace(stats_union.total, part);
}

void BaseStatistics::Merge(const BaseStatistics& other,
                           StatsMergeType merge_type) {
  if (other.GetType().id() != LogicalTypeId::VALIDITY) {
    const bool adds = merge_type == StatsMergeType::MERGE_STATS;
    const auto nulls = NullCount();
    const auto other_nulls = other.NullCount();
    const bool known = adds && nulls.IsValid() && other_nulls.IsValid();
    null_count = known ? nulls.GetIndex() + other_nulls.GetIndex() : 0;
    has_total =
      has_total && adds && other.has_total &&
      Hugeint::TryAddInPlace(stats_union.total, other.stats_union.total);
  }
  has_null = has_null || other.has_null;
  has_no_null = has_no_null || other.has_no_null;
  switch (GetStatsType()) {
    case StatisticsType::NUMERIC_STATS:
      NumericStats::Merge(*this, other);
      break;
    case StatisticsType::STRING_STATS:
      StringStats::Merge(*this, other);
      break;
    case StatisticsType::LIST_STATS:
      ListStats::Merge(*this, other, merge_type);
      break;
    case StatisticsType::STRUCT_STATS:
      StructStats::Merge(*this, other, merge_type);
      break;
    case StatisticsType::ARRAY_STATS:
      ArrayStats::Merge(*this, other, merge_type);
      break;
    case StatisticsType::GEOMETRY_STATS:
      GeometryStats::Merge(*this, other);
      break;
    case StatisticsType::VARIANT_STATS:
      VariantStats::Merge(*this, other);
      break;
    default:
      break;
  }
}

bool BaseStatistics::HasAdditiveStatistics() const {
  return NullCount().IsValid() &&
         (has_total || !has_no_null || TotalOf(type) == StatsTotal::NONE);
}

void BaseStatistics::ResetAdditiveStatistics() {
  null_count = 0;
  has_total = false;
  switch (GetStatsType()) {
    case StatisticsType::LIST_STATS:
    case StatisticsType::ARRAY_STATS:
      child_stats[0].ResetAdditiveStatistics();
      break;
    case StatisticsType::STRUCT_STATS:
      for (idx_t child_idx = 0; child_idx < StructType::GetChildCount(type);
           child_idx++) {
        child_stats[child_idx].ResetAdditiveStatistics();
      }
      break;
    case StatisticsType::VARIANT_STATS:
      child_stats[0].ResetAdditiveStatistics();
      if (child_stats[1].GetType().id() != LogicalTypeId::INVALID) {
        child_stats[1].ResetAdditiveStatistics();
      }
      break;
    default:
      break;
  }
}

void BaseStatistics::SubtractAdditiveStatistics(const BaseStatistics& part) {
  const auto nulls = NullCount();
  const auto removed_nulls = part.NullCount();
  if (nulls.IsValid() && removed_nulls.IsValid()) {
    SetNullCount(nulls.GetIndex() - removed_nulls.GetIndex());
  } else {
    null_count = 0;
  }
  if (part.has_no_null) {
    has_total =
      has_total && part.has_total &&
      Hugeint::TrySubtractInPlace(stats_union.total, part.stats_union.total);
  }
  switch (GetStatsType()) {
    case StatisticsType::LIST_STATS:
    case StatisticsType::ARRAY_STATS:
      child_stats[0].SubtractAdditiveStatistics(part.child_stats[0]);
      break;
    case StatisticsType::STRUCT_STATS:
      for (idx_t child_idx = 0; child_idx < StructType::GetChildCount(type);
           child_idx++) {
        child_stats[child_idx].SubtractAdditiveStatistics(
          part.child_stats[child_idx]);
      }
      break;
    case StatisticsType::VARIANT_STATS:
      if (part.GetType().id() == LogicalTypeId::VALIDITY) {
        break;
      }
      child_stats[0].SubtractAdditiveStatistics(part.child_stats[0]);
      if (child_stats[1].GetType().id() != LogicalTypeId::INVALID) {
        child_stats[1].ResetAdditiveStatistics();
      }
      break;
    default:
      break;
  }
}

idx_t BaseStatistics::GetDistinctCount() { return distinct_count; }

BaseStatistics BaseStatistics::CreateUnknownType(LogicalType type) {
  switch (GetStatsType(type)) {
    case StatisticsType::NUMERIC_STATS:
      return NumericStats::CreateUnknown(std::move(type));
    case StatisticsType::STRING_STATS:
      return StringStats::CreateUnknown(std::move(type));
    case StatisticsType::LIST_STATS:
      return ListStats::CreateUnknown(std::move(type));
    case StatisticsType::STRUCT_STATS:
      return StructStats::CreateUnknown(std::move(type));
    case StatisticsType::ARRAY_STATS:
      return ArrayStats::CreateUnknown(std::move(type));
    case StatisticsType::GEOMETRY_STATS:
      return GeometryStats::CreateUnknown(std::move(type));
    case StatisticsType::VARIANT_STATS:
      return VariantStats::CreateUnknown(std::move(type));
    default:
      return BaseStatistics(std::move(type));
  }
}

BaseStatistics BaseStatistics::CreateEmptyType(LogicalType type) {
  switch (GetStatsType(type)) {
    case StatisticsType::NUMERIC_STATS:
      return NumericStats::CreateEmpty(std::move(type));
    case StatisticsType::STRING_STATS:
      return StringStats::CreateEmpty(std::move(type));
    case StatisticsType::LIST_STATS:
      return ListStats::CreateEmpty(std::move(type));
    case StatisticsType::STRUCT_STATS:
      return StructStats::CreateEmpty(std::move(type));
    case StatisticsType::ARRAY_STATS:
      return ArrayStats::CreateEmpty(std::move(type));
    case StatisticsType::GEOMETRY_STATS:
      return GeometryStats::CreateEmpty(std::move(type));
    case StatisticsType::VARIANT_STATS:
      return VariantStats::CreateEmpty(std::move(type));
    default:
      return BaseStatistics(std::move(type));
  }
}

BaseStatistics BaseStatistics::CreateUnknown(LogicalType type) {
  auto result = CreateUnknownType(std::move(type));
  result.InitializeUnknown();
  return result;
}

BaseStatistics BaseStatistics::CreateEmpty(LogicalType type) {
  if (type.InternalType() == PhysicalType::BIT) {
    // FIXME: this special case should not be necessary
    // but currently InitializeEmpty sets StatsInfo::CAN_HAVE_VALID_VALUES
    BaseStatistics result(std::move(type));
    result.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
    result.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
    return result;
  }
  auto result = CreateEmptyType(std::move(type));
  result.InitializeEmpty();
  return result;
}

void BaseStatistics::Copy(const BaseStatistics& other) {
  D_ASSERT(GetType() == other.GetType());
  CopyBase(other);
  has_total = other.has_total;
  auto stats_type = GetStatsType();

  stats_union = other.stats_union;
  switch (stats_type) {
    case StatisticsType::LIST_STATS:
      ListStats::Copy(*this, other);
      break;
    case StatisticsType::STRUCT_STATS:
      StructStats::Copy(*this, other);
      break;
    case StatisticsType::ARRAY_STATS:
      ArrayStats::Copy(*this, other);
      break;
    case StatisticsType::VARIANT_STATS:
      VariantStats::Copy(*this, other);
      break;
    case StatisticsType::STRING_STATS:
      StringStats::Copy(*this, other);
      break;
    default:
      break;
  }
}

std::unique_ptr<BaseStatistics> BaseStatistics::PushdownExtract(
  const StorageIndex& index) const {
  auto stats_type = GetStatsType();
  switch (stats_type) {
    case StatisticsType::STRUCT_STATS:
      return StructStats::PushdownExtract(*this, index);
    case StatisticsType::VARIANT_STATS:
      return VariantStats::PushdownExtract(*this, index);
    default:
      throw InternalException(
        "PushdownExtract not supported for StatisticsType::%s",
        magic_enum::enum_name(stats_type));
  }
}

BaseStatistics BaseStatistics::Copy() const {
  BaseStatistics result(type);
  result.Copy(*this);
  return result;
}

std::unique_ptr<BaseStatistics> BaseStatistics::ToUnique() const {
  auto result = std::unique_ptr<BaseStatistics>(new BaseStatistics(type));
  result->Copy(*this);
  return result;
}

void BaseStatistics::CopyBase(const BaseStatistics& other) {
  null_count = other.null_count;
  has_null = other.has_null;
  has_no_null = other.has_no_null;
  distinct_count = other.distinct_count;
}

void BaseStatistics::Set(StatsInfo info) {
  switch (info) {
    case StatsInfo::CAN_HAVE_NULL_VALUES:
      SetHasNull();
      break;
    case StatsInfo::CANNOT_HAVE_NULL_VALUES:
      has_null = false;
      break;
    case StatsInfo::CAN_HAVE_VALID_VALUES:
      SetHasNoNull();
      break;
    case StatsInfo::CANNOT_HAVE_VALID_VALUES:
      has_no_null = false;
      break;
    case StatsInfo::CAN_HAVE_NULL_AND_VALID_VALUES:
      SetHasNull();
      SetHasNoNull();
      break;
    default:
      throw InternalException("Unrecognized StatsInfo for BaseStatistics::Set");
  }
}

void BaseStatistics::SetHasNull() {
  has_null = true;
  null_count = 0;
  if (type.id() == LogicalTypeId::VARIANT) {
    VariantStats::GetUnshreddedStats(*this).SetHasNull();
    return;
  }
  if (type.InternalType() == PhysicalType::STRUCT) {
    for (idx_t c = 0; c < StructType::GetChildCount(type); c++) {
      StructStats::GetChildStats(*this, c).SetHasNull();
    }
  }
}

void BaseStatistics::SetHasNoNull() {
  has_no_null = true;
  if (type.id() == LogicalTypeId::VARIANT) {
    VariantStats::GetUnshreddedStats(*this).SetHasNoNull();
    return;
  }
  if (type.InternalType() == PhysicalType::STRUCT) {
    for (idx_t c = 0; c < StructType::GetChildCount(type); c++) {
      StructStats::GetChildStats(*this, c).SetHasNoNull();
    }
  }
}

void BaseStatistics::CombineValidity(const BaseStatistics& left,
                                     const BaseStatistics& right) {
  has_null = left.has_null || right.has_null;
  has_no_null = left.has_no_null || right.has_no_null;
  null_count = 0;
}

void BaseStatistics::CopyValidity(const BaseStatistics& stats) {
  has_null = stats.has_null;
  has_no_null = stats.has_no_null;
  null_count = 0;
}

void BaseStatistics::SetDistinctCount(idx_t count) {
  this->distinct_count = count;
}

void BaseStatistics::Serialize(Serializer& serializer) const {
  serializer.WriteProperty(100, "has_null", has_null);
  serializer.WriteProperty(101, "has_no_null", has_no_null);
  serializer.WriteProperty(102, "distinct_count", distinct_count);
  serializer.WriteObject(103, "type_stats", [&](Serializer& serializer) {
    switch (GetStatsType()) {
      case StatisticsType::NUMERIC_STATS:
        NumericStats::Serialize(*this, serializer);
        break;
      case StatisticsType::STRING_STATS:
        StringStats::Serialize(*this, serializer);
        break;
      case StatisticsType::LIST_STATS:
        ListStats::Serialize(*this, serializer);
        break;
      case StatisticsType::STRUCT_STATS:
        StructStats::Serialize(*this, serializer);
        break;
      case StatisticsType::ARRAY_STATS:
        ArrayStats::Serialize(*this, serializer);
        break;
      case StatisticsType::GEOMETRY_STATS:
        GeometryStats::Serialize(*this, serializer);
        break;
      case StatisticsType::VARIANT_STATS:
        VariantStats::Serialize(*this, serializer);
        break;
      default:
        break;
    }
  });
  serializer.WritePropertyWithDefault<idx_t>(104, "null_count", null_count);
}

BaseStatistics BaseStatistics::Deserialize(Deserializer& deserializer) {
  auto has_null = deserializer.ReadProperty<bool>(100, "has_null");
  auto has_no_null = deserializer.ReadProperty<bool>(101, "has_no_null");
  auto distinct_count = deserializer.ReadProperty<idx_t>(102, "distinct_count");

  // Get the logical type from the deserializer context.
  auto& type = deserializer.Get<const LogicalType&>();
  auto stats_type = GetStatsType(type);

  BaseStatistics stats(type);

  stats.has_null = has_null;
  stats.has_no_null = has_no_null;
  stats.distinct_count = distinct_count;

  deserializer.ReadObject(103, "type_stats", [&](Deserializer& obj) {
    switch (stats_type) {
      case StatisticsType::NUMERIC_STATS:
        NumericStats::Deserialize(obj, stats);
        break;
      case StatisticsType::STRING_STATS:
        StringStats::Deserialize(obj, stats);
        break;
      case StatisticsType::LIST_STATS:
        ListStats::Deserialize(obj, stats);
        break;
      case StatisticsType::STRUCT_STATS:
        StructStats::Deserialize(obj, stats);
        break;
      case StatisticsType::ARRAY_STATS:
        ArrayStats::Deserialize(obj, stats);
        break;
      case StatisticsType::GEOMETRY_STATS:
        GeometryStats::Deserialize(obj, stats);
        break;
      case StatisticsType::VARIANT_STATS:
        VariantStats::Deserialize(obj, stats);
        break;
      default:
        break;
    }
  });
  stats.null_count =
    deserializer.ReadPropertyWithDefault<idx_t>(104, "null_count");

  return stats;
}

Value BaseStatistics::ToStruct() const {
  child_list_t<Value> children;
  switch (GetStatsType()) {
    case StatisticsType::NUMERIC_STATS:
      children = NumericStats::ToStruct(*this);
      break;
    case StatisticsType::STRING_STATS:
      children = StringStats::ToStruct(*this);
      break;
    case StatisticsType::LIST_STATS:
      children = ListStats::ToStruct(*this);
      break;
    case StatisticsType::STRUCT_STATS:
      children = StructStats::ToStruct(*this);
      break;
    case StatisticsType::ARRAY_STATS:
      children = ArrayStats::ToStruct(*this);
      break;
    case StatisticsType::GEOMETRY_STATS:
      children = GeometryStats::ToStruct(*this);
      break;
    case StatisticsType::VARIANT_STATS:
      children = VariantStats::ToStruct(*this);
      break;
    default:
      break;
  }
  children.emplace_back("has_null", Value::BOOLEAN(has_null));
  children.emplace_back("has_no_null", Value::BOOLEAN(has_no_null));
  if (distinct_count > 0) {
    children.emplace_back("approx_unique", Value::UBIGINT(distinct_count));
  }
  return Value::STRUCT(std::move(children));
}

std::string BaseStatistics::ToString() const { return ToStruct().ToString(); }

void BaseStatistics::Verify(const Vector& vector, const SelectionVector& sel,
                            idx_t count, const bool ignore_has_null) const {
  D_ASSERT(vector.GetType() == this->type);
  switch (GetStatsType()) {
    case StatisticsType::NUMERIC_STATS:
      NumericStats::Verify(*this, vector, sel, count);
      break;
    case StatisticsType::STRING_STATS:
      StringStats::Verify(*this, vector, sel, count);
      break;
    case StatisticsType::LIST_STATS:
      ListStats::Verify(*this, vector, sel, count);
      break;
    case StatisticsType::STRUCT_STATS:
      StructStats::Verify(*this, vector, sel, count);
      break;
    case StatisticsType::ARRAY_STATS:
      ArrayStats::Verify(*this, vector, sel, count);
      break;
    case StatisticsType::GEOMETRY_STATS:
      GeometryStats::Verify(*this, vector, sel, count);
      break;
    case StatisticsType::VARIANT_STATS:
      VariantStats::Verify(*this, vector, sel, count);
      break;
    default:
      break;
  }
  if (has_null && has_no_null) {
    // nothing to verify
    return;
  }
  auto validity_entries = vector.Validity();
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    bool row_is_valid = validity_entries.IsValid(idx);
    if (row_is_valid && !has_no_null) {
      throw InternalException(
        "Statistics mismatch: vector labeled as having only NULL values, but "
        "vector contains valid values: %s",
        vector.ToString());
    }
    if (!row_is_valid && !has_null && !ignore_has_null) {
      throw InternalException(
        "Statistics mismatch: vector labeled as not having NULL values, but "
        "vector contains null values: %s",
        vector.ToString());
    }
  }
}

void BaseStatistics::Verify(const Vector& vector, idx_t count) const {
  auto sel = FlatVector::IncrementalSelectionVector();
  Verify(vector, *sel, count, false);
}

BaseStatistics BaseStatistics::FromConstantType(const Value& input) {
  switch (GetStatsType(input.type())) {
    case StatisticsType::NUMERIC_STATS: {
      auto result = NumericStats::CreateEmpty(input.type());
      NumericStats::SetMin(result, input);
      NumericStats::SetMax(result, input);
      return result;
    }
    case StatisticsType::STRING_STATS: {
      auto result = StringStats::CreateEmpty(input.type());
      if (!input.IsNull()) {
        auto& string_value = StringValue::Get(input);
        StringStats::FromConstant(result, string_t(string_value));
      }
      return result;
    }
    case StatisticsType::LIST_STATS: {
      auto result = ListStats::CreateEmpty(input.type());
      auto& child_stats = ListStats::GetChildStats(result);
      if (!input.IsNull()) {
        auto& list_children = ListValue::GetChildren(input);
        for (auto& child_element : list_children) {
          child_stats.Merge(FromConstant(child_element));
        }
      }
      return result;
    }
    case StatisticsType::STRUCT_STATS: {
      auto& child_types = StructType::GetChildTypes(input.type());
      std::vector<BaseStatistics> child_stats;
      child_stats.reserve(child_types.size());
      if (input.IsNull()) {
        for (idx_t i = 0; i < child_types.size(); i++) {
          child_stats.push_back(FromConstant(Value(child_types[i].second)));
        }
      } else {
        auto& struct_children = StructValue::GetChildren(input);
        for (idx_t i = 0; i < child_types.size(); i++) {
          child_stats.push_back(FromConstant(struct_children[i]));
        }
      }
      auto result = FromChildStats(input.type(), child_stats);
      result.InitializeEmpty();
      return result;
    }
    case StatisticsType::ARRAY_STATS: {
      auto result = ArrayStats::CreateEmpty(input.type());
      auto& child_stats = ArrayStats::GetChildStats(result);
      if (!input.IsNull()) {
        auto& list_children = ArrayValue::GetChildren(input);
        for (auto& child_element : list_children) {
          child_stats.Merge(FromConstant(child_element));
        }
      }
      return result;
    }
    case StatisticsType::GEOMETRY_STATS: {
      auto result = GeometryStats::CreateEmpty(input.type());
      if (!input.IsNull()) {
        auto& string_value = StringValue::Get(input);
        GeometryStats::Update(result, string_t(string_value));
      }
      return result;
    }
    case StatisticsType::VARIANT_STATS: {
      auto result = VariantStats::CreateEmpty(input.type());
      auto unshredded_type = VariantShredding::GetUnshreddedType();
      if (input.IsNull()) {
        VariantStats::SetUnshreddedStats(result,
                                         FromConstant(Value(unshredded_type)));
      } else {
        VariantStats::SetUnshreddedStats(
          result, FromConstant(Value::STRUCT(unshredded_type,
                                             StructValue::GetChildren(input))));
      }
      return result;
    }
    default:
      return BaseStatistics(input.type());
  }
}

BaseStatistics BaseStatistics::FromConstant(const Value& input) {
  auto result = FromConstantType(input);
  result.SetDistinctCount(1);
  if (input.IsNull()) {
    result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    result.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
  } else {
    result.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
    result.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
  }
  return result;
}

}  // namespace duckdb
