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

#include <array>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/nested_to_varchar.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {

struct ListBoundCastData : public BoundCastData {
  explicit ListBoundCastData(BoundCastInfo child_cast)
    : child_cast_info(std::move(child_cast)) {}

  BoundCastInfo child_cast_info;
  std::array<const NestedChildText*, 2> child_texts{};
  static std::unique_ptr<BoundCastData> BindListToListCast(
    BindCastInput& input, const LogicalType& source, const LogicalType& target);
  static std::unique_ptr<FunctionLocalState> InitListLocalState(
    CastLocalStateParameters& parameters);

 public:
  std::unique_ptr<BoundCastData> Copy() const override {
    auto copy = std::make_unique<ListBoundCastData>(child_cast_info.Copy());
    copy->child_texts = child_texts;
    return std::move(copy);
  }
};

struct ArrayBoundCastData : public BoundCastData {
  explicit ArrayBoundCastData(BoundCastInfo child_cast)
    : child_cast_info(std::move(child_cast)) {}

  BoundCastInfo child_cast_info;
  const NestedChildText* child_text = nullptr;

  static std::unique_ptr<BoundCastData> BindArrayToArrayCast(
    BindCastInput& input, const LogicalType& source, const LogicalType& target);
  static std::unique_ptr<FunctionLocalState> InitArrayLocalState(
    CastLocalStateParameters& parameters);
  static bool CastElements(const BoundCastInfo& element_cast, Vector& source,
                           Vector& array, idx_t count,
                           CastParameters& parameters);

 public:
  std::unique_ptr<BoundCastData> Copy() const override {
    auto copy = std::make_unique<ArrayBoundCastData>(child_cast_info.Copy());
    copy->child_text = child_text;
    return std::move(copy);
  }
};

struct ListCast {
  static const LogicalType& VarcharListType() {
    static const auto type = LogicalType::LIST(LogicalType::VARCHAR);
    return type;
  }

  static const LogicalType& VarcharMapType() {
    static const auto type =
      LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
    return type;
  }

  static bool ListToListCast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters);
  static void WriteText(const Vector& elements,
                        const NestedChildText& child_text, Vector& result,
                        idx_t count);
};

struct StructBoundCastData : public BoundCastData {
  StructBoundCastData(std::vector<BoundCastInfo> child_casts,
                      LogicalType target_p, std::vector<idx_t> source_indexes_p,
                      std::vector<idx_t> target_indexes_p,
                      std::vector<idx_t> target_null_indexes_p)
    : child_cast_info(std::move(child_casts)),
      target(std::move(target_p)),
      source_indexes(std::move(source_indexes_p)),
      target_indexes(std::move(target_indexes_p)),
      target_null_indexes(std::move(target_null_indexes_p)) {
    D_ASSERT(child_cast_info.size() == source_indexes.size());
    D_ASSERT(source_indexes.size() == target_indexes.size());
  }
  StructBoundCastData(std::vector<BoundCastInfo> child_casts,
                      LogicalType target_p)
    : child_cast_info(std::move(child_casts)), target(std::move(target_p)) {
    irs::containers::ReserveMore(source_indexes, child_cast_info.size());
    irs::containers::ReserveMore(target_indexes, child_cast_info.size());
    for (idx_t i = 0; i < child_cast_info.size(); i++) {
      source_indexes.push_back(i);
      target_indexes.push_back(i);
    }
  }

  std::vector<BoundCastInfo> child_cast_info;
  LogicalType target;
  std::vector<idx_t> source_indexes;
  std::vector<idx_t> target_indexes;
  std::vector<idx_t> target_null_indexes;
  std::vector<NestedChildText> child_texts;

  static std::unique_ptr<BoundCastData> BindStructToStructCast(
    BindCastInput& input, const LogicalType& source, const LogicalType& target);
  static std::unique_ptr<FunctionLocalState> InitStructCastLocalState(
    CastLocalStateParameters& parameters);
  //! The shared (positional/by-name) value cast - used by both the STRUCT and
  //! TUPLE cast switches
  static bool StructToStructCast(Vector& source, Vector& result, idx_t count,
                                 CastParameters& parameters);

 public:
  std::unique_ptr<BoundCastData> Copy() const override {
    std::vector<BoundCastInfo> copy_info;
    copy_info.reserve(child_cast_info.size());
    for (auto& info : child_cast_info) {
      copy_info.push_back(info.Copy());
    }
    auto copy = std::make_unique<StructBoundCastData>(
      std::move(copy_info), target, source_indexes, target_indexes,
      target_null_indexes);
    copy->child_texts = child_texts;
    return std::move(copy);
  }
};

struct StructCastLocalState : public FunctionLocalState {
 public:
  std::vector<std::unique_ptr<FunctionLocalState>> local_states;
};

struct MapBoundCastData : public BoundCastData {
  MapBoundCastData(BoundCastInfo key_cast, BoundCastInfo value_cast)
    : key_cast(std::move(key_cast)), value_cast(std::move(value_cast)) {}

  BoundCastInfo key_cast;
  BoundCastInfo value_cast;

  static std::unique_ptr<BoundCastData> BindMapToMapCast(
    BindCastInput& input, const LogicalType& source, const LogicalType& target);

 public:
  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<MapBoundCastData>(key_cast.Copy(),
                                              value_cast.Copy());
  }
};

struct MapCastLocalState : public FunctionLocalState {
 public:
  std::unique_ptr<FunctionLocalState> key_state;
  std::unique_ptr<FunctionLocalState> value_state;
};

struct StructToMapBoundCastData : public BoundCastData {
  StructToMapBoundCastData(BoundCastInfo key_cast,
                           std::vector<BoundCastInfo> value_casts)
    : key_cast(std::move(key_cast)), value_casts(std::move(value_casts)) {}

  BoundCastInfo key_cast;
  std::vector<BoundCastInfo> value_casts;

  static std::unique_ptr<BoundCastData> BindStructToMapCast(
    BindCastInput& input, const LogicalType& source, const LogicalType& target);
  static std::unique_ptr<FunctionLocalState> InitStructToMapCastLocalState(
    CastLocalStateParameters& parameters);

 public:
  std::unique_ptr<BoundCastData> Copy() const override {
    std::vector<BoundCastInfo> copy_value_casts;
    copy_value_casts.reserve(value_casts.size());
    for (auto& value_cast : value_casts) {
      copy_value_casts.push_back(value_cast.Copy());
    }
    return std::make_unique<StructToMapBoundCastData>(
      key_cast.Copy(), std::move(copy_value_casts));
  }
};

struct StructToMapCastLocalState : public FunctionLocalState {
 public:
  std::unique_ptr<FunctionLocalState> key_state;
  std::vector<std::unique_ptr<FunctionLocalState>> value_states;
};

struct StructToUnionCast {
 public:
  static bool AllowImplicitCastFromStruct(const LogicalType& source,
                                          const LogicalType& target);
  static bool Cast(Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters);
  static std::unique_ptr<BoundCastData> BindData(BindCastInput& input,
                                                 const LogicalType& source,
                                                 const LogicalType& target);
  static BoundCastInfo Bind(BindCastInput& input, const LogicalType& source,
                            const LogicalType& target);
};

}  // namespace duckdb
