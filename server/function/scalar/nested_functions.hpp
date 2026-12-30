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

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/list.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"

namespace duckdb {

struct ListArgFunctor {
  static Vector& GetList(Vector& list) { return list; }
  static idx_t GetListSize(Vector& list) {
    return ListVector::GetListSize(list);
  }
  static Vector& GetEntry(Vector& list) {
    return ListVector::GetChildMutable(list);
  }
};

struct ContainsFunctor {
  static inline bool Initialize() { return false; }
  static inline bool UpdateResultEntries(idx_t child_idx) { return true; }
};

struct PositionFunctor {
  static inline int32_t Initialize() { return 0; }
  static inline int32_t UpdateResultEntries(idx_t child_idx) {
    return UnsafeNumericCast<int32_t>(child_idx + 1);
  }
};

struct MapUtil {
  static void ReinterpretMap(Vector& target, const Vector& other);
};

void SliceListElements(Vector& result, const Vector& child,
                       SelectionVector& selected, idx_t matches,
                       const ValidityMask& validity, idx_t count);

void StructPackFunction(DataChunk& args, ExpressionState& state,
                        Vector& result);

struct VariableReturnBindData : public FunctionData {
  LogicalType stype;

  explicit VariableReturnBindData(LogicalType stype_p)
    : stype(std::move(stype_p)) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<VariableReturnBindData>(stype);
  }
  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<VariableReturnBindData>(other_p);
    return stype == other.stype;
  }
  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data,
                        const BoundScalarFunction& function) {
    auto& info = downCast<VariableReturnBindData>(*bind_data);
    serializer.WriteProperty(100, "variable_return_type", info.stype);
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundScalarFunction& bound_function) {
    auto stype =
      deserializer.ReadProperty<LogicalType>(100, "variable_return_type");
    return std::make_unique<VariableReturnBindData>(std::move(stype));
  }
};

ScalarFunction GetKeyExtractFunction();
ScalarFunction GetIndexExtractFunction();
ScalarFunction GetExtractAtFunction();
std::unique_ptr<Expression> ExtractField(std::unique_ptr<Expression> value,
                                         idx_t field);

}  // namespace duckdb
