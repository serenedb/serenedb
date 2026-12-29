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

#include <array>
#include <optional>
#include <tuple>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct PrimitiveTypeState {
  UnifiedVectorFormat main_data;

  void PrepareVector(const Vector& input) { input.ToUnifiedFormat(main_data); }
};

template<typename INPUT_TYPE>
struct PrimitiveType {
  PrimitiveType() = default;
  PrimitiveType(INPUT_TYPE val) : val(val) {  // NOLINT: allow implicit cast
  }

  INPUT_TYPE val;

  using STRUCT_STATE = PrimitiveTypeState;

  struct RESULT_STATE {
    explicit RESULT_STATE(Vector& result)
      : data(FlatVector::GetDataMutable<INPUT_TYPE>(result)) {}

    INPUT_TYPE* data;
  };

  IRS_FORCE_INLINE static bool ConstructType(
    STRUCT_STATE& state, idx_t i, PrimitiveType<INPUT_TYPE>& result) {
    auto& vdata = state.main_data;
    auto idx = vdata.sel->get_index(i);
    auto ptr = UnifiedVectorFormat::GetData<INPUT_TYPE>(vdata);
    result.val = ptr[idx];
    return true;
  }

  static void AssignResult(RESULT_STATE& state, idx_t i,
                           PrimitiveType<INPUT_TYPE> value) {
    state.data[i] = value.val;
  }
};

template<typename... TYPES>
struct StructTypeState {
  UnifiedVectorFormat main_data;
  std::array<UnifiedVectorFormat, sizeof...(TYPES)> child_data;

  void PrepareVector(const Vector& input) {
    const auto& entries = StructVector::GetEntries(input);

    input.ToUnifiedFormat(main_data);

    for (size_t i = 0; i < child_data.size(); i++) {
      entries[i].ToUnifiedFormat(child_data[i]);
    }
  }

  IRS_FORCE_INLINE bool Read(idx_t i, TYPES&... values) const {
    auto child = child_data.begin();
    return (... && ReadChild(*child++, i, values));
  }

 private:
  template<typename TYPE>
  IRS_FORCE_INLINE static bool ReadChild(const UnifiedVectorFormat& child,
                                         idx_t i, TYPE& value) {
    const auto idx = child.sel->get_index(i);
    if (!child.validity.RowIsValid(idx)) {
      return false;
    }
    value = UnifiedVectorFormat::GetData<TYPE>(child)[idx];
    return true;
  }
};

template<typename... TYPES>
struct StructTypeResult {
  explicit StructTypeResult(Vector& result) {
    auto child = StructVector::GetEntries(result).begin();
    data =
      std::tuple<TYPES*...>{FlatVector::GetDataMutable<TYPES>(*child++)...};
  }

  std::tuple<TYPES*...> data;

  void Write(idx_t i, const TYPES&... values) {
    std::apply([&](TYPES*... child) { ((child[i] = values), ...); }, data);
  }
};

template<typename A_TYPE>
struct StructTypeUnary {
  A_TYPE a_val;

  using STRUCT_STATE = StructTypeState<A_TYPE>;
  using RESULT_STATE = StructTypeResult<A_TYPE>;

  IRS_FORCE_INLINE static bool ConstructType(STRUCT_STATE& state, idx_t i,
                                             StructTypeUnary<A_TYPE>& result) {
    return state.Read(i, result.a_val);
  }

  static void AssignResult(RESULT_STATE& state, idx_t i,
                           StructTypeUnary<A_TYPE> value) {
    state.Write(i, value.a_val);
  }
};

template<typename A_TYPE, typename B_TYPE>
struct StructTypeBinary {
  A_TYPE a_val;
  B_TYPE b_val;

  using STRUCT_STATE = StructTypeState<A_TYPE, B_TYPE>;
  using RESULT_STATE = StructTypeResult<A_TYPE, B_TYPE>;

  IRS_FORCE_INLINE static bool ConstructType(
    STRUCT_STATE& state, idx_t i, StructTypeBinary<A_TYPE, B_TYPE>& result) {
    return state.Read(i, result.a_val, result.b_val);
  }

  static void AssignResult(RESULT_STATE& state, idx_t i,
                           StructTypeBinary<A_TYPE, B_TYPE> value) {
    state.Write(i, value.a_val, value.b_val);
  }
};

template<typename A_TYPE, typename B_TYPE, typename C_TYPE>
struct StructTypeTernary {
  A_TYPE a_val;
  B_TYPE b_val;
  C_TYPE c_val;

  using STRUCT_STATE = StructTypeState<A_TYPE, B_TYPE, C_TYPE>;
  using RESULT_STATE = StructTypeResult<A_TYPE, B_TYPE, C_TYPE>;

  IRS_FORCE_INLINE static bool ConstructType(
    STRUCT_STATE& state, idx_t i,
    StructTypeTernary<A_TYPE, B_TYPE, C_TYPE>& result) {
    return state.Read(i, result.a_val, result.b_val, result.c_val);
  }

  static void AssignResult(RESULT_STATE& state, idx_t i,
                           StructTypeTernary<A_TYPE, B_TYPE, C_TYPE> value) {
    state.Write(i, value.a_val, value.b_val, value.c_val);
  }
};

template<typename A_TYPE, typename B_TYPE, typename C_TYPE, typename D_TYPE>
struct StructTypeQuaternary {
  A_TYPE a_val;
  B_TYPE b_val;
  C_TYPE c_val;
  D_TYPE d_val;

  using STRUCT_STATE = StructTypeState<A_TYPE, B_TYPE, C_TYPE, D_TYPE>;
  using RESULT_STATE = StructTypeResult<A_TYPE, B_TYPE, C_TYPE, D_TYPE>;

  IRS_FORCE_INLINE static bool ConstructType(
    STRUCT_STATE& state, idx_t i,
    StructTypeQuaternary<A_TYPE, B_TYPE, C_TYPE, D_TYPE>& result) {
    return state.Read(i, result.a_val, result.b_val, result.c_val,
                      result.d_val);
  }

  static void AssignResult(
    RESULT_STATE& state, idx_t i,
    StructTypeQuaternary<A_TYPE, B_TYPE, C_TYPE, D_TYPE> value) {
    state.Write(i, value.a_val, value.b_val, value.c_val, value.d_val);
  }
};

template<typename CHILD_TYPE>
struct GenericListType {
  std::vector<CHILD_TYPE> values;

  using STRUCT_STATE = PrimitiveTypeState;

  struct RESULT_STATE {
    explicit RESULT_STATE(Vector& result)
      : result(result),
        entries(FlatVector::GetDataMutable<list_entry_t>(result)) {}

    Vector& result;
    list_entry_t* entries;
  };

  static bool ConstructType(STRUCT_STATE& state, idx_t i,
                            GenericListType<CHILD_TYPE>& result) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("FIXME: implement ConstructType for lists"));
  }

  static void AssignResult(RESULT_STATE& state, idx_t i,
                           const GenericListType<CHILD_TYPE>& value) {
    const auto offset = ListVector::GetListSize(state.result);
    const auto length = value.values.size();
    ListVector::Reserve(state.result, offset + length);
    state.entries[i] = {offset, length};

    typename CHILD_TYPE::RESULT_STATE child(
      ListVector::GetChildMutable(state.result));
    for (idx_t child_idx = 0; child_idx < length; child_idx++) {
      CHILD_TYPE::AssignResult(child, offset + child_idx,
                               value.values[child_idx]);
    }
    ListVector::SetListSize(state.result, offset + length);
  }
};

//! The GenericExecutor can handle struct types in addition to primitive types
struct GenericExecutor {
 private:
  template<typename T>
  static constexpr bool IS_OPTIONAL = false;
  template<typename T>
  static constexpr bool IS_OPTIONAL<std::optional<T>> = true;

  template<typename TYPE>
  IRS_FORCE_INLINE static bool ReadArgument(typename TYPE::STRUCT_STATE& state,
                                            idx_t i, TYPE& arg) {
    return state.main_data.validity.RowIsValid(
             state.main_data.sel->get_index(i)) &&
           TYPE::ConstructType(state, i, arg);
  }

  template<typename RESULT_TYPE, typename... ARGS, typename FUNC>
  static void Execute(const std::array<const Vector*, sizeof...(ARGS)>& inputs,
                      Vector& result, idx_t count, FUNC& fun) {
    const bool constant = absl::c_all_of(inputs, [](const Vector* input) {
      return input->GetVectorType() == VectorType::CONSTANT_VECTOR;
    });

    [&]<size_t... I>(std::index_sequence<I...>) {
      std::tuple<typename ARGS::STRUCT_STATE...> states;
      (std::get<I>(states).PrepareVector(*inputs[I]), ...);
      typename RESULT_TYPE::RESULT_STATE result_state(result);

      for (idx_t i = 0; i < (constant ? 1 : count); i++) {
        std::tuple<ARGS...> args;
        if (!(... && ReadArgument(std::get<I>(states), i, std::get<I>(args)))) {
          FlatVector::SetNull(result, i, true);
          continue;
        }
        auto value = fun(std::get<I>(args)...);
        if constexpr (!IS_OPTIONAL<decltype(value)>) {
          RESULT_TYPE::AssignResult(result_state, i, std::move(value));
        } else if (value) {
          RESULT_TYPE::AssignResult(result_state, i, *std::move(value));
        } else {
          FlatVector::SetNull(result, i, true);
        }
      }
    }(std::index_sequence_for<ARGS...>());

    if (constant) {
      result.SetVectorType(VectorType::CONSTANT_VECTOR);
    }
  }

  static idx_t CheckExecuteCount(std::initializer_list<const Vector*> inputs) {
    idx_t count = (*inputs.begin())->size();
    for (auto* v : inputs) {
      if (v->size() != count) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "Mismatch in input vector sizes for GenericExecutor - expected ",
            count, " rows but got ", v->size()));
      }
    }
    return count;
  }

 public:
  template<typename A_TYPE, typename RESULT_TYPE, typename FUNC>
  static void ExecuteUnary(const Vector& input, Vector& result, idx_t count,
                           FUNC fun) {
    Execute<RESULT_TYPE, A_TYPE>({&input}, result, count, fun);
  }
  template<typename A_TYPE, typename RESULT_TYPE, typename FUNC>
  static void ExecuteUnary(const Vector& input, Vector& result, FUNC fun) {
    Execute<RESULT_TYPE, A_TYPE>({&input}, result, input.size(), fun);
  }
  template<typename A_TYPE, typename B_TYPE, typename RESULT_TYPE,
           typename FUNC>
  static void ExecuteBinary(const Vector& a, const Vector& b, Vector& result,
                            idx_t count, FUNC fun) {
    Execute<RESULT_TYPE, A_TYPE, B_TYPE>({&a, &b}, result, count, fun);
  }
  template<typename A_TYPE, typename B_TYPE, typename RESULT_TYPE,
           typename FUNC>
  static void ExecuteBinary(const Vector& a, const Vector& b, Vector& result,
                            FUNC fun) {
    Execute<RESULT_TYPE, A_TYPE, B_TYPE>({&a, &b}, result,
                                         CheckExecuteCount({&a, &b}), fun);
  }
  template<typename A_TYPE, typename B_TYPE, typename C_TYPE,
           typename RESULT_TYPE, typename FUNC>
  static void ExecuteTernary(const Vector& a, const Vector& b, const Vector& c,
                             Vector& result, idx_t count, FUNC fun) {
    Execute<RESULT_TYPE, A_TYPE, B_TYPE, C_TYPE>({&a, &b, &c}, result, count,
                                                 fun);
  }
  template<typename A_TYPE, typename B_TYPE, typename C_TYPE,
           typename RESULT_TYPE, typename FUNC>
  static void ExecuteTernary(const Vector& a, const Vector& b, const Vector& c,
                             Vector& result, FUNC fun) {
    Execute<RESULT_TYPE, A_TYPE, B_TYPE, C_TYPE>(
      {&a, &b, &c}, result, CheckExecuteCount({&a, &b, &c}), fun);
  }
  template<typename A_TYPE, typename B_TYPE, typename C_TYPE, typename D_TYPE,
           typename RESULT_TYPE, typename FUNC>
  static void ExecuteQuaternary(const Vector& a, const Vector& b,
                                const Vector& c, const Vector& d,
                                Vector& result, idx_t count, FUNC fun) {
    Execute<RESULT_TYPE, A_TYPE, B_TYPE, C_TYPE, D_TYPE>({&a, &b, &c, &d},
                                                         result, count, fun);
  }
  template<typename A_TYPE, typename B_TYPE, typename C_TYPE, typename D_TYPE,
           typename RESULT_TYPE, typename FUNC>
  static void ExecuteQuaternary(const Vector& a, const Vector& b,
                                const Vector& c, const Vector& d,
                                Vector& result, FUNC fun) {
    Execute<RESULT_TYPE, A_TYPE, B_TYPE, C_TYPE, D_TYPE>(
      {&a, &b, &c, &d}, result, CheckExecuteCount({&a, &b, &c, &d}), fun);
  }
};

}  // namespace duckdb
