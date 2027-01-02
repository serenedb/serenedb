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

#include <optional>
#include <type_traits>

#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/executor/errors.hpp"
#include "iresearch/vector/executor/scalar.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

struct UnaryOperatorWrapper {
  template<typename OP, typename INPUT_TYPE, typename RESULT_TYPE,
           typename DATA_TYPE>
  static inline RESULT_TYPE Operation(const INPUT_TYPE& input,
                                      ValidityMask& mask, idx_t idx,
                                      DATA_TYPE& data) {
    return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input);
  }

  template<typename OP, typename INPUT_TYPE, typename RESULT_TYPE,
           typename DATA_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    DATA_TYPE&)
    requires requires { OP::Batch(input, count, result); }
  {
    return OP::Batch(input, count, result);
  }
};

struct UnaryLambdaWrapper {
  template<typename FUNC, typename INPUT_TYPE, typename RESULT_TYPE,
           typename DATA_TYPE>
  static inline RESULT_TYPE Operation(const INPUT_TYPE& input,
                                      ValidityMask& mask, idx_t idx,
                                      DATA_TYPE& data) {
    if constexpr (std::is_same_v<decltype(data(input)),
                                 std::optional<RESULT_TYPE>>) {
      auto result = data(input);
      if (!result) {
        mask.SetInvalid(idx);
        return RESULT_TYPE();
      }
      return *result;
    } else {
      return data(input);
    }
  }

  template<typename FUNC, typename INPUT_TYPE, typename RESULT_TYPE,
           typename DATA_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    DATA_TYPE& data)
    requires requires { data(input, count, result); }
  {
    return data(input, count, result);
  }

  template<typename FUNC, typename INPUT_TYPE, typename DATA_TYPE>
  static bool Covers(const INPUT_TYPE& input, DATA_TYPE& data)
    requires requires { data.Covers(input); }
  {
    return data.Covers(input);
  }
};

struct GenericUnaryWrapper {
  template<typename OP, typename INPUT_TYPE, typename RESULT_TYPE,
           typename DATA_TYPE>
  static inline RESULT_TYPE Operation(const INPUT_TYPE& input,
                                      ValidityMask& mask, idx_t idx,
                                      DATA_TYPE& data) {
    return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input, mask, idx,
                                                           data);
  }

  template<typename OP, typename INPUT_TYPE, typename RESULT_TYPE,
           typename DATA_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    DATA_TYPE& data)
    requires requires { OP::Batch(input, count, result, data); }
  {
    return OP::Batch(input, count, result, data);
  }

  template<typename OP, typename INPUT_TYPE, typename DATA_TYPE>
  static bool Covers(const INPUT_TYPE& input, DATA_TYPE&)
    requires requires { OP::Covers(input); }
  {
    return OP::Covers(input);
  }
};

template<typename OP>
struct UnaryStringOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, ValidityMask& mask,
                               idx_t idx, StringHeap& heap) {
    return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input, heap);
  }
};

template<typename INPUT_TYPE, typename RESULT_TYPE, typename OPWRAPPER,
         typename OP, typename DATA_TYPE, bool CAN_ADD_NULLS>
struct UnaryScalarAdapter {
  static constexpr bool ADDS_NULLS = CAN_ADD_NULLS;

  DATA_TYPE& data;

  explicit UnaryScalarAdapter(DATA_TYPE& data_p) : data(data_p) {}

  inline RESULT_TYPE Operation(ValidityMask& mask, idx_t idx,
                               const INPUT_TYPE& input) {
    return OPWRAPPER::template Operation<OP, INPUT_TYPE, RESULT_TYPE>(
      input, mask, idx, data);
  }

  bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result)
    requires requires {
      OPWRAPPER::template Batch<OP>(input, count, result, data);
    }
  {
    return OPWRAPPER::template Batch<OP>(input, count, result, data);
  }

  bool Covers(const INPUT_TYPE& input)
    requires requires { OPWRAPPER::template Covers<OP>(input, data); }
  {
    return OPWRAPPER::template Covers<OP>(input, data);
  }
};

template<typename INPUT_TYPE, typename FUNC>
struct UnarySelectAdapter {
  explicit UnarySelectAdapter(FUNC& fun_p) : fun(fun_p) {}

  inline bool Operation(const INPUT_TYPE& input) { return fun(input); }

  inline bool OperationNoNull(const INPUT_TYPE& input) {
    return Operation(input);
  }

  FUNC& fun;
};

struct UnaryExecutor {
 private:
  struct ExecutePolicy {
    static constexpr bool SPECIALIZE_FLAT = true;
    static constexpr bool SPECIALIZE_GENERIC_SELECTIONS = false;
    static constexpr bool PRESERVE_RESULT_VALIDITY = true;
  };

  struct SelectPolicy {
    static constexpr uint64_t SPECIALIZED_MASKS = 1;
    static constexpr bool SPECIALIZE_OUTPUTS = true;
    static constexpr uint64_t DIRECT_TRUE_FLAT_MASKS = 0;
  };

  template<bool ADDS_NULLS, typename INPUT_TYPE, typename RESULT_TYPE,
           typename OPWRAPPER, typename OP, typename DATA_TYPE>
  static inline void ExecuteInternal(const Vector& input, Vector& result,
                                     idx_t count, DATA_TYPE& data,
                                     FunctionErrors errors) {
    UnaryScalarAdapter<INPUT_TYPE, RESULT_TYPE, OPWRAPPER, OP, DATA_TYPE,
                       ADDS_NULLS>
      adapter(data);

    if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
        errors == FunctionErrors::CANNOT_ERROR) {
      static constexpr idx_t DICTIONARY_THRESHOLD = 2;
      auto dictionary_size = DictionaryVector::DictionarySize(input);
      if (dictionary_size.IsValid() &&
          dictionary_size.GetIndex() * DICTIONARY_THRESHOLD <= count) {
        auto& dictionary_values = DictionaryVector::Child(input);
        if (dictionary_values.GetVectorType() == VectorType::FLAT_VECTOR) {
          std::array<ScalarExecutor::VectorRef, 1> dictionary_input = {
            {dictionary_values}};
          ScalarExecutor::Execute<ExecutePolicy, RESULT_TYPE, decltype(adapter),
                                  INPUT_TYPE>(
            dictionary_input, result, dictionary_size.GetIndex(), adapter);
          auto& offsets = DictionaryVector::SelVector(input);
          FlatVector::SetSize(result, dictionary_size.GetIndex());
          result.Dictionary(result, dictionary_size.GetIndex(), offsets, count);
          return;
        }
      }
    }

    std::array<ScalarExecutor::VectorRef, 1> inputs = {{input}};
    ScalarExecutor::Execute<ExecutePolicy, RESULT_TYPE, decltype(adapter),
                            INPUT_TYPE>(inputs, result, count, adapter);
  }

 public:
  template<typename INPUT_TYPE, typename RESULT_TYPE, typename OP>
  static void Execute(const Vector& input, Vector& result, idx_t count) {
    std::nullptr_t no_data = nullptr;
    ExecuteInternal<false, INPUT_TYPE, RESULT_TYPE, UnaryOperatorWrapper, OP>(
      input, result, count, no_data, FunctionErrors::CAN_THROW_RUNTIME_ERROR);
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE, typename FUNC>
  static void Execute(
    const Vector& input, Vector& result, idx_t count, FUNC fun,
    FunctionErrors errors = FunctionErrors::CAN_THROW_RUNTIME_ERROR) {
    RequireInlineCall<FUNC>();
    constexpr bool adds_nulls =
      std::is_same_v<std::invoke_result_t<FUNC&, INPUT_TYPE>,
                     std::optional<RESULT_TYPE>>;
    ExecuteInternal<adds_nulls, INPUT_TYPE, RESULT_TYPE, UnaryLambdaWrapper,
                    FUNC>(input, result, count, fun, errors);
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE, typename OP,
           typename DATA_TYPE>
  static void GenericExecute(const Vector& input, Vector& result, idx_t count,
                             DATA_TYPE& data, bool = false) {
    // Generic operations own the result mask so they can invalidate rows at
    // runtime.
    ExecuteInternal<true, INPUT_TYPE, RESULT_TYPE, GenericUnaryWrapper, OP>(
      input, result, count, data, FunctionErrors::CAN_THROW_RUNTIME_ERROR);
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE, typename OP>
  static void ExecuteString(const Vector& input, Vector& result, idx_t count) {
    auto& heap = StringVector::GetStringHeap(result);
    GenericExecute<INPUT_TYPE, RESULT_TYPE, UnaryStringOperator<OP>>(
      input, result, count, heap);
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE, typename OP>
  static void Execute(const Vector& input, Vector& result) {
    Execute<INPUT_TYPE, RESULT_TYPE, OP>(input, result, input.size());
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE, typename FUNC>
  static void Execute(
    const Vector& input, Vector& result, FUNC fun,
    FunctionErrors errors = FunctionErrors::CAN_THROW_RUNTIME_ERROR) {
    Execute<INPUT_TYPE, RESULT_TYPE, FUNC>(input, result, input.size(), fun,
                                           errors);
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE, typename OP,
           typename DATA_TYPE>
  static void GenericExecute(const Vector& input, Vector& result,
                             DATA_TYPE& data, bool adds_nulls = false) {
    GenericExecute<INPUT_TYPE, RESULT_TYPE, OP, DATA_TYPE>(
      input, result, input.size(), data, adds_nulls);
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE, typename OP>
  static void ExecuteString(const Vector& input, Vector& result) {
    ExecuteString<INPUT_TYPE, RESULT_TYPE, OP>(input, result, input.size());
  }

  template<typename INPUT_TYPE, typename FUNC>
  static idx_t Select(const Vector& input, const SelectionVector* sel,
                      idx_t count, FUNC fun, SelectionVector* true_sel,
                      SelectionVector* false_sel) {
    RequireInlineCall<FUNC>();
    std::array<ScalarExecutor::VectorRef, 1> inputs = {{input}};
    UnarySelectAdapter<INPUT_TYPE, FUNC> adapter(fun);
    return ScalarExecutor::Select<SelectPolicy, decltype(adapter), INPUT_TYPE>(
      inputs, sel, count, true_sel, false_sel, adapter);
  }
};

}  // namespace duckdb
