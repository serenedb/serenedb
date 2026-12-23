////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include <array>
#include <cstdint>
#include <iresearch/common/enums/function_errors.hpp>
#include <iresearch/common/enums/vector_type.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/numeric_utils.hpp>
#include <iresearch/common/operator/comparison_operators.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/size.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/validity_mask.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector_operations/binary_executor.hpp>
#include <iresearch/common/vector_operations/ternary_executor.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/common/vector_operations/variadic_executor.hpp>
#include <optional>
#include <span>

#include "tests_shared.hpp"

namespace {

using duckdb::BinaryExecutor;
using duckdb::count_t;
using duckdb::FlatVector;
using duckdb::FunctionErrors;
using duckdb::GreaterThanEquals;
using duckdb::idx_t;
using duckdb::InternalException;
using duckdb::LessThan;
using duckdb::LogicalType;
using duckdb::NotEquals;
using duckdb::NumericCast;
using duckdb::SelectionVector;
using duckdb::string_t;
using duckdb::StringHeap;
using duckdb::TernaryExecutor;
using duckdb::UnaryExecutor;
using duckdb::ValidityMask;
using duckdb::Value;
using duckdb::VariadicExecutor;
using duckdb::Vector;
using duckdb::VectorType;

Vector MakeFlatVector(idx_t count, int64_t offset = 0) {
  Vector result{LogicalType::BIGINT, count};
  auto* data = FlatVector::GetDataMutable<int64_t>(result);
  for (idx_t i = 0; i < count; ++i) {
    data[i] = NumericCast<int64_t>(i) + offset;
  }
  FlatVector::SetSize(result, count);
  return result;
}

Vector MakeConstantVector(idx_t count, std::optional<int64_t> value) {
  return Vector{value ? Value::BIGINT(*value) : Value{LogicalType::BIGINT},
                count_t{count}};
}

void CheckValue(const Vector& vector, idx_t row, int64_t expected) {
  const auto value = vector.GetValue(row);
  ASSERT_FALSE(value.IsNull()) << "row " << row;
  ASSERT_EQ(expected, value.GetValue<int64_t>()) << "row " << row;
}

void CheckNull(const Vector& vector, idx_t row) {
  ASSERT_TRUE(vector.GetValue(row).IsNull()) << "row " << row;
}

SelectionVector MakeRows(idx_t count, auto index) {
  SelectionVector rows{count};
  for (idx_t row = 0; row < count; ++row) {
    rows.set_index(row, index(row, count));
  }
  return rows;
}

constexpr auto kMapped = [](idx_t row, idx_t count) {
  return (row * 5 + 3) % count;
};
constexpr auto kReversed = [](idx_t row, idx_t count) {
  return count - row - 1;
};
constexpr auto kComparisonInput = [](idx_t row, idx_t) { return row * 3 + 1; };

struct UnaryAddOne {
  template<typename Input, typename Result>
  static Result Operation(Input input) {
    return input + 1;
  }
};

struct UnaryGenericAdd {
  template<typename Input, typename Result, typename State>
  static Result Operation(Input input, ValidityMask& mask, idx_t row,
                          State& state) {
    if (input == state.null_value) {
      mask.SetInvalid(row);
      return {};
    }
    return input + state.offset;
  }
};

struct UnaryGenericState {
  int64_t offset;
  int64_t null_value;
};

struct UnaryStringCopy {
  template<typename Input, typename Result>
  static Result Operation(Input input, StringHeap& heap) {
    // SereneDB's string heap accepts a view of the input bytes.
    return heap.AddString(input.AsView());
  }
};

struct BinaryAdd {
  template<typename Input>
  static Input Operation(Input left, Input right) {
    return left + right;
  }
};

struct BinaryTypedAdd {
  template<typename Left, typename Right, typename Result>
  static Result Operation(Left left, Right right) {
    return left + right;
  }
};

struct RuntimeNullBinaryWrapper {
  template<typename Func, typename, typename Left, typename Right,
           typename Result>
  static Result Operation(Func&, Left left, Right right, ValidityMask& mask,
                          idx_t row) {
    if (right == 2) {
      mask.SetInvalid(row);
      return {};
    }
    return left + right;
  }

  static bool AddsNulls() { return true; }
};

struct TernaryAdd {
  template<typename A, typename B, typename C, typename Result>
  static Result Operation(A a, B b, C c) {
    return a + b + c;
  }
};

struct TernaryLessThanSum {
  template<typename A, typename B, typename C>
  static bool Operation(A a, B b, C c) {
    return a < b + c;
  }
};

struct QuaternaryAdd {
  template<typename A, typename B, typename C, typename D, typename Result>
  static Result Operation(A a, B b, C c, D d) {
    return a + b + c + d;
  }
};

constexpr auto kAdd = [](int64_t left, int64_t right) { return left + right; };
constexpr auto kAddFour = [](int64_t a, int64_t b, int64_t c, int64_t d) {
  return a + b + c + d;
};

TEST(scalar_executor_test, ternary_flat_and_constant_profiles) {
  constexpr idx_t kCount = 131;
  for (uint8_t constant_mask = 0; constant_mask < 8; ++constant_mask) {
    auto a = (constant_mask & 1) ? MakeConstantVector(kCount, 3)
                                 : MakeFlatVector(kCount, 1);
    auto b = (constant_mask & 2) ? MakeConstantVector(kCount, 5)
                                 : MakeFlatVector(kCount, 2);
    auto c = (constant_mask & 4) ? MakeConstantVector(kCount, 7)
                                 : MakeFlatVector(kCount, 3);
    Vector result{LogicalType::BIGINT, kCount};

    if (!(constant_mask & 1)) {
      auto& validity = FlatVector::ValidityMutable(a);
      validity.SetInvalid(0);
      validity.SetInvalid(63);
      validity.SetInvalid(65);
      validity.SetInvalid(129);
    }
    if (!(constant_mask & 2)) {
      auto& validity = FlatVector::ValidityMutable(b);
      validity.SetInvalid(64);
      validity.SetInvalid(65);
      validity.SetInvalid(130);
    }
    if (!(constant_mask & 4)) {
      auto& validity = FlatVector::ValidityMutable(c);
      validity.SetInvalid(1);
      validity.SetInvalid(128);
    }

    idx_t invocation_count = 0;
    TernaryExecutor::Execute<int64_t, int64_t, int64_t, int64_t>(
      a, b, c, result, [&](int64_t left, int64_t middle, int64_t right) {
        ++invocation_count;
        return left + middle * right;
      });

    idx_t expected_invocations = 0;
    for (idx_t row = 0; row < kCount; ++row) {
      const bool valid =
        ((constant_mask & 1) ||
         (row != 0 && row != 63 && row != 65 && row != 129)) &&
        ((constant_mask & 2) || (row != 64 && row != 65 && row != 130)) &&
        ((constant_mask & 4) || (row != 1 && row != 128));
      if (!valid) {
        CheckNull(result, row);
        continue;
      }
      ++expected_invocations;
      const auto index = NumericCast<int64_t>(row);
      const auto left = (constant_mask & 1) ? 3 : index + 1;
      const auto middle = (constant_mask & 2) ? 5 : index + 2;
      const auto right = (constant_mask & 4) ? 7 : index + 3;
      CheckValue(result, row, left + middle * right);
    }
    ASSERT_EQ(constant_mask == 7 ? 1 : expected_invocations, invocation_count);
    ASSERT_EQ(kCount, result.size());
    ASSERT_EQ(constant_mask == 7 ? VectorType::CONSTANT_VECTOR
                                 : VectorType::FLAT_VECTOR,
              result.GetVectorType());
  }
}

TEST(scalar_executor_test, reused_results_clear_stale_validity) {
  constexpr idx_t kCount = 130;
  auto valid = MakeConstantVector(kCount, 4);
  auto null = MakeConstantVector(kCount, std::nullopt);
  Vector result{LogicalType::BIGINT, kCount};
  idx_t invocation_count = 0;
  const auto operation = [&](int64_t input) {
    ++invocation_count;
    return input + 1;
  };

  UnaryExecutor::Execute<int64_t, int64_t>(valid, result, operation);
  CheckValue(result, 0, 5);
  UnaryExecutor::Execute<int64_t, int64_t>(null, result, operation);
  CheckNull(result, 0);
  UnaryExecutor::Execute<int64_t, int64_t>(valid, result, operation);
  CheckValue(result, 0, 5);
  ASSERT_EQ(2, invocation_count);

  constexpr auto kIdentity = [](int64_t input) { return input; };
  auto flat = MakeFlatVector(kCount, 10);
  FlatVector::ValidityMutable(flat).SetInvalid(64);
  UnaryExecutor::Execute<int64_t, int64_t>(flat, result, kIdentity);
  CheckNull(result, 64);
  FlatVector::ValidityMutable(flat).SetValid(64);
  UnaryExecutor::Execute<int64_t, int64_t>(flat, result, kIdentity);
  CheckValue(result, 64, 74);

  UnaryExecutor::Execute<int64_t, int64_t>(
    flat, result, [](int64_t input) -> std::optional<int64_t> {
      if (input == 75) {
        return std::nullopt;
      }
      return input;
    });
  CheckNull(result, 65);
  CheckValue(flat, 65, 75);
  UnaryExecutor::Execute<int64_t, int64_t>(
    flat, result,
    [](int64_t input) -> std::optional<int64_t> { return input; });
  CheckValue(result, 65, 75);
}

TEST(scalar_executor_test, unary_preserves_preseeded_and_aliased_validity) {
  constexpr idx_t kCount = 8;
  constexpr auto kIncrement = [](int64_t value) { return value + 1; };
  auto flat_input = MakeFlatVector(kCount, 20);
  Vector preseeded_result{LogicalType::BIGINT, kCount};
  FlatVector::ValidityMutable(preseeded_result).SetInvalid(4);
  UnaryExecutor::Execute<int64_t, int64_t>(flat_input, preseeded_result,
                                           kIncrement);
  CheckNull(preseeded_result, 4);
  CheckValue(preseeded_result, 3, 24);
  auto validity_owner = MakeFlatVector(kCount);
  FlatVector::ValidityMutable(validity_owner).SetInvalid(4);
  FlatVector::ValidityMutable(preseeded_result)
    .Initialize(FlatVector::Validity(validity_owner));
  UnaryExecutor::Execute<int64_t, int64_t>(
    flat_input, preseeded_result, [](int64_t value) -> std::optional<int64_t> {
      return value == 22 ? std::optional<int64_t>{} : value;
    });
  ASSERT_FALSE(validity_owner.GetValue(2).IsNull());
  CheckNull(preseeded_result, 2);
  CheckNull(preseeded_result, 4);

  auto child = MakeFlatVector(kCount, 10);
  FlatVector::ValidityMutable(child).SetInvalid(3);
  const auto sel = MakeRows(kCount, [](idx_t row, idx_t) { return row; });
  Vector input{LogicalType::BIGINT, kCount};
  input.Slice(child, sel, kCount);
  Vector result{LogicalType::BIGINT, kCount};
  FlatVector::ValidityMutable(result).Initialize(FlatVector::Validity(child));

  UnaryExecutor::Execute<int64_t, int64_t>(input, result, kIncrement);
  CheckNull(input, 3);
  CheckNull(result, 3);
  CheckValue(result, 2, 13);
}

TEST(scalar_executor_test, mapped_result_reuse_keeps_validity_isolated) {
  constexpr idx_t kCount = 12;
  auto child = MakeFlatVector(kCount, 10);
  FlatVector::ValidityMutable(child).SetInvalid(4);
  const auto sel = MakeRows(kCount, kMapped);
  Vector dictionary{LogicalType::BIGINT, kCount};
  dictionary.Slice(child, sel, kCount);
  auto other = MakeFlatVector(kCount, 100);
  Vector result{LogicalType::BIGINT, kCount};
  FlatVector::ValidityMutable(result).Initialize(FlatVector::Validity(child));

  BinaryExecutor::Execute<int64_t, int64_t, int64_t>(dictionary, other, result,
                                                     kAdd);
  CheckNull(result, 5);
  CheckValue(result, 0, 113);
  FlatVector::ValidityMutable(result).SetInvalid(0);
  CheckValue(child, 0, 10);

  FlatVector::ValidityMutable(child).SetValid(4);
  BinaryExecutor::Execute<int64_t, int64_t, int64_t>(dictionary, other, result,
                                                     kAdd);
  CheckValue(result, 0, 113);
  CheckValue(result, 5, 119);

  FlatVector::ValidityMutable(child).SetInvalid(4);
  FlatVector::ValidityMutable(result).Initialize(FlatVector::Validity(child));
  UnaryExecutor::Execute<int64_t, int64_t>(
    dictionary, result, [](int64_t input) -> std::optional<int64_t> {
      return input == 17 ? std::optional<int64_t>{} : input + 1;
    });
  CheckNull(result, 5);
  CheckNull(result, 8);
  CheckValue(child, 7, 17);
}

TEST(scalar_executor_test, generic_execution_preserves_dictionary_mappings) {
  constexpr idx_t kCount = 12;
  auto left_base = MakeFlatVector(kCount, 20);
  auto right_base = MakeFlatVector(kCount, 200);
  const auto left_sel = MakeRows(kCount, kMapped);
  const auto right_sel = MakeRows(kCount, kReversed);
  Vector left_dictionary{LogicalType::BIGINT, kCount};
  Vector right_dictionary{LogicalType::BIGINT, kCount};
  left_dictionary.Slice(left_base, left_sel, kCount);
  right_dictionary.Slice(right_base, right_sel, kCount);
  Vector result{LogicalType::BIGINT, kCount};

  BinaryExecutor::Execute<int64_t, int64_t, int64_t>(left_dictionary,
                                                     right_base, result, kAdd);
  for (idx_t row = 0; row < kCount; ++row) {
    CheckValue(result, row,
               NumericCast<int64_t>(left_sel.get_index(row)) + 20 +
                 NumericCast<int64_t>(row) + 200);
  }
  BinaryExecutor::Execute<int64_t, int64_t, int64_t>(
    left_base, right_dictionary, result, kAdd);
  for (idx_t row = 0; row < kCount; ++row) {
    CheckValue(result, row,
               NumericCast<int64_t>(row) + 20 +
                 NumericCast<int64_t>(right_sel.get_index(row)) + 200);
  }
  BinaryExecutor::Execute<int64_t, int64_t, int64_t>(
    left_dictionary, right_dictionary, result, kAdd);
  for (idx_t row = 0; row < kCount; ++row) {
    CheckValue(result, row,
               NumericCast<int64_t>(left_sel.get_index(row)) + 20 +
                 NumericCast<int64_t>(right_sel.get_index(row)) + 200);
  }

  auto base = MakeFlatVector(kCount, 10);
  FlatVector::ValidityMutable(base).SetInvalid(4);
  const auto first_sel = MakeRows(kCount, kMapped);
  Vector dictionary{LogicalType::BIGINT, kCount};
  dictionary.Slice(base, first_sel, kCount);

  const auto second_sel = MakeRows(kCount, kReversed);
  dictionary.Slice(second_sel, kCount);

  auto other = MakeFlatVector(kCount, 100);
  BinaryExecutor::Execute<int64_t, int64_t, int64_t>(dictionary, other, result,
                                                     kAdd);
  for (idx_t row = 0; row < kCount; ++row) {
    const auto first_row = kCount - row - 1;
    const auto base_row = (first_row * 5 + 3) % kCount;
    if (base_row == 4) {
      CheckNull(result, row);
    } else {
      CheckValue(
        result, row,
        NumericCast<int64_t>(base_row) + 10 + NumericCast<int64_t>(row) + 100);
    }
  }

  const std::array<VariadicExecutor::VectorRef, 4> inputs{dictionary, other,
                                                          base, other};
  VariadicExecutor::Execute<int64_t, int64_t, int64_t, int64_t, int64_t>(
    inputs, result, kAddFour);
  for (idx_t row = 0; row < kCount; ++row) {
    const auto base_row = ((kCount - row - 1) * 5 + 3) % kCount;
    if (base_row == 4 || row == 4) {
      CheckNull(result, row);
    } else {
      const auto index = NumericCast<int64_t>(row);
      CheckValue(
        result, row,
        NumericCast<int64_t>(base_row) + 10 + 2 * (index + 100) + index + 10);
    }
  }
}

TEST(scalar_executor_test,
     unary_dictionary_execution_respects_error_and_reuse_guards) {
  constexpr idx_t kDictionarySize = 8;
  constexpr idx_t kCount = 32;
  auto child = MakeFlatVector(kDictionarySize, 1);
  auto* child_data = FlatVector::GetDataMutable<int64_t>(child);
  child_data[7] = -1;
  FlatVector::ValidityMutable(child).SetInvalid(6);
  const auto sel = MakeRows(kCount, [](idx_t row, idx_t) { return row % 3; });
  Vector dictionary{LogicalType::BIGINT, kCount};
  dictionary.Slice(child, sel, kCount);
  Vector result{LogicalType::BIGINT, kCount};

  idx_t domain_invocations = 0;
  const auto twice = [&](int64_t input) {
    ++domain_invocations;
    return input * 2;
  };
  UnaryExecutor::Execute<int64_t, int64_t>(dictionary, result, twice,
                                           FunctionErrors::CANNOT_ERROR);
  ASSERT_EQ(kDictionarySize - 1, domain_invocations);
  ASSERT_EQ(VectorType::DICTIONARY_VECTOR, result.GetVectorType());

  // SereneDB always builds dictionary execution. A potentially throwing
  // operation exercises the flat fallback on the same input.
  domain_invocations = 0;
  Vector flat_result{LogicalType::BIGINT, kCount};
  UnaryExecutor::Execute<int64_t, int64_t>(
    dictionary, flat_result, twice, FunctionErrors::CAN_THROW_RUNTIME_ERROR);
  ASSERT_EQ(kCount, domain_invocations);
  ASSERT_EQ(VectorType::FLAT_VECTOR, flat_result.GetVectorType());
  for (idx_t row = 0; row < kCount; ++row) {
    const auto expected = NumericCast<int64_t>((row % 3) + 1) * 2;
    CheckValue(result, row, expected);
    CheckValue(flat_result, row, expected);
  }

  idx_t throwing_invocations = 0;
  Vector throwing_result{LogicalType::BIGINT, kCount};
  ASSERT_NO_THROW((UnaryExecutor::Execute<int64_t, int64_t>(
    dictionary, throwing_result, [&](int64_t input) {
      ++throwing_invocations;
      if (input < 0) {
        throw duckdb::InvalidInputException("unreferenced dictionary value");
      }
      return input;
    })));
  ASSERT_EQ(kCount, throwing_invocations);

  Vector optional_result{LogicalType::BIGINT, kCount};
  UnaryExecutor::Execute<int64_t, int64_t>(
    dictionary, optional_result,
    [](int64_t input) -> std::optional<int64_t> {
      if (input == 2) {
        return std::nullopt;
      }
      return input;
    },
    FunctionErrors::CANNOT_ERROR);
  for (idx_t row = 0; row < kCount; ++row) {
    if (row % 3 == 1) {
      CheckNull(optional_result, row);
    } else {
      CheckValue(optional_result, row, NumericCast<int64_t>((row % 3) + 1));
    }
  }
}

struct SelectionOutputs {
  SelectionVector* matches;
  SelectionVector* others;
};

SelectionOutputs Outputs(idx_t mode, SelectionVector& true_sel,
                         SelectionVector& false_sel) {
  return {.matches = mode == 1 ? nullptr : &true_sel,
          .others = mode == 0 ? nullptr : &false_sel};
}

void CheckMapping(const SelectionVector& input, idx_t count,
                  SelectionOutputs outputs, idx_t true_count, auto selected) {
  idx_t expected_true_count = 0;
  idx_t expected_false_count = 0;
  for (idx_t row = 0; row < count; ++row) {
    if (selected(row)) {
      if (outputs.matches) {
        ASSERT_EQ(input.get_index(row),
                  outputs.matches->get_index(expected_true_count));
      }
      ++expected_true_count;
    } else {
      if (outputs.others) {
        ASSERT_EQ(input.get_index(row),
                  outputs.others->get_index(expected_false_count));
      }
      ++expected_false_count;
    }
  }
  ASSERT_EQ(expected_true_count, true_count);
  ASSERT_EQ(count, expected_true_count + expected_false_count);
}

TEST(scalar_executor_test, selection_preserves_row_mappings_and_nulls) {
  constexpr idx_t kCount = 10;
  auto left = MakeFlatVector(kCount, 0);
  auto right = MakeConstantVector(kCount, 5);
  FlatVector::ValidityMutable(left).SetInvalid(2);
  const auto input_sel = MakeRows(
    kCount, [](idx_t row, idx_t count) { return 100 + ((row * 7) % count); });
  SelectionVector true_sel{kCount};
  SelectionVector false_sel{kCount};
  const auto check_modes = [&](auto select) {
    for (idx_t mode = 0; mode < 3; ++mode) {
      const auto outputs = Outputs(mode, true_sel, false_sel);
      const auto count = select(outputs);
      ASSERT_EQ(4, count);
      CheckMapping(input_sel, kCount, outputs, count,
                   [](idx_t row) { return row < 5 && row != 2; });
    }
  };
  check_modes([&](SelectionOutputs outputs) {
    return UnaryExecutor::Select<int64_t>(
      left, &input_sel, kCount, [](int64_t value) { return value < 5; },
      outputs.matches, outputs.others);
  });

  const auto select_less = [&](const Vector& lhs, const Vector& rhs,
                               SelectionVector* matches,
                               SelectionVector* others) {
    return BinaryExecutor::Select<int64_t, int64_t, LessThan>(
      lhs, rhs, &input_sel, kCount, matches, others);
  };
  const auto true_count = select_less(left, right, &true_sel, &false_sel);
  ASSERT_EQ(4, true_count);
  const std::span matched{true_sel.data(), true_count};
  const std::span rejected{false_sel.data(), kCount - true_count};
  ASSERT_TRUE(absl::c_contains(matched, input_sel.get_index(0)));
  ASSERT_TRUE(absl::c_contains(matched, input_sel.get_index(4)));
  ASSERT_TRUE(absl::c_contains(rejected, input_sel.get_index(2)));
  ASSERT_TRUE(absl::c_contains(rejected, input_sel.get_index(9)));

  SelectionVector true_only{kCount};
  ASSERT_EQ(true_count, select_less(left, right, &true_only, nullptr));
  for (idx_t row = 0; row < true_count; ++row) {
    ASSERT_EQ(true_sel.get_index(row), true_only.get_index(row));
  }
  SelectionVector false_only{kCount};
  ASSERT_EQ(true_count, select_less(left, right, nullptr, &false_only));
  for (idx_t row = 0; row < kCount - true_count; ++row) {
    ASSERT_EQ(false_sel.get_index(row), false_only.get_index(row));
  }

  auto constant_null = MakeConstantVector(kCount, std::nullopt);
  ASSERT_EQ(0, select_less(constant_null, right, &true_sel, &false_sel));
  for (idx_t row = 0; row < kCount; ++row) {
    ASSERT_EQ(input_sel.get_index(row), false_sel.get_index(row));
  }
  ASSERT_EQ(0, select_less(constant_null, right, &true_sel, nullptr));
  ASSERT_EQ(0, select_less(left, constant_null, &true_sel, nullptr));
  ASSERT_EQ(0, (BinaryExecutor::Select<int64_t, int64_t, LessThan>(
                 left, right, nullptr, 0, &true_sel, &false_sel)));
  // SereneDB throws on missing selection outputs in every build.
  ASSERT_THROW((BinaryExecutor::Select<int64_t, int64_t, LessThan>(
                 left, right, nullptr, kCount, nullptr, nullptr)),
               InternalException);

  auto middle = MakeConstantVector(kCount, 5);
  auto right_constant = MakeConstantVector(kCount, 0);
  const std::array<VariadicExecutor::VectorRef, 3> ternary_inputs{
    left, middle, right_constant};
  check_modes([&](SelectionOutputs outputs) {
    return VariadicExecutor::Select<TernaryLessThanSum, int64_t, int64_t,
                                    int64_t>(ternary_inputs, &input_sel, kCount,
                                             outputs.matches, outputs.others);
  });

  auto null_bound = MakeConstantVector(kCount, std::nullopt);
  const std::array<VariadicExecutor::VectorRef, 3> null_lower_inputs{
    left, null_bound, right_constant};
  const std::array<VariadicExecutor::VectorRef, 3> null_upper_inputs{
    left, middle, null_bound};
  ASSERT_EQ(
    0, (VariadicExecutor::Select<TernaryLessThanSum, int64_t, int64_t, int64_t>(
         null_lower_inputs, &input_sel, kCount, &true_sel, nullptr)));
  ASSERT_EQ(
    0, (VariadicExecutor::Select<TernaryLessThanSum, int64_t, int64_t, int64_t>(
         null_upper_inputs, &input_sel, kCount, &true_sel, nullptr)));
}

TEST(scalar_executor_test, dictionary_comparisons_fold_with_and_without_nulls) {
  constexpr idx_t kCount = 12;
  auto left_child = MakeFlatVector(kCount, 0);
  auto right_child = MakeFlatVector(kCount, 5);
  const auto dictionary_sel = MakeRows(kCount, kReversed);
  Vector left{LogicalType::BIGINT, kCount};
  Vector right{LogicalType::BIGINT, kCount};
  left.Slice(left_child, dictionary_sel, kCount);
  right.Slice(right_child, dictionary_sel, kCount);
  const auto input_sel = MakeRows(kCount, kComparisonInput);

  for (bool nullable : {false, true}) {
    if (nullable) {
      FlatVector::ValidityMutable(left_child).SetInvalid(3);
      left.Slice(left_child, dictionary_sel, kCount);
    }
    for (idx_t mode = 0; mode < 3; ++mode) {
      SelectionVector true_sel{kCount};
      SelectionVector false_sel{kCount};
      const auto outputs = Outputs(mode, true_sel, false_sel);
      const auto not_equal_count =
        BinaryExecutor::Select<int64_t, int64_t, NotEquals>(
          left, right, &input_sel, kCount, outputs.matches, outputs.others);
      const auto greater_equal_count =
        BinaryExecutor::Select<int64_t, int64_t, GreaterThanEquals>(
          left, right, &input_sel, kCount, outputs.matches, outputs.others);
      ASSERT_EQ(kCount - (nullable ? 1 : 0), not_equal_count);
      ASSERT_EQ(0, greater_equal_count);
    }
  }
}

TEST(scalar_executor_test,
     dictionary_and_constant_comparisons_preserve_row_mappings) {
  constexpr idx_t kCount = 12;
  auto child = MakeFlatVector(kCount, 0);
  const auto dictionary_sel = MakeRows(kCount, kReversed);
  const auto input_sel = MakeRows(kCount, kComparisonInput);
  Vector dictionary{LogicalType::BIGINT, kCount};
  dictionary.Slice(child, dictionary_sel, kCount);
  auto constant = MakeConstantVector(kCount, 5);
  auto null_constant = MakeConstantVector(kCount, 5);
  duckdb::ConstantVector::SetNull(null_constant, true);

  for (bool nullable : {false, true}) {
    if (nullable) {
      FlatVector::ValidityMutable(child).SetInvalid(3);
      dictionary.Slice(child, dictionary_sel, kCount);
    }
    for (bool constant_is_null : {false, true}) {
      const auto& constant_input = constant_is_null ? null_constant : constant;
      for (bool constant_left : {false, true}) {
        const auto& left = constant_left ? constant_input : dictionary;
        const auto& right = constant_left ? dictionary : constant_input;
        for (idx_t mode = 0; mode < 3; ++mode) {
          SelectionVector true_sel{kCount};
          SelectionVector false_sel{kCount};
          const auto outputs = Outputs(mode, true_sel, false_sel);
          const auto true_count =
            BinaryExecutor::Select<int64_t, int64_t, GreaterThanEquals>(
              left, right, &input_sel, kCount, outputs.matches, outputs.others);
          CheckMapping(input_sel, kCount, outputs, true_count, [&](idx_t row) {
            const auto child_index = dictionary_sel.get_index(row);
            const bool valid =
              !constant_is_null && (!nullable || child_index != 3);
            return valid &&
                   (constant_left ? 5 >= child_index : child_index >= 5);
          });
        }
      }
    }
  }
}

TEST(scalar_executor_test, operator_calling_conventions) {
  constexpr idx_t kCount = 4;
  auto a = MakeFlatVector(kCount, 1);
  auto b = MakeFlatVector(kCount, 2);
  auto c = MakeFlatVector(kCount, 3);
  auto d = MakeFlatVector(kCount, 4);
  Vector result{LogicalType::BIGINT, kCount};

  UnaryExecutor::Execute<int64_t, int64_t, UnaryAddOne>(a, result);
  CheckValue(result, 0, 2);
  UnaryGenericState state{.offset = 10, .null_value = 3};
  UnaryExecutor::GenericExecute<int64_t, int64_t, UnaryGenericAdd>(a, result,
                                                                   state, true);
  CheckValue(result, 0, 11);
  CheckNull(result, 2);

  Vector string_input{Value{"executor"}, count_t{kCount}};
  Vector string_result{LogicalType::VARCHAR, kCount};
  UnaryExecutor::ExecuteString<string_t, string_t, UnaryStringCopy>(
    string_input, string_result);
  ASSERT_EQ("executor", string_result.GetValue(0).ToString());

  BinaryExecutor::Execute<int64_t, int64_t, int64_t, BinaryAdd>(a, b, result);
  CheckValue(result, 0, 3);
  BinaryExecutor::ExecuteStandard<int64_t, int64_t, int64_t, BinaryTypedAdd>(
    a, b, result);
  CheckValue(result, 0, 3);
  BinaryExecutor::Execute<int64_t, int64_t, int64_t, BinaryAdd,
                          RuntimeNullBinaryWrapper>(a, b, result);
  CheckNull(result, 0);
  CheckValue(result, 1, 5);

  TernaryExecutor::ExecuteStandard<int64_t, int64_t, int64_t, int64_t,
                                   TernaryAdd>(a, b, c, result);
  CheckValue(result, 0, 6);
  TernaryExecutor::Execute<int64_t, int64_t, int64_t, int64_t>(
    a, b, c, result,
    [](int64_t left, int64_t middle, int64_t right) -> std::optional<int64_t> {
      if (left == 2) {
        return std::nullopt;
      }
      return left + middle + right;
    });
  CheckNull(result, 1);

  const std::array<VariadicExecutor::VectorRef, 4> inputs{a, b, c, d};
  VariadicExecutor::ExecuteStandard<int64_t, QuaternaryAdd, int64_t, int64_t,
                                    int64_t, int64_t>(inputs, result);
  CheckValue(result, 0, 10);
  VariadicExecutor::Execute<int64_t, int64_t, int64_t, int64_t, int64_t>(
    inputs, result, kAddFour);
  CheckValue(result, 3, 22);
}

TEST(scalar_executor_test, inconsistent_vector_sizes_throw) {
  // SereneDB throws on mismatched sizes even in builds with assertions.
  auto short_vector = MakeFlatVector(3);
  auto long_vector = MakeFlatVector(4);
  Vector result{LogicalType::BIGINT, 4};
  ASSERT_THROW((BinaryExecutor::Execute<int64_t, int64_t, int64_t>(
                 short_vector, long_vector, result, kAdd)),
               InternalException);

  auto third = MakeFlatVector(3);
  ASSERT_THROW((TernaryExecutor::Execute<int64_t, int64_t, int64_t, int64_t>(
                 short_vector, long_vector, third, result,
                 [](int64_t a, int64_t b, int64_t c) { return a + b + c; })),
               InternalException);

  const std::array<VariadicExecutor::VectorRef, 4> inputs{short_vector, third,
                                                          long_vector, third};
  ASSERT_THROW(
    (VariadicExecutor::Execute<int64_t, int64_t, int64_t, int64_t, int64_t>(
      inputs, result, kAddFour)),
    InternalException);
}

}  // namespace
