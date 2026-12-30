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

#include "server/function/scalar/operator/bignum.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bitset>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/types/bignum.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/size.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/bignum.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/operator/operators.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

constexpr size_t kMaxSteps = 16;

struct BignumInfo final : ScalarFunctionInfo {
  explicit BignumInfo(BignumOperator op) : op{op} {}

  BignumOperator op;
};

struct BignumValue {
  bool operator==(const BignumValue&) const = default;

  uint8_t index;
  bool is_step;
};

struct BignumStep {
  bool operator==(const BignumStep&) const = default;

  BignumOperator op;
  BignumValue left;
  BignumValue right;
};

struct BignumFormula final : FunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<BignumFormula>(*this);
  }
  bool Equals(const FunctionData& other) const final {
    return steps == downCast<BignumFormula>(other).steps;
  }

  absl::InlinedVector<BignumStep, 4> steps;
};

const BignumFormula& FormulaOf(const BoundFunctionExpression& call) {
  return downCast<BignumFormula>(*call.BindInfo());
}

std::string_view SymbolOf(BignumOperator op) {
  using enum BignumOperator;
  switch (op) {
    case Add:
      return "+";
    case Negate:
    case Subtract:
      return "-";
    case Multiply:
      return "*";
    case Divide:
      return "//";
    case Modulo:
      return "%";
  }
}

std::string ToString(const BignumFormula& formula, BignumValue value,
                     const auto& argument_name) {
  if (!value.is_step) {
    return argument_name(value.index);
  }
  const auto& [op, left, right] = formula.steps[value.index];
  if (op == BignumOperator::Negate) {
    return absl::StrCat("-(", ToString(formula, right, argument_name), ")");
  }
  const std::array operands{
    ToString(formula, left, argument_name),
    ToString(formula, right, argument_name),
  };
  return OperatorToString(QualifiedName{Identifier{SymbolOf(op)}}, operands);
}

BignumValue ResultOf(const BignumFormula& formula) {
  return {static_cast<uint8_t>(formula.steps.size() - 1), true};
}

bool IsDivision(BignumOperator op) {
  return op == BignumOperator::Divide || op == BignumOperator::Modulo;
}

constexpr uint8_t kNoArgument = 0xFF;
constexpr uint8_t kSeveralArguments = 0xFE;

uint8_t OnlyArgumentOf(uint8_t left, uint8_t right) {
  if (left == kNoArgument || left == right) {
    return right;
  }
  return right == kNoArgument ? left : kSeveralArguments;
}

struct BignumArgument {
  bignum::Stored<bignum::Numbers> stored;
  bignum::Operand operand;
  bool is_constant = false;
  bool has_steps = false;
};

struct BignumStepState {
  bignum::Numbers numbers;
  bignum::Operand operand;
  std::unique_ptr<bignum::Divisor> divisor;
  uint8_t argument;
  bool is_kept = false;
};

struct BignumState final : FunctionLocalState {
  explicit BignumState(Allocator& allocator) : inner_texts{allocator} {}

  std::unique_ptr<BignumArgument[]> arguments;
  std::unique_ptr<BignumStepState[]> steps;
  irs::ScratchVector<bignum_t> entries;
  ArenaAllocator inner_texts;
  bignum::Results results;
};

void LoadDivisor(bignum::Operand& operand, idx_t count,
                 bignum::Divisor& divisor) {
  operand.LeaveOutLong(count);
  divisor.Load(operand, count);
}

std::unique_ptr<FunctionLocalState> InitBignumState(
  ExpressionState& state, const BoundFunctionExpression& call, FunctionData*) {
  auto result = std::make_unique<BignumState>(state.GetAllocator());
  const auto& children = call.GetChildren();
  auto& arguments = result->arguments;
  arguments = std::make_unique_for_overwrite<BignumArgument[]>(children.size());
  for (size_t i = 0; i != children.size(); ++i) {
    if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      continue;
    }
    const auto& value =
      downCast<BoundConstantExpression>(*children[i]).GetValue();
    if (!value.IsNull()) {
      const bignum_t number{value.GetValueUnsafe<string_t>()};
      arguments[i].operand.Load(&number, ConstantVector::ZERO_VECTOR, 0,
                                bignum::kRunRows);
      arguments[i].is_constant = true;
    }
  }

  const auto& formula = FormulaOf(call).steps;
  auto& steps = result->steps;
  steps = std::make_unique_for_overwrite<BignumStepState[]>(formula.size());
  const auto argument_of = [&](BignumValue value) {
    return value.is_step                        ? steps[value.index].argument
           : arguments[value.index].is_constant ? kNoArgument
                                                : value.index;
  };
  for (size_t i = 0; i != formula.size(); ++i) {
    const auto& [op, left, right] = formula[i];
    auto& step = steps[i];
    const auto argument = OnlyArgumentOf(argument_of(left), argument_of(right));
    const bool is_last = i + 1 == formula.size();
    step.argument =
      is_last || argument == kNoArgument ? kSeveralArguments : argument;
    for (const auto value : {left, right}) {
      if (value.is_step) {
        auto& operand = steps[value.index];
        operand.is_kept |= operand.argument != step.argument;
      }
    }
    if (IsDivision(op)) {
      step.divisor = std::make_unique_for_overwrite<bignum::Divisor>();
      if (!right.is_step && arguments[right.index].is_constant) {
        LoadDivisor(arguments[right.index].operand, bignum::kRunRows,
                    *step.divisor);
      }
    }
  }
  return result;
}

class BignumInput {
 public:
  BignumInput(const Vector& vector, const UnifiedVectorFormat& format,
              idx_t rows, BignumArgument& argument)
    : _is_constant{argument.is_constant ||
                   vector.GetVectorType() == VectorType::CONSTANT_VECTOR},
      _values{UnifiedVectorFormat::GetData<bignum_t>(format)},
      _entries{format.sel->data()},
      _argument{argument} {
    if (_argument.is_constant) {
      return;
    }
    if (_is_constant) {
      _argument.operand.Load(_values, _entries, 0,
                             std::min<idx_t>(rows, bignum::kRunRows));
    } else if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
      _is_decoded = _argument.stored.Decode(vector, format, rows);
    }
  }

  bool IsConstant() const { return _is_constant; }
  bool IsDecoded() const { return _is_decoded; }

  const bignum_t& operator[](idx_t row) const {
    return _values[_entries ? _entries[row] : row];
  }

  void Load(const sel_t* rows, idx_t begin, idx_t count) const {
    SDB_ASSERT(!_is_constant);
    if (_is_decoded) {
      Load(_argument.stored.Entries(), rows, begin, count, _argument.operand);
    } else if (_entries) {
      std::array<sel_t, bignum::kRunRows> room;
      const auto entries =
        RowsInOrder(_entries, rows, begin, count, room.data());
      _argument.operand.Load(_values, entries.data(), 0, count);
    } else {
      _argument.operand.Load(_values, rows, begin, count);
    }
  }

  void Load(const bignum::Numbers& numbers, const sel_t* rows, idx_t begin,
            idx_t count, bignum::Operand& operand) const {
    std::array<sel_t, bignum::kRunRows> room;
    operand.Load(numbers,
                 RowsInOrder(_entries, rows, begin, count, room.data()));
  }

 private:
  bool _is_constant;
  bool _is_decoded = false;
  const bignum_t* _values;
  const sel_t* _entries;
  BignumArgument& _argument;
};

class BignumEvaluator {
 public:
  BignumEvaluator(const DataChunk& args,
                  std::span<const UnifiedVectorFormat> formats, idx_t rows,
                  ExpressionState& state, ArenaAllocator& texts)
    : _call{downCast<BoundFunctionExpression>(state.expr)},
      _formula{FormulaOf(_call)},
      _state{
        downCast<BignumState>(*ExecuteFunctionState::GetFunctionState(state))},
      _texts{texts},
      _inner_arithmetic{_state.inner_texts, state.TryGetContext()},
      _arithmetic{texts, state.TryGetContext()} {
    _state.inner_texts.Reset();
    _inputs.reserve(formats.size());
    for (size_t i = 0; i != formats.size(); ++i) {
      _inputs.emplace_back(args.data[i], formats[i], rows, _state.arguments[i]);
    }
    for (size_t i = 0; i != formats.size(); ++i) {
      if (!_inputs[i].IsDecoded()) {
        continue;
      }
      auto& argument = _state.arguments[i];
      if (argument.stored.IsNew()) {
        argument.has_steps = false;
        argument.has_steps = ComputeEntries(i, formats[i].validity);
      }
      _known[i] = argument.has_steps;
    }
    for (uint8_t i = 0; i != _formula.steps.size(); ++i) {
      if (IsKnown(i)) {
        continue;
      }
      _computed.push_back(i);
      const auto& [op, left, right] = _formula.steps[i];
      for (const auto [index, is_step] : {left, right}) {
        const auto bit = uint64_t{1} << index;
        if (!is_step) {
          _loaded_arguments |= _inputs[index].IsConstant() ? 0 : bit;
        } else if (IsKnown(index)) {
          _loaded_steps |= bit;
        }
      }
      if (IsDivision(op) && IsConstant(right) &&
          !_state.arguments[right.index].is_constant) {
        LoadDivisor(OperandOf(right), std::min<idx_t>(rows, bignum::kRunRows),
                    *_state.steps[i].divisor);
      }
    }
  }

  void Evaluate(const sel_t* rows, idx_t begin, idx_t count, bignum_t* out) {
    _left_out.reset();
    irs::ForEachSetBit(_loaded_arguments, [&](uint32_t argument) {
      _inputs[argument].Load(rows, begin, count);
    });
    irs::ForEachSetBit(_loaded_steps, [&](uint32_t i) {
      auto& step = _state.steps[i];
      _inputs[step.argument].Load(step.numbers, rows, begin, count,
                                  step.operand);
    });
    Compute(_computed, count, _texts, out);
    if (_left_out.any()) {
      for (idx_t row = 0; row != count; ++row) {
        if (_left_out[row]) {
          out[row] = EvaluateRow(rows ? rows[begin + row] : begin + row);
        }
      }
    }
  }

 private:
  bool ComputeEntries(uint8_t argument, const ValidityMask& validity) {
    constexpr idx_t kMostEntries = 4 * STANDARD_VECTOR_SIZE;
    const auto size = _state.arguments[argument].stored.Size();
    if (size > kMostEntries) {
      return false;
    }
    absl::InlinedVector<uint8_t, 4> steps;
    for (uint8_t i = 0; i != _formula.steps.size(); ++i) {
      auto& step = _state.steps[i];
      if (step.argument != argument) {
        continue;
      }
      steps.push_back(i);
      if (step.is_kept) {
        if (!ComputeEntries(steps, size)) {
          return false;
        }
        step.numbers.Decode({_state.entries.data(), size}, validity);
      }
    }
    return !steps.empty();
  }

  bool ComputeEntries(std::span<const uint8_t> steps, idx_t size) {
    auto& argument = _state.arguments[_state.steps[steps.back()].argument];
    auto* const out = irs::RoomFor(_state.entries, size);
    std::array<sel_t, bignum::kRunRows> entries;
    _left_out.reset();
    for (idx_t begin = 0; begin < size && _left_out.none();
         begin += entries.size()) {
      const auto count = std::min<idx_t>(entries.size(), size - begin);
      absl::c_iota(entries, begin);
      argument.operand.Load(argument.stored.Entries(),
                            std::span{entries}.first(count));
      Compute(steps, count, _state.inner_texts, out + begin);
    }
    return _left_out.none();
  }

  bool IsLast(size_t step) const { return step + 1 == _formula.steps.size(); }

  bool IsKnown(size_t step) const {
    const auto argument = _state.steps[step].argument;
    return argument != kSeveralArguments && _known[argument];
  }

  bool IsConstant(BignumValue value) const {
    return !value.is_step && _inputs[value.index].IsConstant();
  }

  bignum::Operand& OperandOf(BignumValue value) const {
    return value.is_step ? _state.steps[value.index].operand
                         : _state.arguments[value.index].operand;
  }

  void FindLeftOut(const bignum::Operand& operand, idx_t count) {
    if (operand.HasLong()) {
      for (idx_t row = 0; row != count; ++row) {
        _left_out[row] = _left_out[row] || operand.IsLeftOut(row);
      }
    }
  }

  void LeaveOutLong(bignum::Operand& operand, idx_t count) {
    operand.LeaveOutLong(count);
    FindLeftOut(operand, count);
  }

  void Compute(std::span<const uint8_t> steps, idx_t count,
               ArenaAllocator& texts, bignum_t* out) {
    for (const auto step : steps) {
      if (_left_out.count() == count) {
        return;
      }
      Compute(step, count);
      if (step != steps.back()) {
        _state.steps[step].operand.Load(_state.results, count);
      } else {
        bignum::WriteRun(texts, _state.results, count, out);
      }
    }
  }

  void Compute(size_t step, idx_t count) {
    using enum BignumOperator;
    const auto& [op, left_value, right_value] = _formula.steps[step];
    auto& left = OperandOf(left_value);
    auto& right = OperandOf(right_value);
    auto& results = _state.results;
    FindLeftOut(left, count);
    FindLeftOut(right, count);
    switch (op) {
      case Negate:
        bignum::NegateRun(right, count, results);
        break;
      case Add:
      case Subtract:
        if (std::max(left.Bits(), right.Bits()) == bignum::kRunBits) {
          LeaveOutLong(left, count);
          LeaveOutLong(right, count);
        }
        bignum::AddRun(left, right, op == Subtract, count, results);
        break;
      case Multiply:
        if (left.Bits() + right.Bits() > bignum::kRunBits) {
          LeaveOutLong(left, count);
          LeaveOutLong(right, count);
        }
        bignum::MultiplyRun(left, right, count, results);
        break;
      case Divide:
      case Modulo:
        auto& divisor = *_state.steps[step].divisor;
        if (!IsConstant(right_value)) {
          LoadDivisor(right, count, divisor);
          FindLeftOut(right, count);
        }
        if (divisor.HasZero()) {
          for (idx_t row = 0; row != count; ++row) {
            _left_out[row] = _left_out[row] || right.IsZero(row);
          }
        }
        bignum::DivideRun(left, divisor, op == Modulo, count, results);
        break;
    }
  }

  bignum_t EvaluateRow(idx_t row) {
    using enum BignumOperator;
    std::array<bignum_t, kMaxSteps> results;
    const auto number = [&](BignumValue value) -> const bignum_t& {
      return value.is_step ? results[value.index] : _inputs[value.index][row];
    };
    for (size_t step = 0; step != _formula.steps.size(); ++step) {
      const auto& [op, left_value, right_value] = _formula.steps[step];
      const auto& left = number(left_value);
      const auto& right = number(right_value);
      auto& arithmetic = IsLast(step) ? _arithmetic : _inner_arithmetic;
      results[step] = [&] {
        switch (op) {
          case Negate:
            return bignum::Negate(IsLast(step) ? _texts : _state.inner_texts,
                                  right);
          case Add:
          case Subtract:
            return arithmetic.Add(left, right, op == Subtract);
          case Multiply:
            return arithmetic.Multiply(left, right);
          case Divide:
          case Modulo:
            if (bignum::IsZero(right)) {
              ThrowByZero(step);
            }
            return arithmetic.Divide(left, right, op == Modulo);
        }
      }();
    }
    return results[_formula.steps.size() - 1];
  }

  [[noreturn]] IRS_NO_INLINE void ThrowByZero(size_t step) const {
    ThrowDivisionByZero(
      IsLast(step)
        ? _call.ToString()
        : ToString(_formula, {static_cast<uint8_t>(step), true}, [&](size_t i) {
            return _call.GetChildren()[i]->ToString();
          }));
  }

  std::bitset<bignum::kRunRows> _left_out;
  std::bitset<kMaxSteps + 1> _known;
  uint64_t _loaded_arguments = 0;
  uint64_t _loaded_steps = 0;
  absl::InlinedVector<uint8_t, 8> _computed;
  absl::InlinedVector<BignumInput, 2> _inputs;
  const BoundFunctionExpression& _call;
  const BignumFormula& _formula;
  BignumState& _state;
  ArenaAllocator& _texts;
  bignum::Arithmetic _inner_arithmetic;
  bignum::Arithmetic _arithmetic;
};

void EvaluateBignum(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto count = args.size();
  result.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(result, count);
  auto* const out = FlatVector::GetDataMutable<bignum_t>(result);
  auto& validity = FlatVector::ValidityMutable(result);
  validity.Reset(count);
  absl::InlinedVector<UnifiedVectorFormat, 2> formats(args.ColumnCount());
  for (size_t i = 0; i != formats.size(); ++i) {
    args.data[i].ToUnifiedFormat(formats[i]);
    validity.Combine(formats[i].validity, *formats[i].sel, count);
  }

  std::array<sel_t, STANDARD_VECTOR_SIZE> valid;
  const auto* const rows =
    validity.CheckAllValid(count) ? nullptr : valid.data();
  const auto size =
    rows ? validity.SelectValid(nullptr, {}, 0, count, valid.data()) : count;
  BignumEvaluator evaluator{args, formats, size, state,
                            StringVector::GetStringAllocator(result)};
  std::array<bignum_t, bignum::kRunRows> run;
  for (idx_t begin = 0; begin < size; begin += run.size()) {
    const auto run_size = std::min<idx_t>(run.size(), size - begin);
    evaluator.Evaluate(rows, begin, run_size, rows ? run.data() : out + begin);
    if (rows) {
      for (idx_t row = 0; row != run_size; ++row) {
        out[rows[begin + row]] = run[row];
      }
    }
  }
  irs::CertifyPayloads(result);
}

void NegateBignum(DataChunk& args, ExpressionState&, Vector& result) {
  auto& arena = StringVector::GetStringAllocator(result);
  UnaryExecutor::Execute<bignum_t, bignum_t>(
    args.data[0], result, [&](const bignum_t& value) IRS_FORCE_INLINE {
      return bignum::Negate(arena, value);
    });
  irs::CertifyPayloads(result);
}

std::unique_ptr<FunctionData> BindBignum(BindScalarFunctionInput& input) {
  using enum BignumOperator;
  auto& function = input.GetBoundFunction();
  const auto op = downCast<BignumInfo>(function.GetExtraFunctionInfo()).op;
  if (op == Divide || op == Modulo) {
    const auto divisor = input.TryGetConstant(1);
    if (divisor && !divisor->IsNull() &&
        !bignum::IsZero(bignum_t{divisor->GetValueUnsafe<string_t>()})) {
      function.SetErrorMode(FunctionErrors::CANNOT_ERROR);
    }
  }
  auto formula = std::make_unique<BignumFormula>();
  formula->steps.push_back({
    .op = op,
    .left = {0, false},
    .right = {static_cast<uint8_t>(op == Negate ? 0 : 1), false},
  });
  return formula;
}

std::string FormulaToString(FunctionToStringInput& input) {
  const auto& formula = downCast<BignumFormula>(*input.bind_data);
  return ToString(formula, ResultOf(formula),
                  [&](size_t i) { return input.children[i]->ToString(); });
}

void SerializeFormula(Serializer& serializer,
                      const optional_ptr<FunctionData> bind_data,
                      const BoundScalarFunction&) {
  const auto& formula = downCast<BignumFormula>(*bind_data);
  serializer.WriteProperty(200, "formula",
                           ToString(formula, ResultOf(formula), [](size_t i) {
                             return absl::StrCat("$", i + 1);
                           }));
}

std::unique_ptr<ParsedExpression> UnbindValue(
  const BignumFormula& formula, BignumValue value,
  const std::vector<std::unique_ptr<ParsedExpression>>& arguments) {
  if (!value.is_step) {
    return arguments[value.index]->Copy();
  }
  const auto& [op, left, right] = formula.steps[value.index];
  std::vector<std::unique_ptr<ParsedExpression>> operands;
  if (op != BignumOperator::Negate) {
    operands.push_back(UnbindValue(formula, left, arguments));
  }
  operands.push_back(UnbindValue(formula, right, arguments));
  return FunctionExpression::Builtin(Identifier{SymbolOf(op)},
                                     std::move(operands));
}

std::unique_ptr<ParsedExpression> UnbindFormula(FunctionUnbindInput& input) {
  const auto& formula = FormulaOf(input.expression);
  return UnbindValue(formula, ResultOf(formula), input.children);
}

std::unique_ptr<Expression> MergeFormula(BoundFunctionExpression& call);

BoundFunctionExpression* MergeableCall(Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& call = downCast<BoundFunctionExpression>(expr);
  return call.Function().GetExecutionRewriteCallback() == MergeFormula
           ? &call
           : nullptr;
}

bool AreSame(const Expression& left, const Expression& right) {
  return !left.IsVolatile() && left.Equals(right);
}

struct MergedCalls {
  size_t planned_steps = 1;
  bool can_throw = false;
  std::unique_ptr<BignumFormula> formula = std::make_unique<BignumFormula>();
  std::vector<std::unique_ptr<Expression>> arguments;
};

BignumValue TakeOperand(MergedCalls& merged,
                        std::unique_ptr<Expression>& operand);

BignumValue TakeCall(MergedCalls& merged, BoundFunctionExpression& call) {
  auto& operands = call.GetChildrenMutable();
  const auto left = TakeOperand(merged, operands.front());
  const auto right =
    operands.size() == 1 ? left : TakeOperand(merged, operands.back());
  merged.can_throw |= call.NodeCanThrow();
  merged.formula->steps.push_back({
    .op = FormulaOf(call).steps.front().op,
    .left = left,
    .right = right,
  });
  return ResultOf(*merged.formula);
}

BignumValue TakeOperand(MergedCalls& merged,
                        std::unique_ptr<Expression>& operand) {
  if (auto* const call = MergeableCall(*operand);
      call && merged.planned_steps != kMaxSteps) {
    ++merged.planned_steps;
    return TakeCall(merged, *call);
  }
  auto& arguments = merged.arguments;
  const auto known = absl::c_find_if(arguments, [&](const auto& argument) {
    return AreSame(*argument, *operand);
  });
  const auto index = static_cast<uint8_t>(known - arguments.begin());
  if (known == arguments.end()) {
    arguments.push_back(std::move(operand));
  }
  return {index, false};
}

std::unique_ptr<Expression> MergeFormula(BoundFunctionExpression& call) {
  const auto& operands = call.GetChildren();
  if (absl::c_none_of(
        operands,
        [](const auto& operand) { return MergeableCall(*operand); }) &&
      (operands.size() == 1 || !AreSame(*operands[0], *operands[1]))) {
    return nullptr;
  }
  MergedCalls merged;
  TakeCall(merged, call);
  ScalarFunction function{
    call.Function().GetName(),
    std::vector<LogicalType>(merged.arguments.size(), LogicalType::BIGNUM),
    LogicalType::BIGNUM,
    EvaluateBignum,
    nullptr,
    nullptr,
    InitBignumState,
  };
  if (merged.can_throw) {
    function.SetFallible();
  }
  function.SetToStringCallback(FormulaToString);
  function.SetUnbindCallback(UnbindFormula);
  function.SetSerializeCallback(SerializeFormula);
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction{function}, std::move(merged.arguments),
    std::move(merged.formula));
}

}  // namespace

ScalarFunction BignumArithmetic(BignumOperator op, Identifier name) {
  const bool is_negation = op == BignumOperator::Negate;
  ScalarFunction function{
    std::move(name),
    std::vector<LogicalType>(is_negation ? 1 : 2, LogicalType::BIGNUM),
    LogicalType::BIGNUM,
    is_negation ? NegateBignum : EvaluateBignum,
    BindBignum,
    nullptr,
    is_negation ? nullptr : InitBignumState,
  };
  if (!is_negation) {
    function.SetFallible();
  }
  function.SetExtraFunctionInfo<BignumInfo>(op);
  function.SetExecutionRewriteCallback(MergeFormula);
  return function;
}

}  // namespace duckdb
