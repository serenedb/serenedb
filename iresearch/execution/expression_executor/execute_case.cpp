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

#include "iresearch/common/uhugeint.hpp"
#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct SwitchState : public OperandState {
  SwitchState(const Expression& expr, ExpressionExecutorState& root)
    : OperandState(expr, root),
      can_blend(VectorOperations::CanBlend(expr.GetReturnType())) {}

  const bool can_blend;
  SelectionVector positions;
  SelectionVector taken;
};

}  // namespace

class ExpressionExecutor::Switch {
 public:
  Switch(ExpressionExecutor& executor, ExpressionState& state,
         const SelectionVector* sel, idx_t count, Vector& result)
    : executor(executor),
      state(downCast<SwitchState>(state)),
      sel(sel),
      count(count),
      result(result),
      undecided(count, true) {}

  bool IsDecided() const { return !undecided.Any(); }

  void ExecuteWhen(idx_t condition, idx_t value) {
    const auto rows = executor.MatchOperand(state, condition, sel, undecided);
    undecided -= rows;
    ExecuteFor(rows, value);
  }

  void ExecuteElse(idx_t value) { ExecuteFor(undecided, value); }

  void ExecuteNotNull(idx_t value) {
    const auto needed = undecided.Count();
    const bool on_all_rows = RunsOnAllRows(value, needed);
    const auto executed = on_all_rows ? count : needed;
    auto& values = Execute(
      value, on_all_rows ? sel : &state.Locate(undecided, sel), executed);
    const auto valid = RowMask::OfValid(values, executed);
    auto rows = on_all_rows ? valid : valid.Spread(undecided);
    rows &= undecided;
    undecided -= rows;
    const auto row_count = rows.Count();
    if (row_count == count) {
      result.Reference(values);
    } else if (row_count > 0 && on_all_rows && state.can_blend) {
      VectorOperations::Blend(values, rows, result);
    } else if (row_count > 0) {
      const auto& taken =
        state.Place(on_all_rows ? rows : valid, nullptr, state.taken);
      values.Slice(taken, row_count);
      FillRows(values, rows, row_count);
    }
  }

 private:
  bool RunsOnAllRows(idx_t operand, idx_t needed) const {
    return executor.RunsOnAllRows(state, operand, needed, count);
  }

  void Execute(idx_t operand, const SelectionVector* rows, idx_t row_count,
               Vector& target) {
    auto& operand_state = *state.child_states[operand];
    executor.Execute(operand_state.expr, &operand_state, rows, row_count,
                     target);
  }

  Vector& Execute(idx_t operand, const SelectionVector* rows, idx_t row_count) {
    state.intermediate_chunk.ResetColumn(operand);
    auto& values = state.intermediate_chunk.data[operand];
    Execute(operand, rows, row_count, values);
    return values;
  }

  void ExecuteFor(const RowMask& rows, idx_t value) {
    const auto row_count = rows.Count();
    if (row_count == 0) {
      return;
    }
    if (row_count == count) {
      Execute(value, sel, count, result);
      return;
    }
    if (!state.can_blend || !RunsOnAllRows(value, row_count)) {
      FillRows(Execute(value, &state.Locate(rows, sel), row_count), rows,
               row_count);
      return;
    }
    const auto& values = Execute(value, sel, count);
    auto null_rows = rows;
    null_rows -= RowMask::OfValid(values, count);
    VectorOperations::SetNull(result, null_rows);
    if (values.GetVectorType() != VectorType::CONSTANT_VECTOR ||
        !ConstantVector::IsNull(values)) {
      VectorOperations::Blend(values, rows, result);
    }
  }

  void FillRows(const Vector& values, const RowMask& rows, idx_t row_count) {
    executor.FillSwitch(values, result,
                        state.Place(rows, nullptr, state.positions), row_count);
  }

  ExpressionExecutor& executor;
  SwitchState& state;
  const SelectionVector* sel;
  const idx_t count;
  Vector& result;
  RowMask undecided;
};

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundCaseExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<SwitchState>(expr, root);
  for (auto& case_check : expr.CaseChecks()) {
    result->AddOperand(*case_check.when_expr);
    result->initialize.back() = false;
    result->AddOperand(*case_check.then_expr);
  }
  result->AddOperand(expr.Else());
  result->Finalize();
  return result;
}

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeCoalesce(
  const BoundOperatorExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<SwitchState>(expr, root);
  for (auto& child : expr.GetChildren()) {
    result->AddOperand(*child);
  }
  result->Finalize();
  return result;
}

void ExpressionExecutor::Execute(const BoundCaseExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  Switch rows(*this, *state, sel, count, result);
  const auto otherwise = expr.CaseChecks().size() * 2;
  for (idx_t when = 0; when < otherwise && !rows.IsDecided(); when += 2) {
    rows.ExecuteWhen(when, when + 1);
  }
  rows.ExecuteElse(otherwise);
}

void ExpressionExecutor::ExecuteCoalesce(ExpressionState& state,
                                         const SelectionVector* sel,
                                         idx_t count, Vector& result) {
  Switch rows(*this, state, sel, count, result);
  const auto last = state.child_states.size() - 1;
  for (idx_t value = 0; value < last && !rows.IsDecided(); value++) {
    rows.ExecuteNotNull(value);
  }
  rows.ExecuteElse(last);
}

template<typename T>
void TemplatedFillLoop(const Vector& vector, Vector& result,
                       const SelectionVector& sel, sel_t count) {
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto res = FlatVector::GetDataMutable<T>(result);
  auto& result_mask = FlatVector::ValidityMutable(result);
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    auto data = ConstantVector::GetData<T>(vector);
    if (ConstantVector::IsNull(vector)) {
      for (idx_t i = 0; i < count; i++) {
        result_mask.SetInvalid(sel.get_index(i));
      }
    } else {
      for (idx_t i = 0; i < count; i++) {
        res[sel.get_index(i)] = *data;
      }
    }
  } else {
    auto entries = vector.Values<T>();
    for (idx_t i = 0; i < count; i++) {
      auto entry = entries[i];
      auto res_idx = sel.get_index(i);
      if (entry.IsValid()) {
        res[res_idx] = entry.GetValue();
      } else {
        result_mask.SetInvalid(res_idx);
      }
    }
  }
}

void ValidityFillLoop(const Vector& vector, Vector& result,
                      const SelectionVector& sel, sel_t count) {
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto& result_mask = FlatVector::ValidityMutable(result);
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (ConstantVector::IsNull(vector)) {
      for (idx_t i = 0; i < count; i++) {
        result_mask.SetInvalid(sel.get_index(i));
      }
    }
  } else {
    auto entries = vector.Validity();
    if (!entries.CanHaveNull()) {
      return;
    }
    for (idx_t i = 0; i < count; i++) {
      if (!entries.IsValid(i)) {
        result_mask.SetInvalid(sel.get_index(i));
      }
    }
  }
}

static void ListFillLoop(const Vector& vector, Vector& result,
                         const SelectionVector& sel, sel_t count) {
  result.SetVectorType(VectorType::FLAT_VECTOR);
  const auto offset = ListVector::GetListSize(result);
  auto& list_child = ListVector::GetChild(vector);
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    auto& result_mask = FlatVector::ValidityMutable(result);
    if (ConstantVector::IsNull(vector)) {
      for (idx_t i = 0; i < count; i++) {
        result_mask.SetInvalid(sel.get_index(i));
      }
      return;
    }
    const auto entry = ConstantVector::GetData<list_entry_t>(vector)[0];
    Vector elements(list_child, entry.offset, entry.offset + entry.length);
    ListVector::Append(result, elements, entry.length);
    auto res = FlatVector::GetDataMutable<list_entry_t>(result);
    for (idx_t i = 0; i < count; i++) {
      res[sel.get_index(i)] = list_entry_t(offset, entry.length);
    }
    return;
  }

  auto entries = vector.Values<list_entry_t>();
  idx_t selected = 0;
  bool in_order = true;
  for (idx_t i = 0; i < count; i++) {
    auto entry = entries[i];
    if (!entry.IsValid()) {
      continue;
    }
    const auto& list_entry = entry.GetValue();
    in_order =
      in_order && (list_entry.length == 0 || list_entry.offset == selected);
    selected += list_entry.length;
  }
  if (in_order && selected == ListVector::GetListSize(vector)) {
    ListVector::Append(result, list_child, selected);
  } else {
    SelectionVector child_sel(selected);
    idx_t child_idx = 0;
    for (idx_t i = 0; i < count; i++) {
      auto entry = entries[i];
      if (!entry.IsValid()) {
        continue;
      }
      const auto& list_entry = entry.GetValue();
      for (idx_t k = 0; k < list_entry.length; k++) {
        child_sel.set_index(child_idx++, list_entry.offset + k);
      }
    }
    ListVector::Append(result, list_child, child_sel, selected);
  }

  auto res = FlatVector::GetDataMutable<list_entry_t>(result);
  auto& result_mask = FlatVector::ValidityMutable(result);
  idx_t child_offset = offset;
  for (idx_t i = 0; i < count; i++) {
    auto entry = entries[i];
    const auto res_idx = sel.get_index(i);
    if (!entry.IsValid()) {
      result_mask.SetInvalid(res_idx);
      continue;
    }
    const auto length = entry.GetValue().length;
    res[res_idx] = list_entry_t(child_offset, length);
    child_offset += length;
  }
}

void ExpressionExecutor::FillSwitch(const Vector& vector, Vector& result,
                                    const SelectionVector& sel, sel_t count) {
  switch (result.GetType().InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      TemplatedFillLoop<int8_t>(vector, result, sel, count);
      break;
    case PhysicalType::INT16:
      TemplatedFillLoop<int16_t>(vector, result, sel, count);
      break;
    case PhysicalType::INT32:
      TemplatedFillLoop<int32_t>(vector, result, sel, count);
      break;
    case PhysicalType::INT64:
      TemplatedFillLoop<int64_t>(vector, result, sel, count);
      break;
    case PhysicalType::UINT8:
      TemplatedFillLoop<uint8_t>(vector, result, sel, count);
      break;
    case PhysicalType::UINT16:
      TemplatedFillLoop<uint16_t>(vector, result, sel, count);
      break;
    case PhysicalType::UINT32:
      TemplatedFillLoop<uint32_t>(vector, result, sel, count);
      break;
    case PhysicalType::UINT64:
      TemplatedFillLoop<uint64_t>(vector, result, sel, count);
      break;
    case PhysicalType::INT128:
      TemplatedFillLoop<hugeint_t>(vector, result, sel, count);
      break;
    case PhysicalType::UINT128:
      TemplatedFillLoop<uhugeint_t>(vector, result, sel, count);
      break;
    case PhysicalType::FLOAT:
      TemplatedFillLoop<float>(vector, result, sel, count);
      break;
    case PhysicalType::DOUBLE:
      TemplatedFillLoop<double>(vector, result, sel, count);
      break;
    case PhysicalType::INTERVAL:
      TemplatedFillLoop<interval_t>(vector, result, sel, count);
      break;
    case PhysicalType::VARCHAR:
      TemplatedFillLoop<string_t>(vector, result, sel, count);
      StringVector::AddHeapReference(result, vector);
      break;
    case PhysicalType::STRUCT: {
      if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
          DictionaryVector::Child(vector).GetVectorType() ==
            VectorType::FLAT_VECTOR) {
        auto& dictionary_entries =
          StructVector::GetEntries(DictionaryVector::Child(vector));
        auto& dictionary_sel = DictionaryVector::SelVector(vector);
        auto& result_entries = StructVector::GetEntries(result);
        ValidityFillLoop(vector, result, sel, count);
        D_ASSERT(dictionary_entries.size() == result_entries.size());
        for (idx_t i = 0; i < dictionary_entries.size(); i++) {
          Vector entry(dictionary_entries[i], dictionary_sel, count);
          FillSwitch(entry, result_entries[i], sel, count);
        }
        break;
      }
      if (vector.GetVectorType() != VectorType::CONSTANT_VECTOR) {
        // below code needs constant or flat structs
        vector.Flatten();
      }
      auto& vector_entries = StructVector::GetEntries(vector);
      auto& result_entries = StructVector::GetEntries(result);
      ValidityFillLoop(vector, result, sel, count);
      D_ASSERT(vector_entries.size() == result_entries.size());
      for (idx_t i = 0; i < vector_entries.size(); i++) {
        FillSwitch(vector_entries[i], result_entries[i], sel, count);
      }
      break;
    }
    case PhysicalType::LIST:
      ListFillLoop(vector, result, sel, count);
      break;
    case PhysicalType::ARRAY: {
      const bool is_constant =
        vector.GetVectorType() == VectorType::CONSTANT_VECTOR;
      if (!is_constant) {
        // below code needs constant or flat arrays
        vector.Flatten();
      }
      ValidityFillLoop(vector, result, sel, count);
      auto array_size = ArrayType::GetSize(result.GetType());
      auto child_count = count * array_size;
      SelectionVector source_sel(child_count);
      SelectionVector result_sel(child_count);
      for (idx_t i = 0; i < count; i++) {
        auto source_idx = is_constant ? 0 : i;
        auto result_idx = sel.get_index(i);
        for (idx_t k = 0; k < array_size; k++) {
          source_sel.set_index(i * array_size + k, source_idx * array_size + k);
          result_sel.set_index(i * array_size + k, result_idx * array_size + k);
        }
      }
      Vector source_child(ArrayVector::GetChild(vector), source_sel,
                          child_count);
      source_child.Flatten();
      FillSwitch(source_child, ArrayVector::GetChildMutable(result), result_sel,
                 NumericCast<sel_t>(child_count));
      break;
    }
    default:
      throw NotImplementedException(
        "Unimplemented type for case expression: %s",
        result.GetType().ToString());
  }
}

}  // namespace duckdb
