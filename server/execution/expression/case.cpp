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

#include "server/planner/expression/case.hpp"

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"

namespace duckdb {

struct CaseExpressionState : public ExpressionState {
  CaseExpressionState(const Expression& expr, ExpressionExecutorState& root)
    : ExpressionState(expr, root),
      true_sel(STANDARD_VECTOR_SIZE),
      false_sel(STANDARD_VECTOR_SIZE) {}

  SelectionVector true_sel;
  SelectionVector false_sel;
};

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundCaseExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<CaseExpressionState>(expr, root);
  for (auto& case_check : expr.CaseChecks()) {
    result->AddChild(*case_check.when_expr);
    result->AddChild(*case_check.then_expr);
  }
  result->AddChild(expr.Else());

  result->Finalize();
  return std::move(result);
}

void ExpressionExecutor::Execute(const BoundCaseExpression& expr,
                                 ExpressionState* state_p,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  SDB_ASSERT(!sel || FlatVector::GetCapacity(result) >= STANDARD_VECTOR_SIZE);
  auto& state = downCast<CaseExpressionState>(*state_p);

  state.intermediate_chunk.Reset();

  // first execute the check expression
  auto current_true_sel = &state.true_sel;
  auto current_false_sel = &state.false_sel;
  auto current_sel = sel;
  idx_t current_count = count;
  for (idx_t i = 0; i < expr.CaseChecks().size(); i++) {
    auto& case_check = expr.CaseChecks()[i];
    auto& intermediate_result = state.intermediate_chunk.data[i * 2 + 1];
    auto check_state = state.child_states[i * 2].get();
    auto then_state = state.child_states[i * 2 + 1].get();

    idx_t tcount = Select(*case_check.when_expr, check_state, current_sel,
                          current_count, current_true_sel, current_false_sel);
    if (tcount == 0) {
      // everything is false: do nothing
      continue;
    }
    idx_t fcount = current_count - tcount;
    if (fcount == 0 && current_count == count) {
      // everything is true in the first CHECK statement
      // we can skip the entire case and only execute the TRUE side
      Execute(*case_check.then_expr, then_state, sel, count, result);
      return;
    } else {
      // we need to execute and then fill in the desired tuples in the result
      Execute(*case_check.then_expr, then_state, current_true_sel, tcount,
              intermediate_result);
      FillSwitch(intermediate_result, result, *current_true_sel,
                 NumericCast<sel_t>(tcount));
    }
    // continue with the false tuples
    current_sel = current_false_sel;
    current_count = fcount;
    if (fcount == 0) {
      // everything is true: we are done
      break;
    }
  }
  if (current_count > 0) {
    auto else_state = state.child_states.back().get();
    if (current_count == count) {
      // everything was false, we can just evaluate the else expression directly
      Execute(expr.Else(), else_state, sel, count, result);
      return;
    } else {
      auto& intermediate_result =
        state.intermediate_chunk.data[expr.CaseChecks().size() * 2];

      D_ASSERT(current_sel);
      Execute(expr.Else(), else_state, current_sel, current_count,
              intermediate_result);
      FillSwitch(intermediate_result, result, *current_sel,
                 NumericCast<sel_t>(current_count));
    }
  }
  if (sel) {
    result.Slice(*sel, count);
  }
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

IRS_NO_INLINE static void ListFillLoop(const Vector& vector, Vector& result,
                                       const SelectionVector& sel,
                                       sel_t count) {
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

void ExpressionExecutor::FillArrays(const Vector& vector, Vector& result,
                                    const SelectionVector& sel, sel_t count) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      ConstantVector::IsNull(vector)) {
    result.SetVectorType(VectorType::FLAT_VECTOR);
    for (idx_t i = 0; i < count; i++) {
      FlatVector::SetNull(result, sel.get_index(i), true);
    }
    return;
  }
  ValidityFillLoop(vector, result, sel, count);
  UnifiedVectorFormat arrays;
  vector.ToUnifiedFormat(arrays);
  const auto array_size = ArrayType::GetSize(result.GetType());
  const auto& elements = ArrayVector::GetChild(vector);
  auto& target = ArrayVector::GetChildMutable(result);
  if (ArrayVector::HasOnlyValues(elements.Buffer())) {
    downCast<StandardVectorBuffer>(target.BufferMutable())
      .ScatterArrays(FlatVector::GetData(elements), *arrays.sel, sel, count,
                     array_size);
    return;
  }
  const auto element_count = NumericCast<sel_t>(count * array_size);
  const auto targets =
    ArrayVector::SelectElements(sel, 0, count, array_size, array_size);
  if (!arrays.sel->IsSet()) {
    FillSwitch(elements, target, targets, element_count);
    return;
  }
  const Vector selected(
    elements,
    ArrayVector::SelectElements(*arrays.sel, 0, count, array_size, array_size),
    element_count);
  FillSwitch(selected, target, targets, element_count);
}

void ExpressionExecutor::FillNested(const Vector& vector, Vector& result,
                                    const SelectionVector& sel, sel_t count) {
  switch (result.GetType().InternalType()) {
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
    case PhysicalType::ARRAY:
      FillArrays(vector, result, sel, count);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented type for case expression: ",
                              result.GetType().ToString()));
  }
}

void ExpressionExecutor::FillSwitch(const Vector& vector, Vector& result,
                                    const SelectionVector& sel, sel_t count) {
  irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    result.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE {
      TemplatedFillLoop<T>(vector, result, sel, count);
      if constexpr (std::is_same_v<T, string_t>) {
        StringVector::AddHeapReference(result, vector);
      }
    },
    [&] { FillNested(vector, result, sel, count); });
}

}  // namespace duckdb
