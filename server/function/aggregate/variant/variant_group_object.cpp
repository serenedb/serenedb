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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/utils/containers/primitive_dictionary.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/aggregate/list_aggregate.hpp"
#include "server/function/aggregate/list_segment.hpp"
#include "server/function/aggregate/variant/functions.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {
namespace {

// Pack the key and value of a row together so they are considered one entry in
// the list aggregate state.
LogicalType GetInternalBufferType() {
  return LogicalType::STRUCT(
    {{"key", LogicalType::VARCHAR}, {"value", LogicalType::VARIANT()}});
}

struct VariantObjAggState : ListAggState {};

struct VariantObjFun {
  static LogicalType GetElementType(AggregateInputData& aggr_input_data) {
    return GetInternalBufferType();
  }
};

void PackPair(Vector inputs[], idx_t count, Vector& packed) {
  auto& entries = StructVector::GetEntries(packed);
  auto& key = entries[0];
  auto& value = entries[1];

  key.Reference(inputs[0]);
  value.Reference(inputs[1]);
  FlatVector::SetSize(packed, count);

  const auto key_validity = key.Validity();
  const auto value_validity = value.Validity();
  if (key_validity.CannotHaveNull() && value_validity.CannotHaveNull()) {
    return;
  }

  for (idx_t i = 0; i < count; i++) {
    if (!key_validity.IsValid(i)) {
      // Similar to JSON, we do not accept NULL key values.
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("variant_group_object key cannot be NULL"));
    }
  }
}

void VariantObjUpdate(Vector inputs[], AggregateInputData& aggr_input_data,
                      idx_t input_count, Vector& states, idx_t count) {
  D_ASSERT(input_count == 2);
  if (count == 0) {
    return;
  }

  Vector packed(GetInternalBufferType(), count);
  PackPair(inputs, count, packed);
  ListUpdateFunction<false>(&packed, aggr_input_data, 1, states, count);
}

class VariantObjSource {
 public:
  VariantObjSource(const VectorIterator<VariantObjAggState*>& states,
                   const ListSegmentFunctions& functions)
    : states(states), functions(functions) {}

  // Invoked for each aggregate group in the result
  bool Emit(idx_t row, VariantBuilder& builder) {
    const auto& state = *states[row].GetValue();
    auto logical_count = state.linked_list.total_capacity;
    if (logical_count == 0) {
      return true;
    }

    Vector packed(GetInternalBufferType(), logical_count);
    functions.BuildListVector(state.linked_list, packed, 0);
    FlatVector::SetSize(packed, logical_count);

    auto& entries = StructVector::GetEntries(packed);
    const auto& keys = entries[0];
    const auto& values = entries[1];

    const auto key_validity = keys.Validity();
    for (idx_t i = 0; key_validity.CanHaveNull() && i < logical_count; i++) {
      if (!key_validity.IsValid(i)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("variant_group_object key cannot be NULL"));
      }
    }

    // The VARIANT type does not support duplicate keys
    if (const auto duplicate = HasDuplicateKeys(keys)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_JSON_OBJECT_KEY_VALUE),
                      ERR_MSG("variant_group_object contains duplicate key \"",
                              *duplicate, "\""));
    }

    VariantIterator value_it(values);
    const auto key_it = keys.Values<string_t>();

    builder.EmitObject(
      keys.size(),
      [&](idx_t child_idx) { return key_it.GetValueUnsafe(child_idx); },
      [&](idx_t child_idx) {
        const auto node = value_it.Root(child_idx);
        if (node.IsNull()) {
          builder.EmitNull();
          return;
        }
        traversal.Emit(node, builder);
      });

    return false;
  }

 private:
  static std::optional<std::string> HasDuplicateKeys(const Vector& keys) {
    PrimitiveDictionary<string_t> seen_keys(BufferAllocator::Get(),
                                            std::max(keys.size(), idx_t(1)), 1);
    auto key_iterator = keys.Values<string_t>();

    for (const auto entry : key_iterator) {
      auto key = entry.GetValueUnsafe();
      auto old_size = seen_keys.GetSize();

      seen_keys.Insert(key);

      if (seen_keys.GetSize() == old_size) {
        return key.GetString();
      }
    }

    return std::nullopt;
  }

 private:
  const VectorIterator<VariantObjAggState*>& states;
  const ListSegmentFunctions& functions;
  VariantTraversal<VariantNode, VariantObjectEntry> traversal;
};

void VariantObjFinalize(Vector& vec, AggregateFinalizeInputData&,
                        Vector& result, idx_t count, idx_t offset) {
  D_ASSERT(result.GetType().id() == LogicalTypeId::VARIANT);

  ListSegmentFunctions functions;
  GetSegmentDataFunctions(functions, GetInternalBufferType());

  const auto states = vec.Values<VariantObjAggState*>();
  Vector tmp(LogicalType::VARIANT(), count);

  VariantObjSource source(states, functions);
  BuildVariant(source, count, tmp);

  VectorOperations::Copy(tmp, result, count, 0, offset);
  FlatVector::SetSize(result, offset + count);
}

void VariantObjClusterUpdate(Vector inputs[],
                             AggregateInputData& aggr_input_data,
                             idx_t input_count, const ClusteredAggr& clustered,
                             idx_t count) {
  D_ASSERT(input_count == 2);
  if (count == 0) {
    return;
  }

  Vector packed(GetInternalBufferType(), count);
  PackPair(inputs, count, packed);
  ListClusterUpdate<false>(&packed, aggr_input_data, 1, clustered, count);
}

AggregateStateLayout VariantObjStateLayout(AggregateLayoutInput& input) {
  AggregateStateLayout layout;
  if (input.function.GetReturnType().IsAggregateState()) {
    layout.type = input.function.GetReturnType();
  } else {
    layout.type = LogicalType::LIST(GetInternalBufferType());
  }
  layout.total_state_size = AlignValue<idx_t>(sizeof(VariantObjAggState));
  layout.field = BuildStateField<StateListType<StateReturnType>>();
  AggregateStateField::PopulateListFunctions(layout.type, layout.field);
  return layout;
}

}  // namespace

AggregateFunction VariantGroupObjectFun::GetFunction() {
  auto function = AggregateFunction(
    {LogicalType::VARCHAR, LogicalType::VARIANT()}, LogicalType::VARIANT(),
    AggregateFunction::StateSize<VariantObjAggState>,
    AggregateFunction::StateInitialize<VariantObjAggState, VariantObjFun>,
    VariantObjUpdate, ListCombineFunction<VariantObjFun>, VariantObjFinalize,
    VariantObjClusterUpdate);
  function.GetSignature().GetParameter(0).SetName("key");
  function.GetSignature().GetParameter(1).SetName("value");
  function.SetStructStateExport(VariantObjStateLayout);
  function.SetConcatenation(AggregateConcatenation::LINKS);
  return function;
}

}  // namespace duckdb
