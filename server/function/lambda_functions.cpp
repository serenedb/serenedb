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

#include "server/function/lambda_functions.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/lambda.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Helper functions
//===--------------------------------------------------------------------===//

//! LambdaExecuteInfo holds information for executing the lambda expression on
//! an input chunk and a resulting lambda chunk.
struct LambdaExecuteInfo final : public FunctionLocalState {
  LambdaExecuteInfo(ExpressionState& state, const ListLambdaBindData& info,
                    const BoundFunctionExpression& expr)
    : has_index(info.has_index),
      index_vector(LogicalType::BIGINT),
      child_sel(STANDARD_VECTOR_SIZE),
      row_sel(STANDARD_VECTOR_SIZE),
      filter_sel(STANDARD_VECTOR_SIZE),
      captures(state, expr, info.has_index ? 2 : 1, 2) {
    auto& lambda_expr = *info.lambda_expr;
    expr_executor = std::make_unique<ExpressionExecutor>(state, lambda_expr);

    // get the input types for the input chunk
    std::vector<LogicalType> input_types;
    if (has_index) {
      input_types.emplace_back(LogicalType::BIGINT);
    }
    auto& children = expr.GetChildren();
    input_types.push_back(ListType::GetChildType(children[0]->GetReturnType()));
    for (idx_t i = 1; i < children.size(); i++) {
      if (children[i]->GetReturnType().id() == LogicalTypeId::LAMBDA) {
        // placeholder slot for the lambda argument itself
        continue;
      }
      input_types.push_back(children[i]->GetReturnType());
    }

    // initialize the data chunks
    input_chunk.InitializeEmpty(input_types);
    placeholders.InitializeEmpty(input_types);
    lambda_chunk.Initialize(expr_executor->GetAllocator(),
                            {lambda_expr.GetReturnType()});
    slice_sels.reserve(input_types.size());
    for (idx_t i = 0; i < input_types.size(); i++) {
      slice_sels.emplace_back(STANDARD_VECTOR_SIZE);
    }
  }

  //! The expression executor that executes the lambda expression
  std::unique_ptr<ExpressionExecutor> expr_executor;
  //! The input chunk on which we execute the lambda expression
  DataChunk input_chunk;
  //! The chunk holding the result of executing the lambda expression
  DataChunk lambda_chunk;
  //! True, if this lambda expression expects an index vector in the input chunk
  bool has_index;
  Vector index_vector;
  SelectionVector child_sel;
  SelectionVector row_sel;
  std::vector<SelectionVector> slice_sels;
  SelectionVector filter_sel;
  irs::TrackedVector<idx_t> entry_lengths;
  LambdaCaptures captures;
  DataChunk placeholders;
};

struct LambdaBatch {
  void Add(LambdaExecuteInfo& info, const idx_t child_position,
           const idx_t row_idx) {
    info.child_sel.set_index(count, child_position);
    info.row_sel.set_index(count, row_idx);
    if (count == 0) {
      first_child = child_position;
      first_row = row_idx;
      consecutive_children = true;
      consecutive_rows = true;
    } else {
      consecutive_children =
        consecutive_children && child_position == first_child + count;
      consecutive_rows = consecutive_rows && row_idx == first_row + count;
    }
    count++;
  }

  idx_t count = 0;
  idx_t first_child = 0;
  idx_t first_row = 0;
  bool consecutive_children = true;
  bool consecutive_rows = true;
};

//! A helper struct with information that is specific to the list_filter
//! function
struct ListFilterInfo {
  explicit ListFilterInfo(irs::TrackedVector<idx_t>& entry_lengths)
    : entry_lengths(entry_lengths) {
    entry_lengths.clear();
  }

  //! The new list lengths after filtering out elements
  irs::TrackedVector<idx_t>& entry_lengths;
  //! The length of the current list
  idx_t length = 0;
  //! The offset of the current list
  idx_t offset = 0;
  //! The current row index
  idx_t row_idx = 0;
  //! The length of the source list
  idx_t src_length = 0;
};

static void AppendToListChild(Vector& result, const Vector& source,
                              const idx_t count) {
  if (count == 0) {
    return;
  }
  if (source.GetType().InternalType() != PhysicalType::VARCHAR) {
    ListVector::Append(result, source, count);
    return;
  }
  const auto offset = ListVector::GetListSize(result);
  ListVector::Reserve(result, offset + count);
  auto& child = ListVector::GetChildMutable(result);
  {
    auto values = source.Values<string_t>();
    auto writer = FlatVector::Writer<string_t>(child, count, offset);
    for (idx_t i = 0; i < count; i++) {
      auto entry = values[i];
      if (entry.IsValid()) {
        writer.WriteStringRef(entry.GetValue());
      } else {
        writer.WriteNull();
      }
    }
  }
  StringVector::AddHeapReference(child, source);
}

//! ListTransformFunctor contains list_transform specific functionality
struct ListTransformFunctor {
  using ResultEntry = list_entry_t;

  static void ReserveNewLengths(irs::TrackedVector<idx_t>&, const idx_t) {
    // NOP
  }
  static void PushEmptyList(irs::TrackedVector<idx_t>&) {
    // NOP
  }
  //! Sets the list entries of the result vector
  static void SetResultEntry(list_entry_t* result_entries, idx_t& offset,
                             const list_entry_t& entry, const idx_t row_idx,
                             irs::TrackedVector<idx_t>&) {
    result_entries[row_idx].offset = offset;
    result_entries[row_idx].length = entry.length;
    offset += entry.length;
  }
  //! Appends the lambda vector to the result's child vector
  static void AppendResult(Vector& result, const Vector& lambda_vector,
                           const idx_t elem_cnt, list_entry_t*, ListFilterInfo&,
                           LambdaExecuteInfo&) {
    AppendToListChild(result, lambda_vector, elem_cnt);
  }
};

//! ListFilterFunctor contains list_filter specific functionality
struct ListFilterFunctor {
  using ResultEntry = list_entry_t;

  //! Initializes the entry_lengths vector
  static void ReserveNewLengths(irs::TrackedVector<idx_t>& entry_lengths,
                                const idx_t row_count) {
    entry_lengths.reserve(row_count);
  }
  //! Pushes an empty list to the entry_lengths vector
  static void PushEmptyList(irs::TrackedVector<idx_t>& entry_lengths) {
    entry_lengths.emplace_back(0);
  }
  //! Pushes the length of the original list to the entry_lengths vector
  static void SetResultEntry(list_entry_t*, idx_t&, const list_entry_t& entry,
                             const idx_t,
                             irs::TrackedVector<idx_t>& entry_lengths) {
    entry_lengths.push_back(entry.length);
  }
  //! Uses the lambda vector to filter the incoming list and to append the
  //! filtered list to the result vector
  static void AppendResult(Vector& result, const Vector& lambda_vector,
                           const idx_t elem_cnt, list_entry_t* result_entries,
                           ListFilterInfo& info,
                           LambdaExecuteInfo& execute_info) {
    idx_t count = 0;
    auto& sel = execute_info.filter_sel;

    // compute the new lengths and offsets, and create a selection vector
    for (auto entry : lambda_vector.Values<bool>()) {
      // set length and offset of empty lists
      while (info.row_idx < info.entry_lengths.size() &&
             !info.entry_lengths[info.row_idx]) {
        result_entries[info.row_idx].offset = info.offset;
        result_entries[info.row_idx].length = 0;
        info.row_idx++;
      }

      // found a true value
      if (entry.IsValid() && entry.GetValue()) {
        sel.set_index(count++, entry.GetIndex());
        info.length++;
      }

      info.src_length++;

      // we traversed the entire source list
      if (info.entry_lengths[info.row_idx] == info.src_length) {
        // set the offset and length of the result entry
        result_entries[info.row_idx].offset = info.offset;
        result_entries[info.row_idx].length = info.length;

        // reset all other fields
        info.offset += info.length;
        info.row_idx++;
        info.length = 0;
        info.src_length = 0;
      }
    }

    // set length and offset of all remaining empty lists
    while (info.row_idx < info.entry_lengths.size() &&
           !info.entry_lengths[info.row_idx]) {
      result_entries[info.row_idx].offset = info.offset;
      result_entries[info.row_idx].length = 0;
      info.row_idx++;
    }

    // slice the input chunk's corresponding vector to get the new lists
    // and append them to the result
    idx_t source_list_idx = execute_info.has_index ? 1 : 0;
    Vector result_lists(execute_info.input_chunk.data[source_list_idx], sel,
                        count);
    AppendToListChild(result, result_lists, count);
  }
};

template<bool IsAny>
struct ListQuantifierFunctor {
  using ResultEntry = bool;

  static void ReserveNewLengths(irs::TrackedVector<idx_t>&, const idx_t) {}
  static void PushEmptyList(irs::TrackedVector<idx_t>&) {}
  static void SetResultEntry(bool* result_entries, idx_t&, const list_entry_t&,
                             const idx_t row_idx, irs::TrackedVector<idx_t>&) {
    result_entries[row_idx] = !IsAny;
  }
  static void AppendResult(Vector& result, const Vector& lambda_vector,
                           const idx_t, bool* result_entries, ListFilterInfo&,
                           LambdaExecuteInfo& execute_info) {
    auto& validity = FlatVector::ValidityMutable(result);
    for (auto entry : lambda_vector.Values<bool>()) {
      const auto row_idx = execute_info.row_sel.get_index(entry.GetIndex());
      if (entry.IsValid() && entry.GetValue() == IsAny) {
        result_entries[row_idx] = IsAny;
        validity.SetValid(row_idx);
      } else if (!entry.IsValid() && result_entries[row_idx] != IsAny) {
        validity.SetInvalid(row_idx);
      }
    }
  }
};

static void SliceBatchInput(Vector& target, Vector& source,
                            const bool consecutive, const idx_t first,
                            const SelectionVector& sel, const idx_t count,
                            SelectionVector& composed_sel) {
  if (consecutive && first == 0 && count == source.size() &&
      source.GetVectorType() != VectorType::CONSTANT_VECTOR) {
    target.Reference(source);
    return;
  }
  if (source.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    auto& dictionary = DictionaryVector::Child(source);
    if (dictionary.GetVectorType() == VectorType::FLAT_VECTOR) {
      auto& dictionary_sel = DictionaryVector::SelVector(source);
      for (idx_t i = 0; i < count; i++) {
        composed_sel.set_index(i, dictionary_sel.get_index(sel.get_index(i)));
      }
      target.Slice(dictionary, composed_sel, count);
      return;
    }
  }
  target.Slice(source, sel, count);
}

static void ExecuteExpression(const LambdaBatch& batch, Vector& child_vector,
                              std::span<Vector> columns,
                              LambdaExecuteInfo& info) {
  idx_t column_idx = 0;
  if (info.has_index) {
    info.input_chunk.data[column_idx++].Reference(info.index_vector);
  }
  SliceBatchInput(info.input_chunk.data[column_idx], child_vector,
                  batch.consecutive_children, batch.first_child, info.child_sel,
                  batch.count, info.slice_sels[column_idx]);
  column_idx++;
  if (info.expr_executor->lazy_columns) {
    info.captures.SetRows(info.row_sel, batch.count, batch.consecutive_rows,
                          batch.first_row);
    for (; column_idx < info.input_chunk.ColumnCount(); column_idx++) {
      info.input_chunk.data[column_idx].Reference(
        info.placeholders.data[column_idx]);
    }
  } else {
    for (auto& column : columns) {
      SliceBatchInput(info.input_chunk.data[column_idx], column,
                      batch.consecutive_rows, batch.first_row, info.row_sel,
                      batch.count, info.slice_sels[column_idx]);
      column_idx++;
    }
  }

  // ensure all input vectors are sized to the chunk cardinality (some
  // references inherit a different size)
  info.input_chunk.SetChildCardinality(batch.count);

  // execute the lambda expression
  info.expr_executor->Execute(info.input_chunk, info.lambda_chunk);
}

//===--------------------------------------------------------------------===//
// ListLambdaBindData
//===--------------------------------------------------------------------===//

void ListLambdaBindData::Serialize(Serializer& serializer,
                                   const optional_ptr<FunctionData> bind_data_p,
                                   const BoundScalarFunction&) {
  auto& bind_data = downCast<ListLambdaBindData>(*bind_data_p);
  serializer.WriteProperty(100, "return_type", bind_data.return_type);
  serializer.WriteProperty(102, "has_index", bind_data.has_index);
  serializer.WritePropertyWithDefault<bool>(103, "has_initial",
                                            bind_data.has_initial, false);
}

std::unique_ptr<FunctionData> ListLambdaBindData::Deserialize(
  Deserializer& deserializer, BoundScalarFunction&) {
  auto return_type = deserializer.ReadProperty<LogicalType>(100, "return_type");
  auto has_index = deserializer.ReadProperty<bool>(102, "has_index");
  auto has_initial = deserializer.ReadPropertyWithExplicitDefault<bool>(
    103, "has_initial", false);
  const auto& arguments =
    deserializer.Get<const std::vector<std::unique_ptr<Expression>>&>();
  SDB_ENSURE(arguments.size() >= 2 && arguments[1]->GetExpressionClass() ==
                                        ExpressionClass::BOUND_LAMBDA,
             "a function over a list was written without its lambda");
  return std::make_unique<ListLambdaBindData>(
    return_type,
    downCast<BoundLambdaExpression>(*arguments[1]).SharedLambdaExpr(),
    has_index, has_initial);
}

//===--------------------------------------------------------------------===//
// LambdaFunctions
//===--------------------------------------------------------------------===//
LogicalType LambdaFunctions::DetermineListChildType(
  const LogicalType& child_type) {
  if (child_type.id() != LogicalTypeId::SQLNULL &&
      child_type.id() != LogicalTypeId::UNKNOWN) {
    if (child_type.id() == LogicalTypeId::ARRAY) {
      return ArrayType::GetChildType(child_type);
    } else if (child_type.id() == LogicalTypeId::LIST) {
      return ListType::GetChildType(child_type);
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("The first argument must be a list or array type"));
  }

  return child_type;
}

static LogicalType BindElementAndPosition(
  ClientContext&, std::span<const LogicalType> function_child_types,
  idx_t parameter_idx, optional_ptr<BindLambdaContext>) {
  auto list_type =
    LambdaFunctions::DetermineListChildType(function_child_types[0]);

  switch (parameter_idx) {
    case 0:
      return list_type;
    case 1:
      return LogicalType::BIGINT;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "This lambda function only supports up to two lambda parameters!"));
  }
}

ScalarFunction LambdaFunctions::ForElements(LogicalType return_type,
                                            scalar_function_t execute,
                                            bind_scalar_function_t bind) {
  ScalarFunction function({}, std::move(return_type), std::move(execute), bind,
                          nullptr, InitLocalState<LambdaExecuteInfo>);
  function.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
    .AddParameter("lambda", LogicalType::LAMBDA);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  function.SetSerializeCallback(ListLambdaBindData::Serialize);
  function.SetDeserializeCallback(ListLambdaBindData::Deserialize);
  function.SetBindLambdaCallback(BindElementAndPosition);
  // the lambda expression that is executed for every element can throw
  function.SetFallible();
  return function;
}

static bool IsSingleElementRun(const LambdaFunctions::LambdaInfo& info) {
  if (info.row_count == 0 || info.row_count > STANDARD_VECTOR_SIZE ||
      info.list_column_format.sel->IsSet() ||
      !info.list_column_format.validity.CannotHaveNull()) {
    return false;
  }
  const auto first_offset = info.list_entries[0].offset;
  bool single = true;
  for (idx_t row_idx = 0; row_idx < info.row_count; row_idx++) {
    const auto& entry = info.list_entries[row_idx];
    single &= entry.length == 1 && entry.offset == first_offset + row_idx;
  }
  return single;
}

LambdaCaptures::LambdaCaptures(ExpressionState& state_p,
                               const BoundFunctionExpression& expr,
                               idx_t first_column_p, idx_t first_child_p)
  : state(state_p), first_column(first_column_p), first_child(first_child_p) {
  std::vector<LogicalType> types;
  types.reserve(expr.GetChildren().size() - first_child);
  for (idx_t child = first_child; child < expr.GetChildren().size(); child++) {
    types.push_back(expr.GetChildren()[child]->GetReturnType());
  }
  captures.resize(types.size());
  for (auto& capture : captures) {
    capture.positions.Initialize(STANDARD_VECTOR_SIZE);
  }
  if (!types.empty()) {
    stores.Initialize(state.GetAllocator(), types);
    views.InitializeEmpty(types);
  }
}

void LambdaCaptures::Reset(idx_t rows_p) {
  chunk_rows = rows_p;
  all_constant = true;
  for (auto& capture : captures) {
    capture.loaded.assign(chunk_rows, false);
    capture.stored = 0;
    capture.constant = false;
    capture.owned = false;
  }
}

void LambdaCaptures::SetRows(const SelectionVector& rows_p, idx_t count,
                             bool consecutive, idx_t first) {
  rows = &rows_p;
  row_count = count;
  consecutive_rows = consecutive;
  first_row = first;
  for (auto& capture : captures) {
    capture.sliced = false;
  }
}

bool LambdaCaptures::Load(DataChunk& chunk, idx_t column,
                          const SelectionVector* sel, idx_t count, Vector&) {
  if (column < first_column) {
    return false;
  }
  const auto index = column - first_column;
  auto& capture = captures[index];
  SelectionVector missing;
  idx_t missing_count = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto row = rows->get_index(sel ? sel->get_index(i) : i);
    if (!capture.loaded[row]) {
      if (missing_count == 0) {
        missing.Initialize(count);
      }
      capture.loaded[row] = true;
      missing.set_index(missing_count++, row);
    }
  }
  if (missing_count != 0) {
    LoadRows(index, missing, missing_count);
  } else if (capture.sliced) {
    return false;
  }
  capture.slice.Initialize(row_count);
  SliceBatchInput(chunk.data[column], views.data[index], consecutive_rows,
                  first_row, *rows, row_count, capture.slice);
  capture.sliced = true;
  return false;
}

void LambdaCaptures::LoadRows(idx_t index, const SelectionVector& missing,
                              idx_t count) {
  auto& capture = captures[index];
  auto& store = stores.data[index];
  auto& view = views.data[index];
  auto& executor = *state.root.executor;
  const auto child = first_child + index;
  if (capture.stored == 0 && !capture.constant) {
    stores.ResetColumn(index);
    executor.ExecuteArgument(state, child, &missing, count, store);
    if (store.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      capture.constant = true;
      view.Reference(store);
      return;
    }
    all_constant = false;
    for (idx_t row = 0; row < chunk_rows; row++) {
      capture.positions.set_index(row, 0);
    }
    for (idx_t i = 0; i < count; i++) {
      capture.positions.set_index(missing.get_index(i), i);
    }
    capture.stored = count;
    view.Slice(store, capture.positions, chunk_rows);
    return;
  }
  all_constant = false;
  if (!capture.owned) {
    Vector owned(store.GetType(), chunk_rows);
    if (capture.constant) {
      VectorOperations::Copy(store, owned, 1, 0, 0);
      for (idx_t row = 0; row < chunk_rows; row++) {
        capture.positions.set_index(row, 0);
      }
      capture.stored = 1;
      capture.constant = false;
    } else {
      VectorOperations::Copy(store, owned, capture.stored, 0, 0);
    }
    store.Reference(owned);
    capture.owned = true;
  }
  Vector values(store.GetType(), count);
  executor.ExecuteArgument(state, child, &missing, count, values);
  VectorOperations::Copy(values, store, count, 0, capture.stored);
  for (idx_t i = 0; i < count; i++) {
    capture.positions.set_index(missing.get_index(i), capture.stored + i);
  }
  capture.stored += count;
  FlatVector::SetSize(store, capture.stored);
  view.Slice(store, capture.positions, chunk_rows);
}

void LambdaFunctions::ExecuteArguments(DataChunk& args, ExpressionState& state,
                                       idx_t eager_count) {
  for (idx_t i = 0; i < eager_count; i++) {
    state.root.executor->ExecuteArgument(state, i, nullptr, args.size(),
                                         args.data[i]);
  }
}

template<typename FUNCTION_FUNCTOR>
static void ExecuteLambda(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  const bool lazy = state.root.executor->lazy_columns;
  if (lazy) {
    LambdaFunctions::ExecuteArguments(args, state, 2);
  }
  bool result_is_null = false;
  LambdaFunctions::LambdaInfo info(args, state, result, result_is_null);
  if (result_is_null) {
    return;
  }

  auto result_entries =
    FlatVector::GetDataMutable<typename FUNCTION_FUNCTOR::ResultEntry>(result);
  auto& execute_info =
    downCast<LambdaExecuteInfo>(*ExecuteFunctionState::GetFunctionState(state));
  execute_info.expr_executor->lazy_columns =
    lazy ? &execute_info.captures : nullptr;
  execute_info.captures.Reset(info.row_count);
  auto index_data =
    FlatVector::GetDataMutable<int64_t>(execute_info.index_vector);

  // get list_filter specific info
  ListFilterInfo list_filter_info(execute_info.entry_lengths);
  FUNCTION_FUNCTOR::ReserveNewLengths(list_filter_info.entry_lengths,
                                      info.row_count);

  // loop over the child entries and create chunks to be executed by the
  // expression executor
  LambdaBatch batch;
  idx_t offset = 0;
  if constexpr (std::is_same_v<FUNCTION_FUNCTOR, ListTransformFunctor>) {
    if (IsSingleElementRun(info)) {
      const auto first_child = info.list_entries[0].offset;
      for (idx_t row_idx = 0; row_idx < info.row_count; row_idx++) {
        execute_info.child_sel.set_index(row_idx, first_child + row_idx);
        execute_info.row_sel.set_index(row_idx, row_idx);
        result_entries[row_idx] = list_entry_t(row_idx, 1);
      }
      if (info.has_index) {
        for (idx_t row_idx = 0; row_idx < info.row_count; row_idx++) {
          index_data[row_idx] = 1;
        }
      }
      batch.count = info.row_count;
      batch.first_child = first_child;
      batch.first_row = 0;
      execute_info.lambda_chunk.Reset();
      ExecuteExpression(batch, *info.child_vector, info.columns, execute_info);
      FUNCTION_FUNCTOR::AppendResult(result, execute_info.lambda_chunk.data[0],
                                     batch.count, result_entries,
                                     list_filter_info, execute_info);
      FlatVector::SetSize(result, count_t(info.row_count));
      return;
    }
  }
  for (idx_t row_idx = 0; row_idx < info.row_count; row_idx++) {
    auto list_idx = info.list_column_format.sel->get_index(row_idx);
    const auto& list_entry = info.list_entries[list_idx];

    // set the result to NULL for this row
    if (!info.list_column_format.validity.RowIsValid(list_idx)) {
      info.result_validity->SetInvalid(row_idx);
      FUNCTION_FUNCTOR::PushEmptyList(list_filter_info.entry_lengths);
      continue;
    }

    FUNCTION_FUNCTOR::SetResultEntry(result_entries, offset, list_entry,
                                     row_idx, list_filter_info.entry_lengths);

    // empty list, nothing to execute
    if (list_entry.length == 0) {
      continue;
    }

    // iterate the elements of the current list and create the corresponding
    // selection vectors
    for (idx_t child_idx = 0; child_idx < list_entry.length; child_idx++) {
      // reached STANDARD_VECTOR_SIZE elements
      if (batch.count == STANDARD_VECTOR_SIZE) {
        state.GetContext().InterruptCheck();
        execute_info.lambda_chunk.Reset();
        ExecuteExpression(batch, *info.child_vector, info.columns,
                          execute_info);
        auto& lambda_vector = execute_info.lambda_chunk.data[0];

        FUNCTION_FUNCTOR::AppendResult(result, lambda_vector, batch.count,
                                       result_entries, list_filter_info,
                                       execute_info);
        batch.count = 0;
      }

      if (info.has_index) {
        index_data[batch.count] = NumericCast<int64_t>(child_idx + 1);
      }
      batch.Add(execute_info, list_entry.offset + child_idx, row_idx);
    }
  }

  execute_info.lambda_chunk.Reset();
  if (batch.count > 0) {
    ExecuteExpression(batch, *info.child_vector, info.columns, execute_info);
  }
  auto& lambda_vector = execute_info.lambda_chunk.data[0];

  FUNCTION_FUNCTOR::AppendResult(result, lambda_vector, batch.count,
                                 result_entries, list_filter_info,
                                 execute_info);

  if ((lazy ? execute_info.captures.AllConstant(args.data[0])
            : info.is_all_constant) &&
      !info.is_volatile) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
  FlatVector::SetSize(result, count_t(info.row_count));
}

void LambdaFunctions::RequireLambda(const Expression& argument) {
  if (argument.GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }
  if (argument.GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("Invalid lambda expression!"),
                    CURSOR_POS(argument));
  }
}

std::unique_ptr<FunctionData> LambdaFunctions::ListLambdaPrepareBind(
  std::span<std::unique_ptr<Expression>> arguments, ClientContext& context,
  BoundScalarFunction& bound_function) {
  // NULL list parameter
  if (arguments[0]->GetReturnType().id() == LogicalTypeId::SQLNULL) {
    bound_function.GetArguments()[0] = LogicalType::SQLNULL;
    bound_function.SetReturnType(LogicalType::SQLNULL);
    return std::make_unique<ListLambdaBindData>(
      bound_function.GetReturnType(),
      downCast<BoundLambdaExpression>(*arguments[1]).SharedLambdaExpr());
  }
  // prepared statements
  if (arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }

  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));
  D_ASSERT(arguments[0]->GetReturnType().id() == LogicalTypeId::LIST);
  return nullptr;
}

std::unique_ptr<FunctionData> LambdaFunctions::ListLambdaBind(
  ClientContext& context, BoundScalarFunction& bound_function,
  std::span<std::unique_ptr<Expression>> arguments, const bool has_index) {
  std::unique_ptr<FunctionData> bind_data =
    ListLambdaPrepareBind(arguments, context, bound_function);
  if (bind_data) {
    return bind_data;
  }

  auto& bound_lambda_expr = downCast<BoundLambdaExpression>(*arguments[1]);
  auto lambda_bind_data = std::make_unique<ListLambdaBindData>(
    bound_function.GetReturnType(), bound_lambda_expr.SharedLambdaExpr(),
    has_index);
  if (lambda_bind_data->is_volatile) {
    bound_function.SetVolatile();
  }
  if (!bound_lambda_expr.LambdaExpr()->CanThrow()) {
    bound_function.SetErrorMode(FunctionErrors::CANNOT_ERROR);
  }
  return std::move(lambda_bind_data);
}

void LambdaFunctions::ListTransformFunction(DataChunk& args,
                                            ExpressionState& state,
                                            Vector& result) {
  ExecuteLambda<ListTransformFunctor>(args, state, result);
}

void LambdaFunctions::ListFilterFunction(DataChunk& args,
                                         ExpressionState& state,
                                         Vector& result) {
  ExecuteLambda<ListFilterFunctor>(args, state, result);
}

void LambdaFunctions::ListAnyFunction(DataChunk& args, ExpressionState& state,
                                      Vector& result) {
  ExecuteLambda<ListQuantifierFunctor<true>>(args, state, result);
}

void LambdaFunctions::ListAllFunction(DataChunk& args, ExpressionState& state,
                                      Vector& result) {
  ExecuteLambda<ListQuantifierFunctor<false>>(args, state, result);
}

}  // namespace duckdb
