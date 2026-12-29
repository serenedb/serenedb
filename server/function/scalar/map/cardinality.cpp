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

#include <numeric>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

// the elements of the lists in a vector, those of the lists inside them
// included
class ElementCounter {
 public:
  explicit ElementCounter(const Vector& lists)
    : entries(lists.Values<list_entry_t>()) {
    const auto& elements = ListVector::GetChild(lists);
    has_lists = elements.GetType().id() == LogicalTypeId::LIST;
    if (!has_lists) {
      return;
    }
    const ElementCounter counter{elements};
    inner_counts.reserve(elements.size());
    for (idx_t i = 0; i < elements.size(); i++) {
      inner_counts.push_back(counter.IsNull(i) ? 0 : counter.Count(i));
    }
  }

  bool IsNull(idx_t row) const { return !entries[row].IsValid(); }

  int64_t Count(idx_t row) const {
    const auto list = entries.GetValueUnsafe(row);
    if (!has_lists) {
      return static_cast<int64_t>(list.length);
    }
    const auto first = inner_counts.begin() + list.offset;
    return std::accumulate(first, first + list.length, int64_t{0});
  }

 private:
  VectorIterator<list_entry_t> entries;
  bool has_lists = false;
  std::vector<int64_t> inner_counts;
};

LogicalType AsNestedLists(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return LogicalType::LIST(AsNestedLists(ListType::GetChildType(type)));
    case LogicalTypeId::ARRAY:
      return LogicalType::LIST(AsNestedLists(ArrayType::GetChildType(type)));
    default:
      return type;
  }
}

}  // namespace

static void CardinalityFunction(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  const ElementCounter counter{args.data[0]};
  auto result_data = FlatVector::Writer<int64_t>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    if (counter.IsNull(row)) {
      result_data.WriteNull();
    } else {
      result_data.WriteValue(counter.Count(row));
    }
  }
}

static std::unique_ptr<FunctionData> CardinalityBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("Cardinality must have exactly one arguments"));
  }

  auto& context = input.GetClientContext();
  switch (arguments[0]->GetReturnType().id()) {
    case LogicalTypeId::UNKNOWN:
      throw irs::ParameterNotResolved{};
    case LogicalTypeId::MAP:
      break;
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY: {
      // a fixed-size array is read as a list
      auto target_type = AsNestedLists(arguments[0]->GetReturnType());
      arguments[0] = BoundCastExpression::AddCastToType(
        context, std::move(arguments[0]), target_type);
      break;
    }
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
        ERR_MSG("Cardinality can only operate on MAPs, LISTs and ARRAYs"));
  }

  bound_function.SetReturnType(LogicalType::BIGINT);
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

ScalarFunction CardinalityFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::BIGINT, CardinalityFunction,
                     CardinalityBind);
  fun.GetSignature().AddParameter("map", LogicalType::ANY);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::DEFAULT_NULL_HANDLING);
  return fun;
}

}  // namespace duckdb
