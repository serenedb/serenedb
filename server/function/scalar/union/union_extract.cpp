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

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/union.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/union/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {
namespace {

struct UnionExtractBindData : public FunctionData {
  UnionExtractBindData(const Identifier& key, idx_t index, LogicalType type)
    : key(key), index(index), type(std::move(type)) {}

  std::string key;
  idx_t index;
  LogicalType type;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<UnionExtractBindData>(Identifier(key), index, type);
  }
  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<UnionExtractBindData>(other_p);
    return key == other.key && index == other.index && type == other.type;
  }
};

void UnionExtractFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<UnionExtractBindData>(*func_expr.BindInfo());

  // this should be guaranteed by the binder
  const auto& vec = args.data[0];
  vec.Verify();

  D_ASSERT(info.index < UnionType::GetMemberCount(vec.GetType()));
  auto& member = UnionVector::GetMember(vec, info.index);
  result.Reference(member);
  result.Verify();
}

std::unique_ptr<FunctionData> UnionExtractBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(bound_function.GetArguments().size() == 2);
  if (arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::UNION) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("union_extract can only take a union parameter"));
  }
  idx_t union_member_count =
    UnionType::GetMemberCount(arguments[0]->GetReturnType());
  if (union_member_count == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Can't extract something from an empty union"));
  }
  bound_function.GetArguments()[0] = arguments[0]->GetReturnType();

  auto key_val = input.GetNonNullConstant(1);
  D_ASSERT(key_val.type().id() == LogicalTypeId::VARCHAR);
  auto& key_str = StringValue::Get(key_val);
  if (key_str.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Key name for union_extract must not be empty"));
  }
  auto key = Identifier(key_str);

  LogicalType return_type;
  idx_t key_index = 0;
  bool found_key = false;

  for (size_t i = 0; i < union_member_count; i++) {
    auto& member_name =
      UnionType::GetMemberName(arguments[0]->GetReturnType(), i);
    if (member_name == key) {
      found_key = true;
      key_index = i;
      return_type = UnionType::GetMemberType(arguments[0]->GetReturnType(), i);
      break;
    }
  }

  if (!found_key) {
    // LCOV_EXCL_START
    std::vector<std::string> candidates;
    candidates.reserve(union_member_count);
    for (idx_t i = 0; i < union_member_count; i++) {
      candidates.emplace_back(
        UnionType::GetMemberName(arguments[0]->GetReturnType(), i));
    }
    auto closest_settings = StringUtil::TopNJaroWinkler(candidates, key);
    auto message =
      StringUtil::CandidatesMessage(closest_settings, "Candidate Entries");
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("Could not find key ", SQLQuotedIdentifier::ToString(key),
              " in union\n", message));
    // LCOV_EXCL_STOP
  }

  bound_function.SetReturnType(return_type);
  return std::make_unique<UnionExtractBindData>(key, key_index, return_type);
}

}  // namespace

ScalarFunction UnionExtractFun::GetFunction() {
  // the arguments and return types are actually set in the binder function
  ScalarFunction fun({}, LogicalType::ANY, UnionExtractFunction,
                     UnionExtractBind, nullptr, nullptr);
  fun.GetSignature()
    .AddParameter("union", LogicalTypeId::UNION)
    .AddParameter("tag", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
