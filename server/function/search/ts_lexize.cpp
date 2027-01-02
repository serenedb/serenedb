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

#include "server/function/search/ts_lexize.hpp"

#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/catalog/tokenizer/tsdictionary.hpp"
#include "server/execution/dml/insert_limits.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/search/list_token_sink.hpp"
#include "server/function/search/search.hpp"
#include "server/function/search/tokenizer_functions.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/function/set.hpp"
#include "server/optimizer/search/geo_validate.hpp"
#include "server/planner/expression/function.hpp"

namespace sdb::connector {
namespace {

[[noreturn]] void ThrowNoDictionary(std::string_view name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
    ERR_MSG("text search dictionary \"", name, "\" does not exist"));
}

irs::analysis::TokenizerPool::Lease AcquireForRows(
  duckdb::ExpressionState& state, std::string_view dict_name,
  const duckdb::LogicalType& element) {
  auto& ctx = state.GetContext();
  const auto* dictionary = FindDictionary(
    ctx,
    irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
      .Scope()
      .get(),
    dict_name);
  if (!dictionary) {
    ThrowNoDictionary(dict_name);
  }
  const auto pool = pg::PoolOf(ctx, *dictionary, element);
  const auto term_type = pool->Config().term_type;
  if (element.id() == duckdb::LogicalTypeId::VARCHAR &&
      term_type != duckdb::LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("text search dictionary \"", dict_name,
                            "\" produces ", magic_enum::enum_name(term_type),
                            " tokens; pass the dictionary name as a constant"));
  }
  return irs::analysis::TokenizerPool::Acquire(pool, ctx);
}

struct DictionaryGroups {
  irs::TrackedVector<std::string_view> names;
  irs::TrackedVector<irs::TrackedVector<uint32_t>> rows;
};

DictionaryGroups GroupByDictionary(const duckdb::UnifiedVectorFormat& dicts,
                                   const duckdb::UnifiedVectorFormat& values,
                                   uint32_t count, ListTokenSink& sink) {
  DictionaryGroups groups;
  irs::TrackedFlatHashMap<std::string_view, uint32_t> index;
  const auto* names =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(dicts);
  for (uint32_t r = 0; r < count; ++r) {
    const auto idx = dicts.sel->get_index(r);
    if (!dicts.validity.RowIsValid(idx) ||
        !values.validity.RowIsValid(values.sel->get_index(r))) {
      sink.SetNull(r);
      continue;
    }
    const auto name = names[idx].AsView();
    const auto [it, inserted] =
      index.try_emplace(name, static_cast<uint32_t>(groups.names.size()));
    if (inserted) {
      groups.names.push_back(name);
      groups.rows.emplace_back();
    }
    groups.rows[it->second].push_back(r);
  }
  return groups;
}

template<typename FillGroup>
void LexizeByDictionary(const duckdb::DataChunk& args, duckdb::Vector& result,
                        FillGroup&& fill_group) {
  const auto count = static_cast<uint32_t>(args.size());
  duckdb::UnifiedVectorFormat dicts;
  args.data[0].ToUnifiedFormat(dicts);
  duckdb::UnifiedVectorFormat values;
  args.data[1].ToUnifiedFormat(values);
  irs::TokenSink writer;
  ListTokenSink sink{result, duckdb::VectorType::FLAT_VECTOR, count, writer};
  const auto groups = GroupByDictionary(dicts, values, count, sink);
  for (size_t g = 0; g < groups.names.size(); ++g) {
    fill_group(sink, values, groups.names[g], groups.rows[g]);
  }
}

void TsLexizeFunctionDynamic(duckdb::DataChunk& args,
                             duckdb::ExpressionState& state,
                             duckdb::Vector& result) {
  const auto& input = args.data[1];
  LexizeByDictionary(
    args, result,
    [&](ListTokenSink& sink, const duckdb::UnifiedVectorFormat& texts,
        std::string_view dictionary, std::span<const uint32_t> rows) {
      auto tokenizer = AcquireForRows(state, dictionary, input.GetType());
      duckdb::SelectionVector sel{rows.size()};
      for (size_t i = 0; i < rows.size(); ++i) {
        sel.set_index(i, texts.sel->get_index(rows[i]));
      }
      sink.FillGroup(*tokenizer, input, SliceFormat(texts, sel),
                     static_cast<uint32_t>(rows.size()), rows.data(), true);
    });
}

void TsLexizeArrayFunctionDynamic(duckdb::DataChunk& args,
                                  duckdb::ExpressionState& state,
                                  duckdb::Vector& result) {
  const auto& child = duckdb::ListVector::GetChild(args.data[1]);
  duckdb::UnifiedVectorFormat elements;
  child.ToUnifiedFormat(elements);
  irs::TrackedVector<uint32_t> owners;
  LexizeByDictionary(
    args, result,
    [&](ListTokenSink& sink, const duckdb::UnifiedVectorFormat& lists,
        std::string_view dictionary, std::span<const uint32_t> rows) {
      const auto* entries =
        duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(lists);
      duckdb::idx_t total = 0;
      for (const auto r : rows) {
        total += entries[lists.sel->get_index(r)].length;
      }
      if (total == 0) {
        return;
      }
      auto tokenizer = AcquireForRows(state, dictionary, child.GetType());
      duckdb::SelectionVector sel{total};
      owners.clear();
      owners.reserve(total);
      for (const auto r : rows) {
        const auto& entry = entries[lists.sel->get_index(r)];
        for (duckdb::idx_t k = 0; k < entry.length; ++k) {
          sel.set_index(owners.size(),
                        elements.sel->get_index(entry.offset + k));
          owners.push_back(r);
        }
      }
      sink.FillGroup(*tokenizer, child, SliceFormat(elements, sel),
                     static_cast<uint32_t>(total), owners.data(), false);
    });
}

using ScalarFnPtr = void (*)(duckdb::DataChunk&, duckdb::ExpressionState&,
                             duckdb::Vector&);

std::unique_ptr<duckdb::FunctionData> TsLexizeBind(
  duckdb::BindScalarFunctionInput& input) {
  auto& fn = input.GetBoundFunction();
  if (const auto& arg = input.GetArguments()[1]->GetReturnType();
      arg.id() == duckdb::LogicalTypeId::GEOMETRY) {
    ValidateGeometryCRS84(arg, "ts_lexize()");
  }

  if (auto val = input.TryGetConstant(0); val && !val->IsNull()) {
    const auto& dict_name = duckdb::StringValue::Get(*val);
    const auto* dictionary = BindDictionary(input, dict_name);
    if (!dictionary) {
      ThrowNoDictionary(dict_name);
    }
    return BindDictionaryLexize(input.GetClientContext(), fn, *dictionary);
  }
  if (!input.TryGetConstant(0)) {
    fn.SetFallible();
  }
  fn.SetStability(duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY);
  return nullptr;
}

duckdb::ScalarFunction MakeFn(std::vector<duckdb::LogicalType> args,
                              const duckdb::LogicalType& token,
                              ScalarFnPtr dynamic_fn,
                              duckdb::bind_scalar_function_t bind) {
  duckdb::ScalarFunction f{
    std::move(args),
    duckdb::LogicalType::LIST(token),
    dynamic_fn,
    bind,
  };
  f.SetDeserializeCallback(DeserializeLexize);
  f.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  return f;
}

}  // namespace

void RegisterTsLexize(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunctionSet set{"ts_lexize"};
  for (auto text : {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
    set.AddFunction(MakeFn({duckdb::LogicalType::VARCHAR, text}, text,
                           TsLexizeFunctionDynamic, TsLexizeBind));
    set.AddFunction(
      MakeFn({duckdb::LogicalType::VARCHAR, duckdb::LogicalType::LIST(text)},
             text, TsLexizeArrayFunctionDynamic, TsLexizeBind));
  }
  set.AddFunction(
    MakeFn({duckdb::LogicalType::VARCHAR, duckdb::LogicalType::GEOMETRY()},
           duckdb::LogicalType::BLOB, TsLexizeFunctionDynamic, TsLexizeBind));
  set.AddFunction(MakeTokenizerLexize(TokenizerType()));
  set.AddFunction(
    MakeTokenizerLexize(duckdb::FunctionSignature::LambdaSourceType()));
  loader.AddFunction(std::move(set));
}

}  // namespace sdb::connector
