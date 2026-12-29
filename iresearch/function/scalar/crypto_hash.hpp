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

#pragma once

#include <absl/strings/escaping.h>

#include <string_view>
#include <vector>

#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/utils/crypto_hash.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/tracked.hpp"

namespace duckdb {
namespace crypto_hash_scalar {

template<typename Hash>
struct LocalState : public FunctionLocalState {
  irs::TrackedVector<std::string_view> messages;
  irs::TrackedVector<idx_t> rows;
  irs::TrackedVector<irs::Digest<Hash::kDigestSize>> digests;
};

template<typename Hash>
std::unique_ptr<FunctionLocalState> InitLocalState(
  ExpressionState&, const BoundFunctionExpression&, FunctionData*) {
  return std::make_unique<LocalState<Hash>>();
}

template<typename Hash, typename RESULT_TYPE, typename WRITE>
void HashFlat(LocalState<Hash>& local, const Vector& input, idx_t count,
              Vector& result, WRITE& write) {
  UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);
  const auto* strings = UnifiedVectorFormat::GetData<string_t>(format);
  result.SetVectorType(VectorType::FLAT_VECTOR);
  if (result.size() != count) {
    FlatVector::SetSize(result, count);
  }
  auto* out = FlatVector::GetDataMutable<RESULT_TYPE>(result);
  auto& validity = FlatVector::ValidityMutable(result);
  validity.Reset(count);
  local.rows.clear();
  if (format.validity.CannotHaveNull()) {
    local.messages.resize(count);
    for (idx_t row = 0; row < count; row++) {
      local.messages[row] = strings[format.sel->get_index(row)].AsView();
    }
  } else {
    local.messages.clear();
    for (idx_t row = 0; row < count; row++) {
      const auto index = format.sel->get_index(row);
      if (format.validity.RowIsValid(index)) {
        local.messages.push_back(strings[index].AsView());
        local.rows.push_back(row);
      } else {
        validity.SetInvalid(row);
      }
    }
  }
  local.digests.resize(local.messages.size());
  Hash::HashEach(local.messages, local.digests);
  if (local.rows.empty()) {
    for (idx_t row = 0; row < local.digests.size(); row++) {
      out[row] = write(result, local.digests[row]);
    }
    return;
  }
  for (idx_t i = 0; i < local.rows.size(); i++) {
    out[local.rows[i]] = write(result, local.digests[i]);
  }
}

template<typename Hash, typename RESULT_TYPE, typename WRITE>
void Execute(DataChunk& args, ExpressionState& state, Vector& result,
             WRITE write) {
  auto& local =
    downCast<LocalState<Hash>>(*ExecuteFunctionState::GetFunctionState(state));
  const auto& input = args.data[0];
  const auto count = args.size();
  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    if (result.size() != count) {
      FlatVector::SetSize(result, count);
    }
    if (ConstantVector::IsNull(input)) {
      ConstantVector::SetNull(result, true);
      return;
    }
    ConstantVector::Validity(result).SetValid(0);
    Hash hash;
    hash.Update(ConstantVector::GetData<string_t>(input)->AsView());
    ConstantVector::GetData<RESULT_TYPE>(result)[0] =
      write(result, hash.Finish());
    return;
  }
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    const auto dictionary_size = DictionaryVector::DictionarySize(input);
    const auto& values = DictionaryVector::Child(input);
    if (dictionary_size.IsValid() && dictionary_size.GetIndex() * 2 <= count &&
        values.GetVectorType() == VectorType::FLAT_VECTOR) {
      HashFlat<Hash, RESULT_TYPE>(local, values, dictionary_size.GetIndex(),
                                  result, write);
      result.Dictionary(result, dictionary_size.GetIndex(),
                        DictionaryVector::SelVector(input), count);
      return;
    }
  }
  HashFlat<Hash, RESULT_TYPE>(local, input, count, result, write);
}

template<typename Hash>
void HexFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  Execute<Hash, string_t>(
    args, state, result,
    [](Vector& result, const irs::Digest<Hash::kDigestSize>& digest) {
      auto hex = StringVector::EmptyString(result, 2 * digest.size());
      absl::BytesToHexStringInternal(digest.data(), hex.GetDataWriteable(),
                                     digest.size());
      hex.Finalize();
      return hex;
    });
}

template<typename Hash>
void DigestFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  Execute<Hash, string_t>(
    args, state, result,
    [](Vector& result, const irs::Digest<Hash::kDigestSize>& digest) {
      return StringVector::AddStringOrBlob(
        result, const_char_ptr_cast(digest.data()), digest.size());
    });
}

template<typename Hash>
ScalarFunction HashFunction(Identifier name, const Identifier& parameter,
                            const LogicalType& type,
                            const LogicalType& result_type,
                            scalar_function_t function) {
  ScalarFunction fun(std::move(name), {}, result_type, function, nullptr,
                     nullptr, InitLocalState<Hash>);
  fun.GetSignature().AddParameter(parameter, type);
  return fun;
}

template<typename Hash>
ScalarFunctionSet HashFunctions(const Identifier& name,
                                const Identifier& string_parameter,
                                const LogicalType& result_type,
                                scalar_function_t function) {
  ScalarFunctionSet set(name);
  set.AddFunction(HashFunction<Hash>(
    name, string_parameter, LogicalType::VARCHAR, result_type, function));
  set.AddFunction(
    HashFunction<Hash>(name, "blob", LogicalType::BLOB, result_type, function));
  return set;
}

}  // namespace crypto_hash_scalar
}  // namespace duckdb
