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

#include "connector/functions/es_vector.h"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <simdjson.h>

#include <array>
#include <cmath>
#include <iresearch/common/vector/array_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/function_binder.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "connector/functions/es_common.h"
#include "connector/functions/es_ip.h"
#include "connector/functions/es_mapping.h"
#include "server/utils/simdjson_sink.h"
#include "utils/json_builder.h"

namespace sdb::connector {
namespace {

constexpr uint32_t kMaxDims = 4096;
constexpr uint32_t kManyDims = 384;

// A type of the index options, and how the inverted index keeps the vectors:
// empty = it doesn't, a search compares all of them.
struct IndexOption {
  std::string_view name;
  std::string_view quant;
};

constexpr auto kIndexOptions = std::to_array<IndexOption>({
  {"bbq_hnsw", "osq"},
  {"flat", ""},
  {"hnsw", "none"},
  {"int4_flat", ""},
  {"int4_hnsw", "sq4"},
  {"int8_flat", ""},
  {"int8_hnsw", "sq8"},
});

struct Similarity {
  std::string_view name;
  std::string_view metric;
};

constexpr auto kSimilarities = std::to_array<Similarity>({
  {"l2_norm", "l2"},
  {"cosine", "cosine"},
  {"dot_product", "ip"},
  {"max_inner_product", "ip"},
});

std::string CompleteOptions(std::string_view name, uint32_t dims,
                            std::string_view given) {
  std::string type;
  uint32_t m = 16;
  uint32_t ef_construction = 100;
  bool graph = false;
  if (given.empty()) {
    type = dims < kManyDims ? "int8_hnsw" : "bbq_hnsw";
  } else {
    utils::JsonParser json;
    if (json.Parse(given) != simdjson::SUCCESS) {
      RefuseEsMapping("[index_options] is malformed");
    }
    for (auto entry : json.Document().get_object()) {
      const std::string_view key = entry.unescaped_key();
      simdjson::ondemand::value value = entry.value();
      if (key == "type") {
        type = std::string_view{value.get_string()};
      } else if (key == "m" || key == "ef_construction") {
        graph = true;
        int64_t number = 0;
        if (value.get_int64().get(number) != simdjson::SUCCESS || number < 2 ||
            number > 10000) {
          RefuseEsMapping(absl::StrCat("[", key, "] of the [index_options] on ",
                                       "field [", name,
                                       "] has to be from 2 to 10000"));
        }
        (key == "m" ? m : ef_construction) = static_cast<uint32_t>(number);
      } else {
        RefuseEsMapping(absl::StrCat("[", key, "] in the [index_options] on ",
                                     "field [", name,
                                     "] is not supported yet"));
      }
    }
  }
  if (type.empty()) {
    RefuseEsMapping("[index_options] requires field [type] to be configured");
  }
  const auto known = absl::c_find_if(
    kIndexOptions, [&](const auto& option) { return option.name == type; });
  if (known == kIndexOptions.end()) {
    RefuseEsMapping(absl::StrCat("the [index_options] type [", type,
                                 "] on field [", name,
                                 "] is not supported yet"));
  }
  if (known->quant.empty()) {
    if (graph) {
      RefuseEsMapping(absl::StrCat("Mapping definition for [", name,
                                   "] has unsupported parameters:  [m]"));
    }
    return absl::StrCat(R"({"type":")", type, "\"}");
  }
  if (ef_construction < m) {
    RefuseEsMapping(absl::StrCat("an [ef_construction] below [m] on field [",
                                 name, "] is not supported yet"));
  }
  return absl::StrCat(
    R"({"type":")", type, R"(","m":)", m, R"(,"ef_construction":)",
    ef_construction,
    type == "bbq_hnsw" ? R"(,"rescore_vector":{"oversample":3.0}})" : "}");
}

void AppendVector(std::span<const float> vector, utils::JsonBuilder& sb) {
  std::string_view separator;
  for (const auto value : vector) {
    sb.AppendRaw(std::exchange(separator, ","));
    sb.Append(value);
  }
}

void VectorTextFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                        duckdb::Vector& result) {
  auto& input = args.data[0];
  const auto dims = duckdb::ArrayType::GetSize(input.GetType());
  const auto only_values = args.data[1].GetValue(0).GetValue<bool>();
  input.Flatten();
  const auto& child = duckdb::ArrayVector::GetChild(input);
  const auto* values = duckdb::FlatVector::GetData<float>(child);
  const auto& validity = duckdb::FlatVector::Validity(input);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  utils::JsonBuilder sb;
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    if (!validity.RowIsValid(row)) {
      duckdb::FlatVector::ValidityMutable(result).SetInvalid(row);
      continue;
    }
    sb.Truncate(0);
    sb.AppendRaw(only_values ? "" : "[");
    AppendVector({values + row * dims, dims}, sb);
    sb.AppendRaw(only_values ? "" : "]");
    out[row] = duckdb::StringVector::AddString(result, sb.View());
  }
}

// Whether the document has the member itself, as in a row written with SQL.
bool HasMember(std::string_view source, std::string_view name) {
  if (!absl::StrContains(source, name)) {
    return false;
  }
  utils::JsonParser json;
  if (json.Parse(source) != simdjson::SUCCESS) {
    return false;
  }
  for (auto field : json.Document().get_object()) {
    if (std::string_view{field.unescaped_key()} == name) {
      return true;
    }
  }
  return false;
}

constexpr std::string_view kWithVectorsFunction = "sdb_es_with_vectors";

// The document, then a name and a vector for each of them.
void WithVectorsFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                         duckdb::Vector& result) {
  struct Member {
    std::string name;
    const float* values;
    const duckdb::ValidityMask* validity;
    size_t dims;
  };
  std::vector<Member> members;
  members.reserve(args.ColumnCount() / 2);
  for (size_t i = 1; i < args.ColumnCount(); i += 2) {
    auto& vector = args.data[i + 1];
    vector.Flatten();
    members.push_back({.name = args.data[i].GetValue(0).ToString(),
                       .values = duckdb::FlatVector::GetData<float>(
                         duckdb::ArrayVector::GetChild(vector)),
                       .validity = &duckdb::FlatVector::Validity(vector),
                       .dims = duckdb::ArrayType::GetSize(vector.GetType())});
  }
  duckdb::UnifiedVectorFormat sources;
  args.data[0].ToUnifiedFormat(sources);
  const auto* texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(sources);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  utils::JsonBuilder sb;
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto at = sources.sel->get_index(row);
    if (!sources.validity.RowIsValid(at)) {
      duckdb::FlatVector::ValidityMutable(result).SetInvalid(row);
      continue;
    }
    sb.Truncate(0);
    auto source = absl::StripTrailingAsciiWhitespace(texts[at].AsView());
    source.remove_suffix(1);
    source = absl::StripTrailingAsciiWhitespace(source);
    sb.AppendRaw(source);
    bool first = source.ends_with('{') &&
                 absl::StripLeadingAsciiWhitespace(source).size() == 1;
    for (const auto& [name, values, validity, dims] : members) {
      if (!validity->RowIsValid(row) || HasMember(texts[at].AsView(), name)) {
        continue;
      }
      sb.AppendRaw(std::exchange(first, false) ? "" : ",");
      sb.AppendQuoted(name);
      sb.AppendRaw(":[");
      AppendVector({values + row * dims, dims}, sb);
      sb.AppendRaw("]");
    }
    sb.AppendRaw("}");
    out[row] = duckdb::StringVector::AddString(result, sb.View());
  }
}

std::unique_ptr<duckdb::Expression> BindWholeSource(
  duckdb::FunctionBindExpressionInput& input) {
  const auto& row = input.children[0]->GetReturnType();
  if (row.id() != duckdb::LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG(kEsWholeSourceFunction, " expects a row"));
  }
  const auto field = [&](const duckdb::Identifier& name) {
    std::vector<std::unique_ptr<duckdb::Expression>> args;
    args.push_back(input.children[0]->Copy());
    args.push_back(std::make_unique<duckdb::BoundConstantExpression>(
      duckdb::Value{name.GetIdentifierName()}));
    return duckdb::FunctionBinder{input.context}.BindScalarFunction(
      duckdb::Identifier{DEFAULT_SCHEMA}, duckdb::Identifier{"struct_extract"},
      std::move(args));
  };
  std::vector<std::unique_ptr<duckdb::Expression>> args;
  args.push_back(field(duckdb::Identifier{kEsSourceColumn}));
  for (const auto& [name, type] : duckdb::StructType::GetChildTypes(row)) {
    if (type.id() == duckdb::LogicalTypeId::ARRAY &&
        duckdb::ArrayType::GetChildType(type).id() ==
          duckdb::LogicalTypeId::FLOAT) {
      args.push_back(std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value{name.GetIdentifierName()}));
      args.push_back(field(name));
    }
  }
  if (args.size() == 1) {
    return std::move(args.front());
  }
  return duckdb::FunctionBinder{input.context}.BindScalarFunction(
    duckdb::Identifier{DEFAULT_SCHEMA},
    duckdb::Identifier{kWithVectorsFunction}, std::move(args));
}

}  // namespace

void CompleteEsVector(std::string_view name, EsFieldMapping& field) {
  auto& parameters = field.parameters;
  uint32_t dims = 0;
  const auto given = field.Get("dims");
  if (given.empty()) {
    RefuseEsMapping(absl::StrCat("a [dense_vector] without [dims] on field [",
                                 name, "] is not supported yet"));
  }
  if (!absl::SimpleAtoi(given, &dims) || given.starts_with('"')) {
    RefuseEsMapping(absl::StrCat("Property [dims] on field [", name,
                                 "] must be an integer but got [", given, "]"));
  }
  if (dims == 0 || dims > kMaxDims) {
    RefuseEsMapping(
      absl::StrCat("The number of dimensions should be in the range [1, ",
                   kMaxDims, "] but was [", dims, "]"));
  }
  if (field.Get("index") == "false") {
    for (const std::string_view parameter : {"similarity", "index_options"}) {
      if (!field.Get(parameter).empty()) {
        RefuseEsMapping(
          absl::StrCat("Field [", parameter,
                       "] can only be specified for a field of type "
                       "[dense_vector] when it is indexed"));
      }
    }
    return;
  }
  parameters["index"] = "true";
  const auto& similarity =
    parameters.try_emplace("similarity", "cosine").first->second;
  if (absl::c_none_of(kSimilarities, [&](const Similarity& entry) {
        return entry.name == similarity;
      })) {
    RefuseEsMapping(absl::StrCat(
      "Unknown value [", similarity,
      "] for field [similarity] - accepted values are [l2_norm, cosine, "
      "dot_product, max_inner_product]"));
  }
  parameters["index_options"] =
    CompleteOptions(name, dims, field.Get("index_options"));
}

duckdb::LogicalType EsVectorColumn(const EsFieldMapping& field) {
  uint32_t dims = 0;
  const bool parsed = absl::SimpleAtoi(field.Get("dims"), &dims);
  SDB_ENSURE(parsed, "a mapping keeps parsed dims");
  return duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, dims);
}

duckdb::case_insensitive_map_t<duckdb::Value> EsVectorOptions(
  const EsFieldMapping& field) {
  duckdb::case_insensitive_map_t<duckdb::Value> options;
  options.emplace(
    "metric", duckdb::Value{std::string{
                absl::c_find_if(kSimilarities, [&](const Similarity& entry) {
                  return entry.name == field.Get("similarity");
                })->metric}});
  utils::JsonParser json;
  const bool parsed =
    json.Parse(field.Get("index_options")) == simdjson::SUCCESS;
  SDB_ENSURE(parsed, "a mapping keeps parsed options");
  for (auto entry : json.Document().get_object()) {
    const std::string_view key = entry.unescaped_key();
    if (key == "type") {
      const std::string_view type = entry.value().get_string();
      options.emplace("quant",
                      duckdb::Value{std::string{
                        absl::c_find_if(kIndexOptions, [&](const auto& option) {
                          return option.name == type;
                        })->quant}});
    } else if (key == "m" || key == "ef_construction") {
      options.emplace(std::string{key}, duckdb::Value::BIGINT(
                                          int64_t{entry.value().get_int64()}));
    }
  }
  return options;
}

std::string ReadEsVector(std::string_view json, std::span<float> out) {
  json = absl::StripAsciiWhitespace(json);
  if (!absl::ConsumePrefix(&json, "[")) {
    if (json.size() < 2 || json.front() != '"') {
      return "an array of numbers is expected";
    }
    std::string bytes;
    if (!absl::Base64Unescape(json.substr(1, json.size() - 2), &bytes)) {
      return "failed to decode vector: value must be a valid base64 string";
    }
    if (bytes.size() != out.size() * sizeof(float)) {
      return absl::StrCat(
        "failed to decode vector: Base64 decoded vector byte "
        "length [",
        bytes.size(), "] does not match the expected length ", "of [",
        out.size() * sizeof(float), "] for dimension count [", out.size(), "]");
    }
    for (size_t i = 0; i < out.size(); ++i) {
      out[i] = absl::bit_cast<float>(
        absl::big_endian::Load32(bytes.data() + i * sizeof(float)));
    }
    return {};
  }
  const auto* at = json.data();
  const auto* const end = at + json.size();
  const auto skip = [&] {
    while (at != end && absl::ascii_isspace(*at)) {
      ++at;
    }
  };
  size_t count = 0;
  for (skip(); at != end && *at != ']'; skip()) {
    if (count != 0) {
      if (*at != ',') {
        return "an array of numbers is expected";
      }
      ++at;
      skip();
    }
    float value = 0;
    const auto [next, ec] =
      fast_float::from_chars(at, end, value, fast_float::chars_format::json);
    if (ec != std::errc{} && ec != std::errc::result_out_of_range) {
      return "an array of numbers is expected";
    }
    if (count == out.size()) {
      return absl::StrCat("it has more dimensions than defined in the mapping ",
                          "[", out.size(), "]");
    }
    out[count++] = value;
    at = next;
  }
  if (count != out.size()) {
    return absl::StrCat("it has a different number of dimensions [", count,
                        "] than defined in the mapping [", out.size(), "]");
  }
  return {};
}

std::string EsVectorProblem(std::string_view similarity,
                            std::span<const float> vector) {
  float squares = 0;
  bool finite = true;
  for (const auto value : vector) {
    squares += value * value;
    finite &= std::isfinite(value);
  }
  if (!finite) {
    return "element_type [float] vectors do not support infinite values";
  }
  if (!std::isfinite(squares)) {
    return "NaN or Infinite magnitude detected, this usually means the vector "
           "values are too extreme to fit within a float.";
  }
  if (similarity == "cosine" && squares == 0) {
    return "The [cosine] similarity does not support vectors with zero "
           "magnitude.";
  }
  if (similarity == "dot_product" && std::abs(squares - 1) > 1e-4F) {
    return "The [dot_product] similarity can only be used with unit-length "
           "vectors.";
  }
  return {};
}

std::string WriteEsVector(duckdb::Vector& vec, duckdb::idx_t row,
                          std::string_view json, std::string_view similarity) {
  const auto dims = duckdb::ArrayType::GetSize(vec.GetType());
  auto& child = duckdb::ArrayVector::GetChildMutable(vec);
  const std::span<float> out{
    duckdb::FlatVector::GetDataMutable<float>(child) + row * dims, dims};
  auto problem = ReadEsVector(json, out);
  return problem.empty() ? EsVectorProblem(similarity, out) : problem;
}

std::string WithoutEsMembers(std::string_view source,
                             std::span<const std::string_view> members) {
  std::string out;
  out.reserve(source.size());
  const auto* at = source.data();
  const auto* const end = at + source.size();
  for (const auto member : members) {
    out.append(at, member.data());
    at = member.data() + member.size();
    const auto rest = absl::StripLeadingAsciiWhitespace(
      std::string_view{at, static_cast<size_t>(end - at)});
    if (rest.starts_with(',')) {
      at = rest.data() + 1;
      continue;
    }
    absl::StripTrailingAsciiWhitespace(&out);
    if (out.ends_with(',')) {
      out.pop_back();
    }
  }
  out.append(at, end);
  return out;
}

void RegisterEsVector(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunction text{
    duckdb::Identifier{kEsVectorTextFunction},
    {duckdb::LogicalType::ANY, duckdb::LogicalType::BOOLEAN},
    duckdb::LogicalType::JSON(),
    VectorTextFunction};
  text.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  loader.AddFunction(std::move(text));
  duckdb::ScalarFunction whole{duckdb::Identifier{kEsWholeSourceFunction},
                               {duckdb::LogicalType::ANY},
                               duckdb::LogicalType::VARCHAR,
                               nullptr};
  whole.SetBindExpressionCallback(BindWholeSource);
  loader.AddFunction(std::move(whole));
  duckdb::ScalarFunction with{duckdb::Identifier{kWithVectorsFunction},
                              {duckdb::LogicalType::VARCHAR},
                              duckdb::LogicalType::VARCHAR,
                              WithVectorsFunction};
  with.GetSignature().AddArgs("vectors", duckdb::LogicalType::ANY);
  with.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  loader.AddFunction(std::move(with));
}

}  // namespace sdb::connector
