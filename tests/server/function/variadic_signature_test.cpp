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

#include <absl/functional/function_ref.h>
#include <gtest/gtest.h>

#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/builtin.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/function.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

void Reject(absl::FunctionRef<void()> verify) {
#ifdef SDB_DEV
  EXPECT_DEATH(verify(), "parameter|signature");
#else
  EXPECT_THROW(verify(), irs::SqlException);
#endif
}

TEST(SignatureTest, KeywordOnlyAfterArgs) {
  FunctionSignature sig;
  sig.AddParameter("a", LogicalType::INTEGER);
  sig.AddArgs("args", LogicalType::INTEGER);
  sig.AddKeywordOnly("kw", LogicalType::INTEGER);
  sig.AddKwargs("kwargs", LogicalType::ANY);
  sig.SetReturnType(LogicalType::BIGINT);
  EXPECT_NO_THROW(sig.Verify());
  EXPECT_EQ(sig.GetParameter(0).GetKind(), FunctionParameterKind::STANDARD);
  EXPECT_EQ(sig.GetParameter(2).GetKind(), FunctionParameterKind::KEYWORD_ONLY);
  EXPECT_EQ(sig.GetPositionalParameterCount(), 1);
  EXPECT_EQ(sig.GetRequiredParameterCount(), 2);
  EXPECT_FALSE(sig.GetParameterIndexByName("args").IsValid());
  EXPECT_EQ(sig.GetParameterIndexByName("kw").GetIndex(), 2);
  EXPECT_EQ(sig.ToString(),
            "(a INTEGER, *args INTEGER, kw INTEGER, **kwargs ANY) -> BIGINT");
}

TEST(SignatureTest, KeywordClosesPositionals) {
  FunctionSignature sig;
  sig.AddParameter("a", LogicalType::INTEGER);
  sig.AddKeywordOnly("kw", LogicalType::INTEGER, Value(LogicalType::INTEGER));
  sig.SetReturnType(LogicalType::BIGINT);
  EXPECT_NO_THROW(sig.Verify());
  EXPECT_EQ(sig.GetParameter(0).GetKind(), FunctionParameterKind::STANDARD);
  EXPECT_EQ(sig.GetParameter(1).GetKind(), FunctionParameterKind::KEYWORD_ONLY);
  EXPECT_EQ(sig.GetParameterCount(), 2);
  EXPECT_EQ(sig.GetArgs(), nullptr);
  EXPECT_EQ(sig.GetPositionalParameterCount(), 1);
  EXPECT_EQ(sig.GetRequiredParameterCount(), 1);
  EXPECT_EQ(sig.GetParameterIndexByName("kw").GetIndex(), 1);
  EXPECT_EQ(sig.ToString(), "(a INTEGER, *, kw INTEGER := NULL) -> BIGINT");
}

TEST(SignatureTest, ArgsReplacesBareStar) {
  FunctionSignature sig;
  sig.AddParameter("a", LogicalType::INTEGER);
  sig.AddArgs("args", LogicalType::INTEGER);
  sig.AddKeywordOnly("kw", LogicalType::INTEGER, Value(LogicalType::INTEGER));
  sig.SetReturnType(LogicalType::BIGINT);
  EXPECT_NO_THROW(sig.Verify());
  ASSERT_TRUE(sig.GetArgs());
  EXPECT_EQ(sig.ToString(),
            "(a INTEGER, *args INTEGER, kw INTEGER := NULL) -> BIGINT");
}

TEST(SignatureTest, KeywordBeforeKwargs) {
  FunctionSignature sig;
  sig.AddParameter("a", LogicalType::INTEGER);
  sig.AddKeywordOnly("kw", LogicalType::INTEGER, Value(LogicalType::INTEGER));
  sig.AddKwargs("kwargs", LogicalType::ANY);
  sig.SetReturnType(LogicalType::BIGINT);
  EXPECT_NO_THROW(sig.Verify());
  EXPECT_FALSE(sig.GetArgs());
  EXPECT_EQ(sig.GetKwargs()->GetType(), LogicalType::ANY);
  EXPECT_EQ(sig.ToString(),
            "(a INTEGER, *, kw INTEGER := NULL, **kwargs ANY) -> BIGINT");
}

TEST(SignatureTest, KeywordsOnly) {
  FunctionSignature sig;
  sig.AddKeywordOnly("kw", LogicalType::INTEGER, Value(LogicalType::INTEGER));
  sig.SetReturnType(LogicalType::BIGINT);
  EXPECT_NO_THROW(sig.Verify());
  EXPECT_EQ(sig.GetPositionalParameterCount(), 0);
  EXPECT_EQ(sig.ToString(), "(*, kw INTEGER := NULL) -> BIGINT");
}

TEST(SignatureTest, PositionalOnlyNamesAreHidden) {
  FunctionSignature sig;
  sig.AddPositionalOnly("a", LogicalType::INTEGER);
  sig.AddParameter("b", LogicalType::INTEGER);
  sig.AddKwargs("kwargs", LogicalType::ANY);
  sig.SetReturnType(LogicalType::BIGINT);
  EXPECT_NO_THROW(sig.Verify());
  EXPECT_EQ(sig.GetParameter(0).GetKind(),
            FunctionParameterKind::POSITIONAL_ONLY);
  EXPECT_EQ(sig.GetParameter(1).GetKind(), FunctionParameterKind::STANDARD);
  EXPECT_EQ(sig.GetPositionalParameterCount(), 2);
  EXPECT_EQ(sig.GetPositionalOnlyParameterCount(), 1);
  EXPECT_FALSE(sig.GetParameterIndexByName("a").IsValid());
  EXPECT_EQ(sig.GetParameterIndexByName("b").GetIndex(), 1);
  EXPECT_EQ(sig.ToString(),
            "(a INTEGER, /, b INTEGER, **kwargs ANY) -> BIGINT");
}

TEST(SignatureTest, PositionalOnlyMixed) {
  FunctionSignature sig;
  sig.AddPositionalOnly("a", LogicalType::INTEGER);
  sig.AddParameter("b", LogicalType::INTEGER);
  sig.AddArgs("args", LogicalType::INTEGER);
  sig.AddKeywordOnly("kw", LogicalType::INTEGER, Value(LogicalType::INTEGER));
  sig.SetReturnType(LogicalType::BIGINT);
  EXPECT_NO_THROW(sig.Verify());
  EXPECT_EQ(
    sig.ToString(),
    "(a INTEGER, /, b INTEGER, *args INTEGER, kw INTEGER := NULL) -> BIGINT");
  FunctionSignature only;
  only.AddPositionalOnly("a", LogicalType::INTEGER);
  only.AddPositionalOnly("b", LogicalType::INTEGER);
  only.SetReturnType(LogicalType::BIGINT);
  EXPECT_NO_THROW(only.Verify());
  EXPECT_EQ(only.GetPositionalOnlyParameterCount(), 2);
  EXPECT_EQ(only.ToString(), "(a INTEGER, b INTEGER, /) -> BIGINT");
  FunctionSignature ordered;
  ordered.AddParameter("b", LogicalType::INTEGER);
  ordered.AddPositionalOnly("a", LogicalType::INTEGER);
  EXPECT_EQ(ordered.GetParameter(0).GetName(), "b");
  Reject([&] { ordered.Verify(); });
}

TEST(SignatureTest, PositionalOnlyOrder) {
  using Kind = FunctionParameterKind;
  auto i32 = LogicalType::INTEGER;
  auto verify = [](std::vector<FunctionParameter> params) {
    FunctionSignature(std::move(params), LogicalType::BIGINT).Verify();
  };
  EXPECT_NO_THROW(verify({{"a", i32, {}, Kind::POSITIONAL_ONLY}, {"b", i32}}));
  Reject([&] { verify({{"b", i32}, {"a", i32, {}, Kind::POSITIONAL_ONLY}}); });
  Reject([&] {
    verify({{"args", i32, {}, Kind::VAR_POSITIONAL},
            {"a", i32, {}, Kind::POSITIONAL_ONLY}});
  });
  Reject([&] {
    verify({{"kw", i32, {}, Kind::KEYWORD_ONLY},
            {"a", i32, {}, Kind::POSITIONAL_ONLY}});
  });
}

TEST(SignatureTest, VariadicOrder) {
  using Kind = FunctionParameterKind;
  auto i32 = LogicalType::INTEGER;
  auto verify = [](std::vector<FunctionParameter> params) {
    FunctionSignature(std::move(params), LogicalType::BIGINT).Verify();
  };
  EXPECT_NO_THROW(verify({{"a", i32},
                          {"args", i32, {}, Kind::VAR_POSITIONAL},
                          {"kw", i32, {}, Kind::KEYWORD_ONLY}}));
  Reject([&] {
    verify({{"x", i32, {}, Kind::VAR_POSITIONAL},
            {"y", i32, {}, Kind::VAR_POSITIONAL}});
  });
  Reject([&] {
    verify(
      {{"x", i32, {}, Kind::VAR_KEYWORD}, {"y", i32, {}, Kind::VAR_KEYWORD}});
  });
  Reject([&] {
    verify(
      {{"x", i32, {}, Kind::VAR_KEYWORD}, {"kw", i32, {}, Kind::KEYWORD_ONLY}});
  });
  Reject([&] {
    verify({{"x", i32, {}, Kind::VAR_KEYWORD},
            {"y", i32, {}, Kind::VAR_POSITIONAL}});
  });
  Reject([&] { verify({{"x", i32, {}, Kind::VAR_POSITIONAL}, {"a", i32}}); });
  Reject([&] { verify({{"kw", i32, {}, Kind::KEYWORD_ONLY}, {"a", i32}}); });
  Reject([&] {
    verify({{"kw", i32, {}, Kind::KEYWORD_ONLY},
            {"x", i32, {}, Kind::VAR_POSITIONAL}});
  });
  Reject(
    [&] { verify({{"x", i32, Value::INTEGER(1), Kind::VAR_POSITIONAL}}); });
  FunctionSignature sig;
  sig.AddParameter("a", i32, Value::INTEGER(1));
  sig.AddArgs("args", i32);
  sig.AddKeywordOnly("kw", i32, Value::INTEGER(1));
  sig.AddKeywordOnly("kw2", i32);
  EXPECT_NO_THROW(sig.Verify());
}

namespace {

struct DefaultsProbe {
  std::vector<Value> inputs;
  named_argument_map_t named_parameters;
};
thread_local DefaultsProbe defaults_probe;
std::unique_ptr<FunctionData> DefaultsProbeBind(
  ClientContext&, TableFunctionBindInput& input,
  std::vector<LogicalType>& types, std::vector<Identifier>& names) {
  defaults_probe.inputs = input.inputs;
  defaults_probe.named_parameters = input.named_parameters;
  types.push_back(LogicalType::BOOLEAN);
  names.emplace_back("ok");
  return std::make_unique<TableFunctionData>();
}
void DefaultsProbeScan(ClientContext&, TableFunctionInput&, DataChunk& output) {
  output.SetChildCardinality(0);
}

}  // namespace
std::vector<Identifier> OptionNames(const named_argument_map_t& options) {
  std::vector<Identifier> names;
  for (const auto& entry : options) {
    names.push_back(entry.first);
  }
  return names;
}

TEST(SignatureTest, TableFunctionDefaults) {
  Connection con;
  con.Query("SELECT * FROM defaults_probe()")->ThrowIfError();
  EXPECT_EQ(defaults_probe.inputs, (std::vector<Value>{Value::INTEGER(42)}));
  EXPECT_EQ(defaults_probe.named_parameters.size(), 1);
  EXPECT_EQ(defaults_probe.named_parameters.at("k"), Value::INTEGER(7));
  con
    .Query("SELECT * FROM defaults_probe(1, k := NULL, o := 2, untyped := 'x')")
    ->ThrowIfError();
  EXPECT_EQ(defaults_probe.inputs, (std::vector<Value>{Value::INTEGER(1)}));
  EXPECT_EQ(defaults_probe.named_parameters.size(), 3);
  ASSERT_TRUE(defaults_probe.named_parameters.at("k").IsNull());
  EXPECT_EQ(defaults_probe.named_parameters.at("o"), Value::INTEGER(2));
  EXPECT_EQ(defaults_probe.named_parameters.at("untyped"), Value("x"));
  con.Query("SELECT * FROM defaults_probe(a := 3, o := 4)")->ThrowIfError();
  EXPECT_EQ(defaults_probe.inputs, (std::vector<Value>{Value::INTEGER(3)}));
  EXPECT_EQ(defaults_probe.named_parameters.at("k"), Value::INTEGER(7));
  EXPECT_EQ(defaults_probe.named_parameters.at("o"), Value::INTEGER(4));
}

TEST(SignatureTest, TableFunctionCastsDefaults) {
  Connection con;
  con.Query("SELECT * FROM defaults_cast_probe()")->ThrowIfError();
  EXPECT_EQ(defaults_probe.inputs.size(), 2);
  EXPECT_EQ(defaults_probe.inputs[0].type(), LogicalType::BIGINT);
  EXPECT_EQ(defaults_probe.inputs[0], Value::BIGINT(42));
  EXPECT_EQ(defaults_probe.inputs[1].type(), LogicalType::INTEGER);
  EXPECT_EQ(defaults_probe.named_parameters.at("k").type(),
            LogicalType::VARCHAR);
  EXPECT_EQ(defaults_probe.named_parameters.at("k"), Value("7"));
}

namespace {

thread_local named_argument_map_t options_probe;
std::unique_ptr<FunctionData> OptionsProbeBind(ClientContext&,
                                               TableFunctionBindInput& input,
                                               std::vector<LogicalType>& types,
                                               std::vector<Identifier>& names) {
  options_probe = input.named_parameters;
  types.push_back(LogicalType::BOOLEAN);
  names.emplace_back("ok");
  return std::make_unique<TableFunctionData>();
}

}  // namespace
void RegisterSignatureProbes(BuiltinFunctions& loader) {
  {
    FunctionSignature sig;
    sig.AddParameter("a", LogicalType::INTEGER, Value::INTEGER(42));
    sig.AddKeywordOnly("k", LogicalType::INTEGER, Value::INTEGER(7));
    sig.WithTypedKwargs("options", [](TypedKwargs& options) {
      options.Add("o", LogicalType::INTEGER).Add("untyped", LogicalType::ANY);
    });
    TableFunction function("defaults_probe", std::move(sig), DefaultsProbeScan,
                           DefaultsProbeBind);
    loader.AddFunction(std::move(function));
  }
  {
    auto sig = FunctionSignature()
                 .AddParameter("a", LogicalType::BIGINT, Value::INTEGER(42))
                 .AddParameter("any", LogicalType::ANY, Value::INTEGER(1))
                 .AddKeywordOnly("k", LogicalType::VARCHAR, Value::INTEGER(7));
    TableFunction function("defaults_cast_probe", std::move(sig),
                           DefaultsProbeScan, DefaultsProbeBind);
    loader.AddFunction(std::move(function));
  }
  {
    TypedKwargs options;
    options.Add("header", LogicalType::BOOLEAN)
      .Add("delim", LogicalType::VARCHAR)
      .Alias("sep")
      .Add("sample_size", LogicalType::BIGINT)
      .Add("columns", LogicalType::ANY);
    FunctionSignature sig;
    sig.AddParameter("path", LogicalType::VARCHAR);
    sig.AddTypedKwargs("options", std::move(options));
    sig.Verify();
    TableFunction function("options_probe", std::move(sig), DefaultsProbeScan,
                           OptionsProbeBind);
    loader.AddFunction(std::move(function));
  }
  {
    FunctionSignature sig;
    sig.AddParameter("path", LogicalType::VARCHAR);
    sig.AddKeywordOnly("k1", LogicalType::INTEGER, Value::INTEGER(1));
    sig.AddKeywordOnly("k2", LogicalType::INTEGER, Value::INTEGER(2));
    sig.AddTypedKwargs("options", TypedKwargs()
                                    .Add("o1", LogicalType::INTEGER)
                                    .Add("o2", LogicalType::INTEGER));
    TableFunction function("order_probe", std::move(sig), DefaultsProbeScan,
                           OptionsProbeBind);
    loader.AddFunction(std::move(function));
  }
  {
    FunctionSignature sig;
    sig.AddKwargs("rest", LogicalType::BIGINT);
    TableFunction function("kwargs_probe", std::move(sig), DefaultsProbeScan,
                           OptionsProbeBind);
    loader.AddFunction(std::move(function));
  }
}
SDB_TEST_FUNCTIONS kSignatureProbes{"signature probes",
                                    &RegisterSignatureProbes};
TEST(SignatureTest, TypedOptions) {
  Connection con;
  con.Query("SELECT * FROM options_probe('x')")->ThrowIfError();
  ASSERT_TRUE(options_probe.empty());
  con
    .Query(
      "SELECT * FROM options_probe('x', header := 'true', sep := '|', "
      "sample_size := 10)")
    ->ThrowIfError();
  EXPECT_EQ(options_probe.size(), 3);
  EXPECT_EQ(options_probe.at("header"), Value::BOOLEAN(true));
  EXPECT_EQ(options_probe.at("delim"), Value("|"));
  EXPECT_EQ(options_probe.at("sample_size"), Value::BIGINT(10));
  EXPECT_EQ(OptionNames(options_probe),
            (std::vector<Identifier>{"header", "delim", "sample_size"}));
  con.Query("SELECT * FROM options_probe('x', columns := {'a': 'INTEGER'})")
    ->ThrowIfError();
  EXPECT_EQ(options_probe.at("columns").type().id(), LogicalTypeId::STRUCT);
  con.Query("SELECT * FROM options_probe('x', header := NULL)")->ThrowIfError();
  ASSERT_TRUE(options_probe.at("header").IsNull());
  auto result = con.Query("SELECT * FROM options_probe('x', heder := true)");
  ASSERT_TRUE(result->HasError());
  ASSERT_TRUE(result->GetError().contains("Invalid named parameter \"heder\""));
  ASSERT_TRUE(result->GetError().contains("header"));
  result =
    con.Query("SELECT * FROM options_probe('x', sample_size := 1.5::DOUBLE)");
  result->ThrowIfError();
  EXPECT_EQ(options_probe.at("sample_size").type(), LogicalType::BIGINT);
  result =
    con.Query("SELECT * FROM options_probe('x', sample_size := '1' || '0')");
  result->ThrowIfError();
  EXPECT_EQ(options_probe.at("sample_size").type(), LogicalType::BIGINT);
  result =
    con.Query("SELECT * FROM options_probe('x', delim := ',', sep := '|')");
  ASSERT_TRUE(result->HasError());
  ASSERT_TRUE(result->GetError().contains("Duplicate named argument"));
}

TEST(SignatureTest, OptionOrder) {
  Connection con;
  con.Query("SELECT * FROM order_probe('x', o2 := 3, k2 := 5, o1 := 4)")
    ->ThrowIfError();
  EXPECT_EQ(OptionNames(options_probe),
            (std::vector<Identifier>{"k1", "k2", "o2", "o1"}));
  EXPECT_EQ(options_probe.at("k1"), Value::INTEGER(1));
  EXPECT_EQ(options_probe.at("k2"), Value::INTEGER(5));
  con.Query("SELECT * FROM order_probe('x', o1 := 4, K2 := 5)")->ThrowIfError();
  EXPECT_EQ(OptionNames(options_probe),
            (std::vector<Identifier>{"k1", "k2", "o1"}));
}

TEST(SignatureTest, ConflictingOptionNames) {
  FunctionSignature typed;
  typed.AddParameter("path", LogicalType::VARCHAR);
  typed.AddTypedKwargs("options",
                       TypedKwargs().Add("header", LogicalType::BOOLEAN));
  EXPECT_EQ(typed.GetKwargs()->GetName(), "options");
  typed.Verify();
  typed.AddTypedKwargs("more", TypedKwargs());
  Reject([&] { typed.Verify(); });
  FunctionSignature shadowed;
  shadowed.AddParameter("path", LogicalType::VARCHAR);
  shadowed.AddTypedKwargs(
    "options", TypedKwargs().Add("x", LogicalType::BOOLEAN).Alias("path"));
  Reject([&] { shadowed.Verify(); });
  EXPECT_NO_THROW(
    TypedKwargs().Add("a", LogicalType::BOOLEAN).Alias("A").Verify());
  Reject(
    [] { TypedKwargs().Add("a", LogicalType::BOOLEAN).Alias("a").Verify(); });
  auto left = TypedKwargs().Add("a", LogicalType::BOOLEAN);
  auto right = TypedKwargs().Add("b", LogicalType::BOOLEAN).Alias("a");
  Reject([&] { left.Merge(right).Verify(); });
}

TEST(SignatureTest, TypedKwargs) {
  Connection con;
  con.Query("SELECT * FROM kwargs_probe(x := 1, y := 2::TINYINT)")
    ->ThrowIfError();
  EXPECT_EQ(options_probe.at("x"), Value::BIGINT(1));
  EXPECT_EQ(options_probe.at("x").type(), LogicalType::BIGINT);
  EXPECT_EQ(options_probe.at("y").type(), LogicalType::BIGINT);
  ASSERT_TRUE(
    con.Query("SELECT * FROM kwargs_probe(x := 1.5::DOUBLE)")->HasError());
}

TEST(SignatureTest, IndistinguishableOverloads) {
  auto path = [](const LogicalType& type) {
    return FunctionSignature().AddParameter("path", type);
  };
  auto keywords = [](std::vector<const char*> names) {
    FunctionSignature result;
    for (auto name : names) {
      result.AddKeywordOnly(name, LogicalType::INTEGER);
    }
    return result;
  };
  auto args = [](const LogicalType& type) {
    return FunctionSignature().AddArgs("args", type);
  };
  ASSERT_TRUE(
    path(LogicalType::VARCHAR).IsSameOverload(path(LogicalType::VARCHAR)));
  EXPECT_FALSE(
    path(LogicalType::VARCHAR).IsSameOverload(path(LogicalType::BIGINT)));
  EXPECT_FALSE(
    args(LogicalType::INTEGER).IsSameOverload(args(LogicalType::VARCHAR)));
  EXPECT_FALSE(
    path(LogicalType::VARCHAR)
      .IsSameOverload(
        path(LogicalType::VARCHAR).AddArgs("args", LogicalType::ANY)));
  ASSERT_TRUE(path(LogicalType::VARCHAR)
                .IsSameOverload(FunctionSignature().AddParameter(
                  "file", LogicalType::VARCHAR)));
  ASSERT_TRUE(path(LogicalType::VARCHAR)
                .IsSameOverload(FunctionSignature().AddPositionalOnly(
                  "file", LogicalType::VARCHAR)));
  EXPECT_FALSE(keywords({"a"}).IsSameOverload(keywords({"b"})));
  EXPECT_FALSE(keywords({"a"}).IsSameOverload(keywords({"A"})));
  ASSERT_TRUE(keywords({"a", "b"}).IsSameOverload(keywords({"b", "a"})));
  auto with_default =
    FunctionSignature().AddParameter("path", LogicalType::VARCHAR, Value("x"));
  auto with_option = path(LogicalType::VARCHAR)
                       .WithTypedKwargs("options", [](TypedKwargs& options) {
                         options.Add("opt", LogicalType::INTEGER);
                       });
  auto with_other_option =
    path(LogicalType::VARCHAR)
      .WithTypedKwargs("options", [](TypedKwargs& options) {
        options.Add("other", LogicalType::VARCHAR);
      });
  ASSERT_TRUE(path(LogicalType::VARCHAR).IsSameOverload(with_default));
  ASSERT_TRUE(with_option.IsSameOverload(with_other_option));
  EXPECT_FALSE(path(LogicalType::VARCHAR)
                 .IsSameOverload(path(LogicalType::VARCHAR)
                                   .AddKeywordOnly("opt", LogicalType::INTEGER,
                                                   Value::INTEGER(1))));
  TableFunctionSet set("overloaded");
  set.AddFunction(TableFunction("overloaded", args(LogicalType::INTEGER),
                                DefaultsProbeScan, OptionsProbeBind));
  TableFunctionSet other_args("overloaded");
  other_args.AddFunction(TableFunction("overloaded", args(LogicalType::VARCHAR),
                                       DefaultsProbeScan, OptionsProbeBind));
  ASSERT_TRUE(set.Merge(other_args));
  EXPECT_EQ(set.Size(), 2);
  EXPECT_FALSE(set.Merge(other_args));
  EXPECT_EQ(set.Size(), 2);
}

TEST(SignatureTest, ErrorsAfterOverloadResolution) {
  Connection con;
  auto result = con.Query("FROM read_csv('x.csv', heder := true)");
  ASSERT_TRUE(result->HasError());
  ASSERT_TRUE(result->GetError().contains(
    "Invalid named parameter \"heder\" for function read_csv"));
  ASSERT_TRUE(result->GetError().contains("header"));
  EXPECT_FALSE(result->GetError().contains("Candidate functions"));
  result = con.Query("FROM read_csv('x.csv', header := ['a'])");
  ASSERT_TRUE(result->HasError());
  ASSERT_TRUE(
    result->GetError().contains("Could not cast value ['a'] to named parameter "
                                "\"header\" of type BOOLEAN"));
  EXPECT_FALSE(result->GetError().contains("No function matches"));
}

template<typename Definition, typename Function>
void CheckNoMatchError(Function function) {
  Definition info;
  info.functions.AddFunction(std::move(function));
  info.functions.no_match_error =
    [](optional_ptr<ClientContext>, const FunctionSet<Function>&,
       std::span<const LogicalType>,
       std::span<const std::pair<Identifier, LogicalType>>) {};
  const auto copy = info;
  EXPECT_EQ(copy.functions.no_match_error, info.functions.no_match_error);
  Definition merged;
  EXPECT_TRUE(merged.functions.Merge(copy.functions));
  EXPECT_EQ(merged.functions.no_match_error, info.functions.no_match_error);
}

TEST(SignatureTest, CopyAndMergeKeepNoMatchCallbacks) {
  CheckNoMatchError<sdb::catalog::ScalarFunctionDefinition>(ScalarFunction{
    "scalar_no_match", {LogicalType::INTEGER}, LogicalType::INTEGER, nullptr});
  CheckNoMatchError<sdb::catalog::TableFunctionDefinition>(
    TableFunction{"table_no_match", {LogicalType::INTEGER}, nullptr});
}

}  // namespace
}  // namespace duckdb
