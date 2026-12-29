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

#include "server/remote/postgres/hstore.hpp"

#include <absl/strings/match.h>

#include <string_view>

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

struct HstorePair {
  std::string key;
  std::unique_ptr<std::string> value;
};

namespace {

bool IsSpace(const char c) {
  const auto u = static_cast<unsigned char>(c);
  return std::isspace(u);
}

void SkipWhitespace(std::string_view input, size_t& pos) {
  while (pos < input.size() && IsSpace(input[pos])) {
    ++pos;
  }
}

std::unique_ptr<std::string> ReadToken(std::string_view input, size_t& pos,
                                       bool is_key) {
  SkipWhitespace(input, pos);
  if (pos >= input.size()) {
    return nullptr;
  }

  std::string result;

  // quoted
  if (input[pos] == '"') {
    ++pos;  // skip opening quote
    while (pos < input.size()) {
      char c = input[pos];
      ++pos;
      if (c == '"') {
        return std::make_unique<std::string>(std::move(result));
      }
      if (c == '\\') {
        if (pos >= input.size()) {
          break;
        }
        result += input[pos];
        ++pos;
      } else {
        result += c;
      }
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("syntax error in hstore: unexpected end of string"));
  }

  // unquoted
  auto terminator = is_key ? '=' : ',';
  while (pos < input.size()) {
    char c = input[pos];
    if (std::isspace(static_cast<unsigned char>(c)) || c == terminator) {
      break;
    }
    if (c == '\\') {
      ++pos;
      if (pos >= input.size()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("syntax error in hstore: unexpected end of string"));
      }
      result += input[pos];
    } else {
      result += c;
    }
    ++pos;
  }

  if (is_key && result.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("syntax error in hstore, near \"",
                            input.substr(pos, 1), "\" at position ", pos));
  }
  if (!is_key && absl::EqualsIgnoreCase(result, "NULL")) {
    return nullptr;
  }
  return std::make_unique<std::string>(std::move(result));
}

void ExpectArrow(std::string_view input, size_t& pos) {
  SkipWhitespace(input, pos);
  if (pos + 1 >= input.size() || input[pos] != '=' || input[pos + 1] != '>') {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("syntax error in hstore, near \"",
                            pos < input.size() ? input.substr(pos, 1) : "?",
                            "\" at position ", pos));
  }
  pos += 2;
}

std::vector<HstorePair> ParseHstore(std::string_view input) {
  std::vector<HstorePair> pairs;
  size_t pos = 0;

  SkipWhitespace(input, pos);
  while (pos < input.size()) {
    auto key = ReadToken(input, pos, /* is_key = */ true);
    D_ASSERT(key);
    ExpectArrow(input, pos);
    auto value = ReadToken(input, pos, /* is_key = */ false);
    pairs.push_back({std::move(*key), std::move(value)});

    // Expect comma or end
    SkipWhitespace(input, pos);
    if (pos >= input.size()) {
      break;
    }
    if (input[pos] != ',') {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("syntax error in hstore, near \"",
                              input.substr(pos, 1), "\" at position ", pos));
    }
    ++pos;
    SkipWhitespace(input, pos);
  }

  return pairs;
}

void PostgresHstoreGetFun(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  auto& hstore_vector = args.data[0];
  auto& key_vector = args.data[1];

  BinaryExecutor::Execute<string_t, string_t, string_t>(
    hstore_vector, key_vector, result, args.size(),
    [&](string_t hstore, string_t key) -> std::optional<string_t> {
      auto pairs = ParseHstore(hstore.AsView());

      for (auto it = pairs.rbegin(); it != pairs.rend(); ++it) {
        if (it->key == key.AsView()) {
          if (!it->value) {
            return std::nullopt;
          }
          return StringVector::AddString(result, *it->value);
        }
      }
      return std::nullopt;
    });
}

void PostgresHstoreToJsonFun(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  auto& hstore_vector = args.data[0];

  JSONStringWriter json(JSONWriteFlags::ALLOW_INVALID_UNICODE);
  UnaryExecutor::Execute<string_t, string_t>(
    hstore_vector, result, args.size(), [&](string_t hstore) -> string_t {
      json.Clear();
      json.Raw("{");
      bool first = true;
      for (const auto& pair : ParseHstore(hstore.AsView())) {
        if (!first) {
          json.Raw(", ");
        }
        first = false;
        json.String(pair.key);
        json.Raw(": ");
        if (pair.value) {
          json.String(*pair.value);
        } else {
          json.Null();
        }
      }
      json.Raw("}");
      return StringVector::AddString(result, json.View());
    });
}

}  // anonymous namespace

void RegisterHstoreFunctions(BuiltinFunctions& loader) {
  auto hstore_get = ScalarFunction("postgres_hstore_get",
                                   {LogicalType::VARCHAR, LogicalType::VARCHAR},
                                   LogicalType::VARCHAR, PostgresHstoreGetFun);
  hstore_get.SetFallible();
  loader.AddFunction(hstore_get);

  auto hstore_to_json =
    ScalarFunction("postgres_hstore_to_json", {LogicalType::VARCHAR},
                   LogicalType::JSON(), PostgresHstoreToJsonFun);
  hstore_to_json.SetFallible();
  loader.AddFunction(hstore_to_json);
}

}  // namespace duckdb
