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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <fast_float/fast_float.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/lookup.h"
#include "catalog/rights.h"
#include "catalog/session.h"
#include "catalog/view.h"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/autocomplete_catalog_provider.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/parser/peg/sql_formatter.hpp"
#include "iresearch/parser/peg/tokenizer/highlight_tokenizer.hpp"
#include "iresearch/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "iresearch/parser/peg/transformer/parse_result.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

using Candidates = std::vector<AutoCompleteCandidate>;

bool ReturnsTable(const catalog::Object& function) {
  if (function.header.kind == catalog::Kind::TableFunction) {
    return true;
  }
  const auto* routine = function.If<catalog::FunctionDefinition>();
  using Type = catalog::FunctionDefinition::Type;
  return routine &&
         (routine->returns_set || routine->type == Type::TableMacro ||
          routine->type == Type::Procedure);
}

void AddPrefix(Candidates& found, const std::string& name,
               SuggestionState state) {
  found.emplace_back(name, state).extra_char = '.';
}

class SessionCatalogProvider final : public AutoCompleteCatalogProvider {
 public:
  SessionCatalogProvider(ClientContext& context,
                         const catalog::RoleAccess& role)
    : _context{context}, _view{context.View()}, _observer{_view, role} {}

  Candidates SuggestCatalogName() final {
    Candidates found;
    const auto add = [&](std::string_view, const catalog::ObjectPtr& place) {
      if (_observer.Sees(*place)) {
        AddPrefix(found, place->header.name,
                  SuggestionState::SUGGEST_CATALOG_NAME);
      }
    };
    _view.Stored().ForEachIn(0, catalog::NameSet::Places, add);
    _view.Session().ForEachIn(0, catalog::NameSet::Places, add);
    return found;
  }

  Candidates SuggestSchemaName() final {
    Candidates found;
    ForEachSchema([&](const catalog::Object& schema) {
      AddPrefix(found, schema.header.name,
                SuggestionState::SUGGEST_SCHEMA_NAME);
    });
    return found;
  }

  Candidates SuggestTableName() final {
    Candidates found;
    ForEachObject(
      catalog::NameSet::Relations, [&](const catalog::Object& relation) {
        const auto kind = relation.header.kind;
        if (kind == catalog::Kind::Table || kind == catalog::Kind::View ||
            kind == catalog::Kind::SystemTable) {
          found.emplace_back(relation.header.name,
                             SuggestionState::SUGGEST_TABLE_NAME,
                             catalog::IsBuiltin(relation.header.oid) ? 0 : 1);
        }
      });
    AddFunctions(found, SuggestionState::SUGGEST_TABLE_NAME, true);
    return found;
  }

  Candidates SuggestType() final {
    Candidates found;
    ForEachObject(catalog::NameSet::Types, [&](const catalog::Object& type) {
      found.emplace_back(type.header.name, SuggestionState::SUGGEST_TYPE_NAME,
                         catalog::IsBuiltin(type.header.oid) ? 0 : 1,
                         CandidateType::KEYWORD);
    });
    return found;
  }

  Candidates SuggestColumnName() final {
    Candidates found;
    const auto add = [&](const auto& columns) {
      for (const auto& column : columns) {
        found.emplace_back(column.name, SuggestionState::SUGGEST_COLUMN_NAME,
                           3);
      }
    };
    ForEachObject(
      catalog::NameSet::Relations, [&](const catalog::Object& relation) {
        if (catalog::IsBuiltin(relation.header.oid)) {
          return;
        }
        if (const auto* table = relation.If<catalog::TableDefinition>()) {
          add(table->columns);
        } else if (const auto* view = relation.If<catalog::ViewDefinition>()) {
          add(view->columns);
        }
      });
    AddFunctions(found, SuggestionState::SUGGEST_COLUMN_NAME, false, 2);
    return found;
  }

  Candidates SuggestScalarFunctionName() final {
    Candidates found;
    AddFunctions(found, SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME, false);
    return found;
  }

  Candidates SuggestTableFunctionName() final {
    Candidates found;
    AddFunctions(found, SuggestionState::SUGGEST_TABLE_FUNCTION_NAME, true);
    return found;
  }

  Candidates SuggestPragmaName() final {
    Candidates found;
    ForEachObject(catalog::NameSet::Pragmas,
                  [&](const catalog::Object& pragma) {
                    found.emplace_back(pragma.header.name,
                                       SuggestionState::SUGGEST_PRAGMA_NAME);
                  });
    return found;
  }

  Candidates SuggestSettingName() final {
    const auto options = RuntimeConfig::GetOptions();
    const auto aliases = RuntimeConfig::GetAliases();
    Candidates found;
    found.reserve(options.size() + aliases.size());
    const auto add = [&](std::string_view name) {
      found.emplace_back(std::string{name},
                         SuggestionState::SUGGEST_SETTING_NAME, 0,
                         CandidateType::LITERAL);
    };
    for (const auto& option : options) {
      add(option.name);
    }
    for (const auto& alias : aliases) {
      add(alias.alias);
    }
    return found;
  }

  Candidates SuggestFileName(std::string& prefix, idx_t& last_pos) final {
    Candidates found;
    if (!Settings::Get<EnableExternalAccessSetting>(_context)) {
      return found;
    }
    auto& files = FileSystem::GetFileSystem(_context);
    const bool is_absolute = files.IsPathAbsolute(prefix);
    const auto separator = prefix.find_last_of("/\\");
    std::string directory;
    if (separator != std::string::npos) {
      directory = prefix.substr(0, separator);
      last_pos += separator + 1;
      prefix = prefix.substr(separator + 1);
    }
    directory = !directory.empty() ? files.ExpandPath(directory)
                : is_absolute      ? "/"
                                   : ".";
    files.ListFiles(directory, [&](const std::string& name, bool is_directory) {
      static constexpr std::string_view kRead[] = {
        ".parquet", ".csv", ".tsv", ".csv.gz", ".tsv.gz", ".tbl",
      };
      const bool is_read = absl::c_any_of(kRead, [&](std::string_view each) {
        return absl::EndsWith(name, each);
      });
      auto& candidate =
        found.emplace_back(name,
                           is_directory ? SuggestionState::SUGGEST_DIRECTORY
                                        : SuggestionState::SUGGEST_FILE_NAME,
                           is_read                                  ? 1
                           : is_directory && !name.starts_with('.') ? 2
                                                                    : 0,
                           CandidateType::LITERAL);
      candidate.extra_char =
        is_directory ? files.PathSeparator(name).front() : '\'';
    });
    return found;
  }

  const CompiledGrammar& GetCompiledGrammar() final {
    return CompiledGrammar::Base();
  }

 private:
  template<typename Each>
  void ForEachSchema(Each&& each) {
    const auto visit = [&](std::string_view, const catalog::ObjectPtr& schema) {
      if (_observer.Sees(*schema)) {
        each(*schema);
      }
    };
    _view.ForEachIn(0, catalog::NameSet::Schemas, visit);
    if (const auto place = _context.Session().Place()) {
      _view.ForEachIn(place, catalog::NameSet::Schemas, visit);
    }
    if (const auto temporary = _view.TemporarySchema()) {
      each(_view.Get(temporary));
    }
  }

  template<typename Each>
  void ForEachObject(catalog::NameSet set, Each&& each) {
    ForEachSchema([&](const catalog::Object& schema) {
      _view.ForEachIn(schema.header.oid, set,
                      [&](std::string_view, const catalog::ObjectPtr& object) {
                        if (_observer.Sees(*object)) {
                          each(*object);
                        }
                      });
    });
  }

  void AddFunctions(Candidates& found, SuggestionState state,
                    bool returns_table, int32_t bonus = 0) {
    ForEachObject(
      catalog::NameSet::Functions, [&](const catalog::Object& function) {
        const auto& name = function.header.name;
        if (ReturnsTable(function) != returns_table ||
            StringUtil::CharacterIsOperator(name.front()) ||
            (!found.empty() && found.back().candidate == name)) {
          return;
        }
        found.emplace_back(name, state,
                           catalog::IsBuiltin(function.header.oid) ? 0 : bonus);
      });
  }

  ClientContext& _context;
  const catalog::CatalogView& _view;
  catalog::Observer _observer;
};

struct StatementBindData final : TableFunctionData {
  std::string sql;
  AutoCompleteParameters parameters;
};

const std::string& SqlArgument(const TableFunctionBindInput& input) {
  const auto& sql = input.inputs.front();
  if (sql.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG(input.table_function.GetName().GetIdentifierName(),
                            " first parameter cannot be NULL"));
  }
  return StringValue::Get(sql);
}

std::unique_ptr<StatementBindData> BindStatement(
  ClientContext&, TableFunctionBindInput& input) {
  auto data = std::make_unique<StatementBindData>();
  data->sql = SqlArgument(input);
  return data;
}

std::unique_ptr<FunctionData> BindCompletion(ClientContext& context,
                                             TableFunctionBindInput& input) {
  auto data = BindStatement(context, input);
  const auto read = [&](std::string_view name, idx_t& limit) {
    const auto it = input.named_parameters.find(name);
    if (it == input.named_parameters.end()) {
      return;
    }
    if (it->second.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("sql_auto_complete ", name, " cannot be NULL"));
    }
    limit = UBigIntValue::Get(it->second);
  };
  auto& parameters = data->parameters;
  read("max_suggestion_count", parameters.max_suggestion_count);
  read("max_file_suggestion_count", parameters.max_file_suggestion_count);
  read("max_exact_suggestion_count", parameters.max_exact_suggestion_count);
  return data;
}

ListedRows<AutoCompleteSuggestion> ListSuggestions(
  ClientContext& context, TableFunctionInitInput& input) {
  const auto& data = input.bind_data->Cast<StatementBindData>();
  SessionCatalogProvider provider{context,
                                  catalog::RunRole(context, input.scope)};
  auto parameters = data.parameters;
  return GenerateAutoCompleteSuggestions(provider, data.sql, parameters);
}

constexpr std::tuple kSuggestionColumns{
  Col{"suggestion", &AutoCompleteSuggestion::text},
  Col{"suggestion_start",
      [](const auto& row) { return NumericCast<int32_t>(row.pos); }},
  Col{"suggestion_type", &AutoCompleteSuggestion::type},
  Col{"suggestion_score", &AutoCompleteSuggestion::score},
  Col{"extra_char",
      [](const auto& row) {
        return row.extra_char == '\0'
                 ? std::nullopt
                 : std::optional{std::string_view{&row.extra_char, 1}};
      }},
};

struct Recognized {
  Recognized(ClientContext& context, std::vector<MatcherToken>& tokens)
    : allocator{BufferAllocator::Get(context)},
      iterator{tokens},
      match{suggestions, allocator, max_token, MatchMode::RECOGNIZE_ONLY},
      state{iterator, match} {}

  std::vector<MatcherSuggestion> suggestions;
  ParseResultAllocator allocator;
  idx_t max_token = 0;
  TokenIterator iterator;
  MatchContext match;
  MatchState state;
};

ListedRows<MatcherToken> ListTokens(ClientContext& context,
                                    TableFunctionInitInput& input) {
  const auto& grammar = CompiledGrammar::Base();
  std::vector<MatcherToken> tokens;
  HighlightTokenizerBehavior behavior{
    input.bind_data->Cast<StatementBindData>().sql, tokens};
  grammar.GetTokenizer().TokenizeInput(behavior);
  Recognized recognized{context, tokens};
  recognized.match.annotate_tokens = true;
  grammar.ProgramMatcher().MatchParseResult(recognized.state);
  std::erase_if(tokens, [](const MatcherToken& token) {
    return token.type == TokenType::END_OF_INPUT ||
           token.type == TokenType::END_OF_INPUT_AUTOCOMPLETE;
  });
  return tokens;
}

constexpr std::tuple kTokenColumns{
  Col{"start",
      [](const auto& row) { return NumericCast<int32_t>(row.offset); }},
  Col{"token_type",
      [](const auto& row) { return TokenTypeToString(row.type); }},
  Col{"word", &MatcherToken::text},
};

std::unique_ptr<FunctionData> CheckStatement(ClientContext& context,
                                             TableFunctionBindInput& input) {
  const auto& sql = SqlArgument(input);
  const auto& grammar = CompiledGrammar::Base();
  std::vector<MatcherToken> tokens;
  std::vector<char> clean_sql;
  ParserTokenizerBehavior behavior{Parser::StripUnicodeSpaces(sql, clean_sql),
                                   tokens};
  grammar.GetTokenizer().TokenizeInput(behavior);
  Recognized recognized{context, tokens};
  const auto matched =
    grammar.ProgramMatcher().MatchParseResult(recognized.state);
  const auto& position = recognized.state.token_iterator;
  if (matched.IsSuccess() && position.Position() + 1 >= tokens.size()) {
    return nullptr;
  }
  std::string_view error_token = "<eof>";
  const auto current = position.Current();
  if (current && current->type != TokenType::END_OF_INPUT &&
      current->type != TokenType::END_OF_INPUT_AUTOCOMPLETE) {
    error_token = current->text;
  }
  idx_t index = 0;
  const auto listed = absl::StrJoin(
    tokens, "\n", [&](std::string* out, const MatcherToken& token) {
      absl::StrAppend(out, index < 10 ? " " : "", index, ":", token.text);
      ++index;
    });
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG("Failed to parse query \"", sql,
            "\" - did not consume all tokens (got to token ",
            position.Position(), " - ", error_token, ")\nTokens:\n", listed));
}

ListedRows<std::monostate> ListNothing(ClientContext&,
                                       TableFunctionInitInput&) {
  return std::vector<std::monostate>{};
}

constexpr std::tuple kCheckColumns{
  Col{"success", [](const auto&) { return true; }},
};

struct FormatSQLBindData final : FunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    auto copy = std::make_unique<FormatSQLBindData>();
    copy->config = config;
    return copy;
  }
  bool Equals(const FunctionData& other) const final {
    const auto& that = other.Cast<FormatSQLBindData>().config;
    return config.indent_size == that.indent_size &&
           config.inline_threshold == that.inline_threshold &&
           config.keyword_case == that.keyword_case;
  }

  FormatterConfig config;
};

FormatterConfig ParseFormatterConfig(const Identifier& function,
                                     const Value& options) {
  FormatterConfig config;
  if (options.IsNull()) {
    return config;
  }
  const auto refuse = [&](const auto&... text) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function.GetIdentifierName(), ": ", text...));
  };
  for (const auto& pair : MapValue::GetChildren(options)) {
    const auto& entry = StructValue::GetChildren(pair);
    const auto key = absl::AsciiStrToLower(entry[0].ToString());
    const auto value = entry[1].ToString();
    const auto size = [&] {
      constexpr fast_float::parse_options kFormat{
        fast_float::chars_format::allow_leading_plus |
        fast_float::chars_format::skip_white_space};
      idx_t parsed = 0;
      if (fast_float::from_chars_advanced(
            value.data(), value.data() + value.size(), parsed, kFormat)
            .ec != std::errc{}) {
        refuse(key, " must be a non-negative integer; got '", value, "'");
      }
      return parsed;
    };
    if (key == "indent_size") {
      config.indent_size = size();
    } else if (key == "inline_threshold") {
      config.inline_threshold = size();
    } else if (key != "keyword_case") {
      refuse("unknown config key '", key, "'");
    } else if (const auto keyword_case = magic_enum::enum_cast<KeywordCase>(
                 value, magic_enum::case_insensitive)) {
      config.keyword_case = *keyword_case;
    } else {
      refuse("keyword_case must be 'upper', 'lower', or 'preserve'; got '",
             value, "'");
    }
  }
  return config;
}

std::unique_ptr<FunctionData> BindFormatSQL(BindScalarFunctionInput& input) {
  auto data = std::make_unique<FormatSQLBindData>();
  if (input.GetArguments().size() >= 2) {
    data->config = ParseFormatterConfig(input.GetBoundFunction().GetName(),
                                        input.GetConstant(1));
  }
  return data;
}

void FormatStatements(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& config = state.expr.Cast<BoundFunctionExpression>()
                         .BindInfo()
                         ->Cast<FormatSQLBindData>()
                         .config;
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [&](string_t sql) {
      return heap.AddString(FormatSQL(sql.GetString(), config));
    });
}

FunctionSignature StatementSignature() {
  FunctionSignature signature;
  signature.AddPositionalOnly("sql", LogicalType::VARCHAR);
  return signature;
}

}  // namespace

void RegisterAutocomplete(BuiltinFunctions& loader) {
  auto completion =
    ListingFunction<kSuggestionColumns, ListSuggestions, BindCompletion>(
      "sql_auto_complete", StatementSignature());
  completion.GetSignature().WithTypedKwargs("options", [](TypedKwargs& kwargs) {
    kwargs.Add("max_suggestion_count", LogicalType::UBIGINT)
      .Add("max_file_suggestion_count", LogicalType::UBIGINT)
      .Add("max_exact_suggestion_count", LogicalType::UBIGINT);
  });
  loader.AddFunction(std::move(completion));
  loader.AddFunction(ListingFunction<kTokenColumns, ListTokens, BindStatement>(
    "sql_tokenize", StatementSignature()));
  loader.AddFunction(
    ListingFunction<kCheckColumns, ListNothing, CheckStatement>(
      "check_peg_parser", StatementSignature()));

  ScalarFunctionSet format{"sdb_format_sql"};
  for (const bool has_config : {false, true}) {
    ScalarFunction function{
      {}, LogicalType::VARCHAR, FormatStatements, BindFormatSQL};
    auto& signature = function.GetSignature();
    signature.AddParameter("sql", LogicalType::VARCHAR);
    if (has_config) {
      signature.AddParameter(
        "config", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
    }
    format.AddFunction(std::move(function));
  }
  loader.AddFunction(std::move(format));
}

}  // namespace duckdb
