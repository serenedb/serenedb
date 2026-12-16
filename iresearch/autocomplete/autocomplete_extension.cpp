#include "iresearch/duckdb.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parser/peg/sql_formatter.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/parser/peg/autocomplete_catalog_provider.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/parser/peg/tokenizer/tokenizer.hpp"
#include "iresearch/catalog/catalog_entry/pragma_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/parser/peg/tokenizer/highlight_tokenizer.hpp"
#include "iresearch/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/main/builtin_extensions.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <fast_float/fast_float.h>

namespace duckdb {
struct AutoCompleteSuggestion;

struct SQLTokenizeFunctionData : public TableFunctionData {
	explicit SQLTokenizeFunctionData(std::vector<MatcherToken> tokens_p) : tokens(std::move(tokens_p)) {
	}

	std::vector<MatcherToken> tokens;
};

struct SQLTokenizeData : public GlobalTableFunctionState {
	SQLTokenizeData() : offset(0) {
	}

	idx_t offset;
};

struct SQLAutoCompleteFunctionData : public TableFunctionData {
	explicit SQLAutoCompleteFunctionData(std::vector<AutoCompleteSuggestion> suggestions_p)
	    : suggestions(std::move(suggestions_p)) {
	}

	std::vector<AutoCompleteSuggestion> suggestions;
};

struct SQLAutoCompleteData : public GlobalTableFunctionState {
	SQLAutoCompleteData() : offset(0) {
	}

	idx_t offset;
};

// AutoCompleteParameters is now in autocomplete_catalog_provider.hpp

// The following functions have been moved to autocomplete_core.cpp:
// - GetSuggestionType (now non-static, declared in autocomplete_catalog_provider.hpp)
// - PreferCaseMatching
// - ComputeSuggestions

static std::vector<std::shared_ptr<AttachedDatabase>> GetAllCatalogs(ClientContext &context, const RoleAccess &role) {
	std::vector<std::shared_ptr<AttachedDatabase>> result;

	auto &database_manager = DatabaseManager::Get(context);
	auto databases = database_manager.GetDatabases(context);
	for (auto &database : databases) {
		if (CatalogEntryRetriever(context, role).Shows(*database)) {
			result.push_back(database);
		}
	}
	return result;
}

static std::vector<std::reference_wrapper<CatalogEntry>> GetAllTables(ClientContext &context, const RoleAccess &role,
                                                    bool for_table_names) {
	std::vector<std::reference_wrapper<CatalogEntry>> result;
	// scan all the schemas for tables and collect them and collect them
	// for column names we avoid adding internal entries, because it pollutes the auto-complete too much
	// for table names this is generally fine, however
	auto schemas = Catalog::GetAllSchemas(CatalogEntryRetriever(context, role));
	for (auto &schema_ref : schemas) {
		auto &schema = schema_ref.get();
		Catalog::ScanListedEntries(CatalogEntryRetriever(context, role), schema, CatalogType::TABLE_ENTRY,
		                           [&](CatalogEntry &entry) {
			                           if (!entry.internal || for_table_names) {
				                           result.push_back(entry);
			                           }
		                           });
	};
	if (for_table_names) {
		for (auto &schema_ref : schemas) {
			auto &schema = schema_ref.get();
			Catalog::ScanListedEntries(CatalogEntryRetriever(context, role), schema, CatalogType::TABLE_FUNCTION_ENTRY,
			                           [&](CatalogEntry &entry) { result.push_back(entry); });
		};
	} else {
		for (auto &schema_ref : schemas) {
			auto &schema = schema_ref.get();
			Catalog::ScanListedEntries(CatalogEntryRetriever(context, role), schema, CatalogType::SCALAR_FUNCTION_ENTRY,
			                           [&](CatalogEntry &entry) { result.push_back(entry); });
		};
	}
	return result;
}

static std::vector<std::reference_wrapper<CatalogEntry>> GetAllTypes(ClientContext &context, const RoleAccess &role) {
	std::vector<std::reference_wrapper<CatalogEntry>> result;
	// scan all the schemas for types and collect them
	auto schemas = Catalog::GetAllSchemas(CatalogEntryRetriever(context, role));
	for (auto &schema_ref : schemas) {
		auto &schema = schema_ref.get();
		Catalog::ScanListedEntries(CatalogEntryRetriever(context, role), schema, CatalogType::TYPE_ENTRY,
		                           [&](CatalogEntry &entry) { result.push_back(entry); });
	};
	return result;
}

static std::vector<AutoCompleteCandidate> SuggestCatalogName(ClientContext &context, const RoleAccess &role) {
	std::vector<AutoCompleteCandidate> suggestions;
	auto all_entries = GetAllCatalogs(context, role);
	for (auto &entry_ref : all_entries) {
		auto &entry = *entry_ref;
		AutoCompleteCandidate candidate(entry.name.GetIdentifierName(), SuggestionState::SUGGEST_CATALOG_NAME, 0);
		candidate.extra_char = '.';
		suggestions.push_back(std::move(candidate));
	}
	return suggestions;
}

static std::vector<AutoCompleteCandidate> SuggestSchemaName(ClientContext &context, const RoleAccess &role) {
	std::vector<AutoCompleteCandidate> suggestions;
	auto all_entries = Catalog::GetAllSchemas(CatalogEntryRetriever(context, role));
	for (auto &entry_ref : all_entries) {
		auto &entry = entry_ref.get();
		AutoCompleteCandidate candidate(entry.name.GetIdentifierName(), SuggestionState::SUGGEST_SCHEMA_NAME, 0);
		candidate.extra_char = '.';
		suggestions.push_back(std::move(candidate));
	}
	return suggestions;
}

static std::vector<AutoCompleteCandidate> SuggestTableName(ClientContext &context, const RoleAccess &role) {
	std::vector<AutoCompleteCandidate> suggestions;
	auto all_entries = GetAllTables(context, role, true);
	for (auto &entry_ref : all_entries) {
		auto &entry = entry_ref.get();
		// prioritize user-defined entries (views & tables)
		int32_t bonus = (entry.internal || entry.type == CatalogType::TABLE_FUNCTION_ENTRY) ? 0 : 1;
		suggestions.emplace_back(entry.name.GetIdentifierName(), SuggestionState::SUGGEST_TABLE_NAME, bonus);
	}
	return suggestions;
}

static std::vector<AutoCompleteCandidate> SuggestType(ClientContext &context, const RoleAccess &role) {
	std::vector<AutoCompleteCandidate> suggestions;
	auto all_entries = GetAllTypes(context, role);
	for (auto &entry_ref : all_entries) {
		auto &entry = entry_ref.get();
		// prioritize user-defined types
		int32_t bonus = (entry.internal) ? 0 : 1;
		suggestions.emplace_back(entry.name.GetIdentifierName(), SuggestionState::SUGGEST_TYPE_NAME, bonus,
		                         CandidateType::KEYWORD);
	}
	return suggestions;
}
static std::vector<AutoCompleteCandidate> SuggestColumnName(ClientContext &context, const RoleAccess &role) {
	std::vector<AutoCompleteCandidate> suggestions;
	auto all_entries = GetAllTables(context, role, false);
	for (auto &entry_ref : all_entries) {
		auto &entry = entry_ref.get();
		if (entry.type == CatalogType::TABLE_ENTRY) {
			auto &table = entry.Cast<TableCatalogEntry>();
			int32_t bonus = entry.internal ? 0 : 3;
			for (auto &col : table.GetColumns().Logical()) {
				suggestions.emplace_back(col.GetName(), SuggestionState::SUGGEST_COLUMN_NAME, bonus);
			}
		} else if (entry.type == CatalogType::VIEW_ENTRY) {
			auto &view = entry.Cast<ViewCatalogEntry>();
			int32_t bonus = entry.internal ? 0 : 3;
			auto column_info = view.GetColumnInfo();
			if (column_info) {
				// view has names
				for (idx_t n = 0; n < column_info->names.size(); n++) {
					auto name = n < view.aliases.size() ? view.aliases[n] : column_info->names[n];
					suggestions.emplace_back(name, SuggestionState::SUGGEST_COLUMN_NAME, bonus);
				}
			} else {
				// add only aliases
				for (auto &col : view.aliases) {
					suggestions.emplace_back(col, SuggestionState::SUGGEST_COLUMN_NAME, bonus);
				}
			}
		} else {
			if (StringUtil::CharacterIsOperator(entry.name.GetIdentifierName()[0])) {
				continue;
			}
			int32_t bonus = entry.internal ? 0 : 2;
			suggestions.emplace_back(entry.name.GetIdentifierName(), SuggestionState::SUGGEST_COLUMN_NAME, bonus);
		};
	}
	return suggestions;
}

static bool KnownExtension(const std::string &fname) {
	std::vector<std::string> known_extensions {".parquet", ".csv", ".tsv", ".csv.gz", ".tsv.gz", ".tbl"};
	for (auto &ext : known_extensions) {
		if (absl::EndsWith(fname, ext)) {
			return true;
		}
	}
	return false;
}

static std::vector<AutoCompleteCandidate> SuggestPragmaName(ClientContext &context, const RoleAccess &role) {
	std::vector<AutoCompleteCandidate> suggestions;
	auto all_pragmas = Catalog::GetAllEntries(CatalogEntryRetriever(context, role), CatalogType::PRAGMA_FUNCTION_ENTRY);
	for (const auto &pragma : all_pragmas) {
		AutoCompleteCandidate candidate(pragma.get().name.GetIdentifierName(), SuggestionState::SUGGEST_PRAGMA_NAME, 0);
		suggestions.push_back(std::move(candidate));
	}
	return suggestions;
}

static std::vector<AutoCompleteCandidate> SuggestSettingName(ClientContext &context) {
	auto &db_config = DBConfig::GetConfig(context);
	const auto &options = db_config.GetOptions();
	std::vector<AutoCompleteCandidate> suggestions;
	for (const auto &option : options) {
		AutoCompleteCandidate candidate(option.name, SuggestionState::SUGGEST_SETTING_NAME, 0);
		suggestions.push_back(std::move(candidate));
	}
	const auto &option_aliases = db_config.GetAliases();
	for (const auto &option_alias : option_aliases) {
		AutoCompleteCandidate candidate(option_alias.alias, SuggestionState::SUGGEST_SETTING_NAME, 0);
		suggestions.push_back(std::move(candidate));
	}
	for (auto &entry : db_config.GetExtensionSettings()) {
		AutoCompleteCandidate candidate(entry.first, SuggestionState::SUGGEST_SETTING_NAME, 0);
		suggestions.push_back(std::move(candidate));
	}
	return suggestions;
}

static std::vector<AutoCompleteCandidate> SuggestScalarFunctionName(ClientContext &context, const RoleAccess &role) {
	std::vector<AutoCompleteCandidate> suggestions;
	auto scalar_functions =
	    Catalog::GetAllEntries(CatalogEntryRetriever(context, role), CatalogType::SCALAR_FUNCTION_ENTRY);
	for (const auto &scalar_function : scalar_functions) {
		AutoCompleteCandidate candidate(scalar_function.get().name.GetIdentifierName(),
		                                SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME, 0);
		suggestions.push_back(std::move(candidate));
	}

	return suggestions;
}

static std::vector<AutoCompleteCandidate> SuggestTableFunctionName(ClientContext &context, const RoleAccess &role) {
	std::vector<AutoCompleteCandidate> suggestions;
	auto table_functions =
	    Catalog::GetAllEntries(CatalogEntryRetriever(context, role), CatalogType::TABLE_FUNCTION_ENTRY);
	for (const auto &table_function : table_functions) {
		AutoCompleteCandidate candidate(table_function.get().name.GetIdentifierName(),
		                                SuggestionState::SUGGEST_TABLE_FUNCTION_NAME, 0);
		suggestions.push_back(std::move(candidate));
	}

	return suggestions;
}

static std::vector<AutoCompleteCandidate> SuggestFileName(ClientContext &context, std::string &prefix, idx_t &last_pos) {
	std::vector<AutoCompleteCandidate> result;
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		// if enable_external_access is disabled we don't search the file system
		return result;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	std::string search_dir;
	auto is_path_absolute = fs.IsPathAbsolute(prefix);
	last_pos += prefix.size();
	for (idx_t i = prefix.size(); i > 0; i--, last_pos--) {
		if (prefix[i - 1] == '/' || prefix[i - 1] == '\\') {
			search_dir = prefix.substr(0, i - 1);
			prefix = prefix.substr(i);
			break;
		}
	}
	if (search_dir.empty()) {
		search_dir = is_path_absolute ? "/" : ".";
	} else {
		search_dir = fs.ExpandPath(search_dir);
	}
	fs.ListFiles(search_dir, [&](const std::string &fname, bool is_dir) {
		std::string suggestion;
		char extra_char;
		if (is_dir) {
			extra_char = fs.PathSeparator(fname)[0];
		} else {
			extra_char = '\'';
		}
		int score = 0;
		if (is_dir && fname[0] != '.') {
			score = 2;
		}
		if (KnownExtension(fname)) {
			score = 1;
		}
		auto state = is_dir ? SuggestionState::SUGGEST_DIRECTORY : SuggestionState::SUGGEST_FILE_NAME;
		result.emplace_back(fname, state, score);
		result.back().extra_char = extra_char;
		result.back().candidate_type = CandidateType::LITERAL;
	});
	return result;
}

// The following functions have been moved to autocomplete_core.cpp:
// - UnicodeSpace struct
// - ReplaceUnicodeSpaces
// - IsValidDollarQuotedStringTagFirstChar
// - IsValidDollarQuotedStringTagSubsequentChar
// - StripUnicodeSpaces
// - AutoCompleteTokenizer class
// - GenerateAutoCompleteSuggestions

// Forward declaration for StripUnicodeSpaces (defined in autocomplete_core.cpp)
bool StripUnicodeSpaces(const std::string &query_str, std::string &new_query);

// ClientContext-based provider — wraps existing Suggest* functions for in-process use.
class ClientContextCatalogProvider : public AutoCompleteCatalogProvider {
public:
	ClientContextCatalogProvider(ClientContext &context, const RoleAccess &role) : context(context), role(role) {
	}
	std::vector<AutoCompleteCandidate> SuggestCatalogName() override {
		return ::duckdb::SuggestCatalogName(context, role);
	}
	std::vector<AutoCompleteCandidate> SuggestSchemaName() override {
		return ::duckdb::SuggestSchemaName(context, role);
	}
	std::vector<AutoCompleteCandidate> SuggestTableName() override {
		return ::duckdb::SuggestTableName(context, role);
	}
	std::vector<AutoCompleteCandidate> SuggestType() override {
		return ::duckdb::SuggestType(context, role);
	}
	std::vector<AutoCompleteCandidate> SuggestColumnName() override {
		return ::duckdb::SuggestColumnName(context, role);
	}
	std::vector<AutoCompleteCandidate> SuggestFileName(std::string &prefix, idx_t &last_pos) override {
		return ::duckdb::SuggestFileName(context, prefix, last_pos);
	}
	std::vector<AutoCompleteCandidate> SuggestScalarFunctionName() override {
		return ::duckdb::SuggestScalarFunctionName(context, role);
	}
	std::vector<AutoCompleteCandidate> SuggestTableFunctionName() override {
		return ::duckdb::SuggestTableFunctionName(context, role);
	}
	std::vector<AutoCompleteCandidate> SuggestPragmaName() override {
		return ::duckdb::SuggestPragmaName(context, role);
	}
	std::vector<AutoCompleteCandidate> SuggestSettingName() override {
		return ::duckdb::SuggestSettingName(context);
	}
	const CompiledGrammar &GetCompiledGrammar() override {
		return CompiledGrammar::Get(context);
	}

private:
	ClientContext &context;
	const RoleAccess &role;
};

static std::unique_ptr<SQLAutoCompleteFunctionData> GenerateSuggestions(ClientContext &context,
                                                                           const RoleAccess &role, const std::string &sql,
                                                                           AutoCompleteParameters &parameters) {
	ClientContextCatalogProvider provider(context, role);
	auto result = GenerateAutoCompleteSuggestions(provider, sql, parameters);
	return std::make_unique<SQLAutoCompleteFunctionData>(std::move(result));
}

static std::unique_ptr<FunctionData> SQLAutoCompleteBind(ClientContext &context, TableFunctionBindInput &input,
                                                            std::vector<LogicalType> &return_types,
                                                            std::vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("sql_auto_complete first parameter cannot be NULL"));
	}
	AutoCompleteParameters parameters;
	for (auto &param : input.named_parameters) {
		if (param.second.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
			                ERR_MSG("sql_auto_complete ", SQLQuotedIdentifier::ToString(param.first), " cannot be NULL"));
		}
		if (param.first == "max_suggestion_count") {
			parameters.max_suggestion_count = UBigIntValue::Get(param.second);
		} else if (param.first == "max_file_suggestion_count") {
			parameters.max_file_suggestion_count = UBigIntValue::Get(param.second);
		} else if (param.first == "max_exact_suggestion_count") {
			parameters.max_exact_suggestion_count = UBigIntValue::Get(param.second);
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported parameter for SQL auto complete"));
		}
	}

	names.emplace_back("suggestion");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("suggestion_start");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("suggestion_type");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("suggestion_score");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("extra_char");
	return_types.emplace_back(LogicalType::VARCHAR);

	return GenerateSuggestions(context, Role(context, input.BoundRole()), StringValue::Get(input.inputs[0]),
	                           parameters);
}

std::unique_ptr<GlobalTableFunctionState> SQLAutoCompleteInit(ClientContext &context, TableFunctionInitInput &input) {
	return std::make_unique<SQLAutoCompleteData>();
}

void SQLAutoCompleteFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<SQLAutoCompleteFunctionData>();
	auto &data = data_p.global_state->Cast<SQLAutoCompleteData>();
	if (data.offset >= bind_data.suggestions.size()) {
		// finished returning values
		return;
	}
	// start returning values
	// either fill up the chunk or return all the remaining columns
	idx_t count = 0;

	// suggestion, VARCHAR
	auto &suggestion = output.data[0];
	// suggestion_start, INTEGER
	auto &suggestion_start = output.data[1];
	// suggestion_type, VARCHAR
	auto &suggestion_type = output.data[2];
	// suggestion_score, VARCHAR
	auto &suggestion_score = output.data[3];
	// extra_char, VARCHAR
	auto &extra_char = output.data[4];

	while (data.offset < bind_data.suggestions.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = bind_data.suggestions[data.offset++];

		suggestion.Append(Value(entry.text));
		suggestion_start.Append(Value::INTEGER(NumericCast<int32_t>(entry.pos)));
		suggestion_type.Append(Value(entry.type));
		suggestion_score.Append(Value::UBIGINT(entry.score));
		extra_char.Append(entry.extra_char == '\0' ? Value() : Value(std::string_view(&entry.extra_char, 1)));
		count++;
	}
}

static std::unique_ptr<SQLTokenizeFunctionData> GenerateTokens(ClientContext &context, const std::string &sql) {
	auto &compiled_grammar = CompiledGrammar::Get(context);
	std::vector<MatcherToken> tokens;
	HighlightTokenizerBehavior behavior(sql, tokens);
	compiled_grammar.GetTokenizer().TokenizeInput(behavior);

	// use the parser to annotate any tokens
	std::vector<MatcherSuggestion> suggestions;
	ParseResultAllocator parse_allocator;
	idx_t max_token_index = 0;
	TokenIterator token_iterator(tokens);
	auto identifier_case_mode = Settings::Get<PreserveIdentifierCaseSetting>(context);
	MatchContext match_context(suggestions, parse_allocator, max_token_index, MatchMode::RECOGNIZE_ONLY,
	                           identifier_case_mode);
	match_context.annotate_tokens = true;
	MatchState state(token_iterator, match_context);

	compiled_grammar.ProgramMatcher().MatchParseResult(state);

	return std::make_unique<SQLTokenizeFunctionData>(std::move(tokens));
}

std::unique_ptr<GlobalTableFunctionState> SQLTokenizeInit(ClientContext &context, TableFunctionInitInput &input) {
	return std::make_unique<SQLTokenizeData>();
}

static std::unique_ptr<FunctionData> SQLTokenizeBind(ClientContext &context, TableFunctionBindInput &input,
                                                std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("sql_auto_complete first parameter cannot be NULL"));
	}

	names.emplace_back("start");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("token_type");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("word");
	return_types.emplace_back(LogicalType::VARCHAR);

	return GenerateTokens(context, StringValue::Get(input.inputs[0]));
}

void SQLTokenizeFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<SQLTokenizeFunctionData>();
	auto &data = data_p.global_state->Cast<SQLTokenizeData>();
	if (data.offset >= bind_data.tokens.size()) {
		// finished returning values
		return;
	}

	// start returning values
	// either fill up the chunk or return all the remaining columns
	idx_t count = 0;

	// offset, INTEGER
	auto &offset_col = output.data[0];
	// token_type, VARCHAR
	auto &token_type = output.data[1];
	// word, VARCHAR
	auto &word = output.data[2];

	while (data.offset < bind_data.tokens.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = bind_data.tokens[data.offset++];
		if (entry.type == TokenType::END_OF_INPUT || entry.type == TokenType::END_OF_INPUT_AUTOCOMPLETE) {
			continue;
		}

		offset_col.Append(Value::INTEGER(NumericCast<int32_t>(entry.offset)));
		token_type.Append(Value(TokenTypeToString(entry.type)));
		word.Append(Value(entry.text));
		count++;
	}
}

static std::unique_ptr<FunctionData> CheckPEGParserBind(ClientContext &context, TableFunctionBindInput &input,
                                                           std::vector<LogicalType> &return_types,
                                                           std::vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("sql_auto_complete first parameter cannot be NULL"));
	}
	names.emplace_back("success");
	return_types.emplace_back(LogicalType::BOOLEAN);

	const auto sql = StringValue::Get(input.inputs[0]);

	std::vector<MatcherToken> root_tokens;
	std::vector<char> clean_sql;
	ParserTokenizerBehavior behavior(Parser::StripUnicodeSpaces(sql, clean_sql), root_tokens);
	auto &compiled_grammar = CompiledGrammar::Get(context);
	if (!compiled_grammar.GetTokenizer().TokenizeInput(behavior)) {
		return nullptr;
	}

	if (root_tokens.empty()) {
		return nullptr;
	}

	std::vector<MatcherSuggestion> suggestions;
	ParseResultAllocator parse_allocator;
	idx_t max_token_index = 0;
	TokenIterator token_iterator(root_tokens);
	auto identifier_case_mode = Settings::Get<PreserveIdentifierCaseSetting>(context);
	MatchContext match_context(suggestions, parse_allocator, max_token_index, MatchMode::RECOGNIZE_ONLY,
	                           identifier_case_mode);
	MatchState state(token_iterator, match_context);

	auto match_result = compiled_grammar.ProgramMatcher().MatchParseResult(state);
	// `+ 1` accounts for the EOI sentinel — the matcher walk may report success without
	// consuming it.
	if (!match_result.IsSuccess() || state.token_iterator.Position() + 1 < root_tokens.size()) {
		std::string_view error_token = "<eof>";
		auto current = state.token_iterator.Current();
		if (current && current->type != TokenType::END_OF_INPUT &&
		    current->type != TokenType::END_OF_INPUT_AUTOCOMPLETE) {
			error_token = current->text;
		}
		idx_t token_idx = 0;
		const auto token_list = absl::StrJoin(root_tokens, "\n", [&](std::string *out, const MatcherToken &token) {
			absl::StrAppend(out, token_idx < 10 ? " " : "", token_idx, ":", token.text);
			token_idx++;
		});
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Failed to parse query \"", sql, "\" - did not consume all tokens (got to token ",
		                        state.token_iterator.Position(), " - ", error_token, ")\nTokens:\n", token_list));
	}
	return nullptr;
}

void CheckPEGParserFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
}

struct FormatSQLBindData : public FunctionData {
	FormatterConfig config;

	std::unique_ptr<FunctionData> Copy() const override {
		auto result = std::make_unique<FormatSQLBindData>();
		result->config = config;
		return std::move(result);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<FormatSQLBindData>();
		return config.indent_size == other.config.indent_size &&
		       config.inline_threshold == other.config.inline_threshold &&
		       config.keyword_case == other.config.keyword_case;
	}
};

//! Parse the MAP(VARCHAR, VARCHAR) config argument and populate FormatterConfig.
//! Recognised keys: "indent_size", "inline_threshold", "keyword_case".
static FormatterConfig ParseFormatterConfig(const std::string &function_name, const Value &map_val) {
	FormatterConfig config;
	if (map_val.IsNull()) {
		return config;
	}
	for (const auto &pair : MapValue::GetChildren(map_val)) {
		const auto &kv = StructValue::GetChildren(pair);
		const auto key = absl::AsciiStrToLower(kv[0].ToString());
		const auto val_str = kv[1].ToString();
		const auto parse_size = [&]() {
			constexpr fast_float::parse_options kStoullSyntax {fast_float::chars_format::allow_leading_plus |
			                                                   fast_float::chars_format::skip_white_space};
			idx_t size = 0;
			const auto parsed =
			    fast_float::from_chars_advanced(val_str.data(), val_str.data() + val_str.size(), size, kStoullSyntax);
			if (parsed.ec != std::errc {}) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG(function_name, ": ", key, " must be a non-negative integer; got '", val_str, "'"));
			}
			return size;
		};
		if (key == "indent_size") {
			config.indent_size = parse_size();
		} else if (key == "inline_threshold") {
			config.inline_threshold = parse_size();
		} else if (key == "keyword_case") {
			const std::string kc = absl::AsciiStrToLower(val_str);
			if (kc == "upper") {
				config.keyword_case = KeywordCase::UPPER;
			} else if (kc == "lower") {
				config.keyword_case = KeywordCase::LOWER;
			} else if (kc == "preserve") {
				config.keyword_case = KeywordCase::PRESERVE;
			} else {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG(function_name, ": keyword_case must be 'upper', 'lower', or 'preserve'; got '",
				                        val_str, "'"));
			}
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG(function_name, ": unknown config key '", key, "'"));
		}
	}
	return config;
}

static std::unique_ptr<FunctionData> FormatSQLBind(BindScalarFunctionInput &input) {
	auto &arguments = input.GetArguments();

	auto bind_data = std::make_unique<FormatSQLBindData>();
	if (arguments.size() >= 2) {
		bind_data->config =
		    ParseFormatterConfig(input.GetBoundFunction().GetName().GetIdentifierName(), input.GetConstant(1));
	}
	return std::move(bind_data);
}

static void FormatSQLExecute(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &info = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<FormatSQLBindData>();
	auto &heap = StringVector::GetStringHeap(result);
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, [&](string_t input) {
		return heap.AddString(FormatSQL(input.GetString(), info.config));
	});
}

void RegisterAutocompleteExtension(ExtensionLoader &loader) {
	TableFunction auto_complete_fun("sql_auto_complete",
	                                FunctionSignature().AddPositionalOnly("sql", LogicalType::VARCHAR),
	                                SQLAutoCompleteFunction, SQLAutoCompleteBind, SQLAutoCompleteInit);
	auto_complete_fun.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("max_suggestion_count", LogicalType::UBIGINT)
		    .Add("max_file_suggestion_count", LogicalType::UBIGINT)
		    .Add("max_exact_suggestion_count", LogicalType::UBIGINT);
	});
	loader.RegisterFunction(auto_complete_fun);

	TableFunction check_peg_parser_fun("check_peg_parser",
	                                   FunctionSignature().AddPositionalOnly("sql", LogicalType::VARCHAR),
	                                   CheckPEGParserFunction, CheckPEGParserBind, nullptr);
	loader.RegisterFunction(check_peg_parser_fun);

	TableFunction tokenize_fun("sql_tokenize", FunctionSignature().AddPositionalOnly("sql", LogicalType::VARCHAR),
	                           SQLTokenizeFunction, SQLTokenizeBind, SQLTokenizeInit);

	loader.RegisterFunction(tokenize_fun);

	const auto map_config_type = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	ScalarFunctionSet format_sql_set(Identifier(config.SystemObjectName("format_sql")));
	// duckdb_format_sql(sql)
	ScalarFunction format_sql_unary({}, LogicalType::VARCHAR, FormatSQLExecute, FormatSQLBind);
	format_sql_unary.GetSignature().AddParameter("sql", LogicalType::VARCHAR);
	format_sql_set.AddFunction(format_sql_unary);
	// duckdb_format_sql(sql, config => MAP {'indent_size':'4', 'inline_threshold':'60'})
	ScalarFunction format_sql_binary({}, LogicalType::VARCHAR, FormatSQLExecute, FormatSQLBind);
	format_sql_binary.GetSignature().AddParameter("sql", LogicalType::VARCHAR).AddParameter("config", map_config_type);
	format_sql_set.AddFunction(format_sql_binary);
	loader.RegisterFunction(format_sql_set);
}

} // namespace duckdb
