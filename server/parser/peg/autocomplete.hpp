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

#pragma once

#include "server/parser/peg/compiled_grammar.hpp"

namespace duckdb {

//! Parameters for autocomplete suggestion generation.
struct AutoCompleteParameters {
  idx_t max_suggestion_count = 20;
  idx_t max_file_suggestion_count = 1;
  idx_t max_exact_suggestion_count = 100;
  bool suggestion_contains_files = false;
};

//! Abstract interface for providing catalog-aware autocomplete suggestions.
//! The PEG parser and keyword matcher work without this -- catalog suggestions
//! are additive (table names, column names, function names, etc.).
class AutoCompleteCatalogProvider {
 public:
  virtual ~AutoCompleteCatalogProvider() = default;

  virtual std::vector<AutoCompleteCandidate> SuggestCatalogName() = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestSchemaName() = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestTableName() = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestType() = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestColumnName() = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestFileName(
    std::string& prefix, idx_t& last_pos) = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestScalarFunctionName() = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestTableFunctionName() = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestPragmaName() = 0;
  virtual std::vector<AutoCompleteCandidate> SuggestSettingName() = 0;

  virtual const CompiledGrammar& GetCompiledGrammar() = 0;
};

//! Empty provider -- returns no catalog suggestions.
//! Keywords and SQL syntax completion still work via the PEG grammar.
class EmptyCatalogProvider : public AutoCompleteCatalogProvider {
 public:
  std::vector<AutoCompleteCandidate> SuggestCatalogName() override {
    return {};
  }
  std::vector<AutoCompleteCandidate> SuggestSchemaName() override { return {}; }
  std::vector<AutoCompleteCandidate> SuggestTableName() override { return {}; }
  std::vector<AutoCompleteCandidate> SuggestType() override { return {}; }
  std::vector<AutoCompleteCandidate> SuggestColumnName() override { return {}; }
  std::vector<AutoCompleteCandidate> SuggestFileName(std::string&,
                                                     idx_t&) override {
    return {};
  }
  std::vector<AutoCompleteCandidate> SuggestScalarFunctionName() override {
    return {};
  }
  std::vector<AutoCompleteCandidate> SuggestTableFunctionName() override {
    return {};
  }
  std::vector<AutoCompleteCandidate> SuggestPragmaName() override { return {}; }
  std::vector<AutoCompleteCandidate> SuggestSettingName() override {
    return {};
  }
  const CompiledGrammar& GetCompiledGrammar() override {
    return CompiledGrammar::Base();
  }
};

//! Get a human-readable string for a suggestion type.
std::string_view GetSuggestionType(SuggestionState type);

//! Generate autocomplete suggestions for the given SQL text.
//! Uses the PEG grammar for syntax and the provider for catalog awareness.
std::vector<AutoCompleteSuggestion> GenerateAutoCompleteSuggestions(
  AutoCompleteCatalogProvider& provider, const std::string& sql,
  AutoCompleteParameters& parameters);

}  // namespace duckdb
