/*
 DISCLAIMER

 Copyright 2025 SereneDB GmbH, Berlin, Germany

 Licensed under the Apache License, Version 2.0 (the "License");
 you may not use this file except in compliance with the License.
 You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.

 Copyright holder is SereneDB GmbH, Berlin, Germany
*/

%define api.pure full

%code requires {
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/filters/boolean.hpp"

#include "iresearch/utils/meta/down_cast.hpp"

#include <cstddef>
#include <string_view>

namespace irs { class Filter; }
namespace irs { struct ParserContext; }

#ifndef YY_TYPEDEF_YY_SCANNER_T
#define YY_TYPEDEF_YY_SCANNER_T
typedef void* yyscan_t;
#endif

namespace irs {

class Scanner {
 public:
    explicit Scanner(std::string_view input);
    ~Scanner();

    Scanner(const Scanner&) = delete;
    Scanner& operator=(const Scanner&) = delete;

    yyscan_t yyscanner = nullptr;

 private:
    void* _buffer = nullptr;
};

}

struct StringSpan {
    const char* data;
    size_t len;
    operator std::string_view() const { return {data, len}; }
};

struct GapSpan {
    uint32_t min;
    uint32_t max;
};
}

%{
#include "iresearch/search/parser/query_parser.hpp"

#pragma clang diagnostic ignored "-Wunused-but-set-variable"
%}

%code {
int yylex(YYSTYPE* yylval, yyscan_t yyscanner);
void yyerror(irs::ParserContext& ctx, yyscan_t yyscanner, const char *s);
}

%parse-param { irs::ParserContext& ctx }
%param { yyscan_t yyscanner }

%union {
    StringSpan sv;
    // A number is a count where one is asked for and a term everywhere else,
    // so it carries both what it means and what it said.
    struct { int value; bool fits; StringSpan text; } num;
    struct { bool has_value; float value; } fuzzy;
    // A float is a threshold where one is asked for and a term everywhere
    // else, the same way a number is.
    struct { float value; bool fits; StringSpan text; } flt;
    float fnum;
    struct { GapSpan value; bool fits; StringSpan text; } gap;
    irs::Filter* filter;
}

%token <sv> TERM REGEX PREFIX WILDCARD STAR
%token <num> NUMBER
%token <flt> FLOAT
%token <gap> GAP
%token AND OR NOT TO
%token LPAREN RPAREN LBRACKET RBRACKET LBRACE RBRACE
%token COLON CARET PLUS MINUS AT QUOTE LT LE GT GE EQ
%token <fuzzy> FUZZY
%token FN_NGRAM FN_PHRASE FN_WILDCARD FN_FUZZY
%token FN_OR FN_UNORDERED FN_ATLEAST FN_ORDERED FN_MAXGAPS FN_MAXWIDTH
%token <sv> FN_OTHER

%type <filter> term_expr boosted_expr modified_term base_term range_expr
%type <filter> group phrase
%type <filter> ngram_expr
%type <fnum> threshold
%type <sv> range_bound word

%left OR
%left AND
%right NOT
%right PLUS MINUS

%%

query:
    clause_list                     { ctx.EndClauseList(); }
    ;

clause_list:
    mod_clause                      { ctx.AddClause(irs::Conjunction::Or); }
    | clause_list mod_clause        { ctx.AddClause(irs::Conjunction::Or); }
    | clause_list AND mod_clause    { ctx.AddClause(irs::Conjunction::And); }
    | clause_list OR mod_clause     { ctx.AddClause(irs::Conjunction::Or); }
    ;

mod_clause:
    term_expr                       { ctx.last_mod = irs::Modifier::None; }
    | PLUS term_expr                { ctx.last_mod = irs::Modifier::Required; }
    | MINUS term_expr               { ctx.last_mod = irs::Modifier::Not; }
    | NOT term_expr                 { ctx.last_mod = irs::Modifier::Not; }
    ;

term_expr:
    boosted_expr                    { $$ = $1; }
    | STAR COLON STAR               { $$ = &ctx.AddAll(); }
    | field_prefix term_expr        { $$ = $2; }
    // What Lucene's flexible parser spells `field<5`: a range with one end
    // left open.
    | field_name LT range_bound     { $$ = &ctx.AddRange("*", $3, false, false); }
    | field_name LE range_bound     { $$ = &ctx.AddRange("*", $3, false, true); }
    | field_name GT range_bound     { $$ = &ctx.AddRange($3, "*", false, false); }
    | field_name GE range_bound     { $$ = &ctx.AddRange($3, "*", true, false); }
    ;

field_prefix:
    field_name COLON
    | field_name EQ
    ;

field_name:
    TERM                            {
                                      if (!ctx.CheckField($1)) {
                                        YYABORT;
                                      }
                                    }
    ;

boosted_expr:
    modified_term                   { $$ = $1; }
    | word                          { $$ = &ctx.AddTerm($1); }
    | word CARET threshold          { $$ = &ctx.AddTerm($1);
                                      $$->SetBoost($3); }
    | word CARET threshold FUZZY    { $$ = &ctx.AddFuzzy($1, $4.has_value,
                                                         $4.value);
                                      $$->SetBoost($3); }
    | modified_term CARET threshold { $1->SetBoost($3); $$ = $1; }
    | modified_term CARET threshold FUZZY
                                    { $1->SetBoost($3);
                                      $$ = &ctx.ApplyFuzzy($1, $4.has_value,
                                                           $4.value); }
    ;

modified_term:
    base_term                       { $$ = $1; }
    // A distance of two is what a bare `~` means, and a value of one or more
    // is that many edits where a value below one is Lucene's older
    // similarity -- `FuzzyDistance` tells them apart the way Lucene does.
    | word FUZZY                    { $$ = &ctx.AddFuzzy($1, $2.has_value,
                                                         $2.value); }
    | PREFIX FUZZY                  { $$ = &ctx.AddFuzzyPrefix(
                                        $1, $2.has_value, $2.value); }
    | phrase FUZZY                  { if ($2.has_value) {
                                        ctx.SetSlop($1, $2.value);
                                      }
                                      $$ = $1; }
    ;

base_term:
    phrase                          { $$ = $1; }
    | REGEX                         { $$ = &ctx.AddRegex($1); }
    | PREFIX                        { $$ = &ctx.AddPrefix($1); }
    | WILDCARD                      { $$ = &ctx.AddWildcard($1); }
    | range_expr                    { $$ = $1; }
    | ngram_expr                    { $$ = $1; }
    | group                         { $$ = $1; }
    | group AT NUMBER               { ctx.SetMinMatch($1, ctx.Checked($3)); $$ = $1; }
    | STAR                          { $$ = &ctx.AddFieldExists(); }
    ;

word:
    TERM                            { $$ = $1; }
    | NUMBER                        { $$ = $1.text; }
    | FLOAT                         { $$ = $1.text; }
    ;

group:
    LPAREN                          {
                                      $<filter>$ = ctx.current_root;
                                      ctx.current_root = &ctx.BeginGroup();
                                    }
        clause_list RPAREN          { $$ = &ctx.EndGroup($<filter>2); }
    ;

// A phrase is a list of parts, each of them the same thing a clause outside
// quotes may be, and a gap says how far apart two of them sit.
phrase:
    QUOTE                           { ctx.BeginPhrase(); }
        phrase_body QUOTE           { $$ = &ctx.EndPhrase(); }
    ;

phrase_body:
    phrase_part
    | phrase_body phrase_part
    | phrase_body GAP               { ctx.SetGap($2); }
        phrase_part
    ;

phrase_part:
    word                            { ctx.AddPhraseTerm($1); }
    | PREFIX                        { ctx.AddPhrasePrefix($1); }
    | WILDCARD                      { ctx.AddPhraseWildcard($1); }
    | word FUZZY                    { ctx.AddPhraseFuzzy(
                                        $1, $2.has_value, $2.value); }
    | PREFIX FUZZY                  { ctx.AddPhraseFuzzyPrefix(
                                        $1, $2.has_value, $2.value); }
    ;

// An n-gram similarity: how much of a sequence of terms a document has to
// carry. Lucene has no such filter, so this follows the shape its own
// extensions take -- a named function over a parenthesized argument list.
ngram_expr:
    FN_NGRAM LPAREN threshold       { ctx.BeginNGram($3); }
        ngram_terms RPAREN          { $$ = &ctx.EndNGram(); }
    | FN_PHRASE LPAREN              { ctx.BeginPhrase(); }
        phrase_body RPAREN          { $$ = &ctx.EndPhrase(); }
    | FN_WILDCARD LPAREN WILDCARD RPAREN  { $$ = &ctx.AddWildcard($3); }
    | FN_WILDCARD LPAREN PREFIX RPAREN    { $$ = &ctx.AddWildcard($3); }
    | FN_WILDCARD LPAREN word RPAREN      { $$ = &ctx.AddWildcard($3); }
    | FN_FUZZY LPAREN word RPAREN         { $$ = &ctx.AddFuzzy($3, false, 0.F); }
    | FN_FUZZY LPAREN word NUMBER RPAREN  { $$ = &ctx.AddFnFuzzy($3, ctx.Checked($4)); }
    // Which documents these hold is a question this engine can answer, even
    // though it has no intervals to compose: a set of terms, joined by how
    // many of them a document needs and in what order they must lie.
    | FN_OR LPAREN                  { ctx.BeginFn(); }
        fn_terms RPAREN             { $$ = &ctx.EndFnAny(); }
    | FN_UNORDERED LPAREN           { ctx.BeginFn(); }
        fn_terms RPAREN             { $$ = &ctx.EndFnAll(); }
    | FN_ATLEAST LPAREN NUMBER      { ctx.BeginFn(); }
        fn_terms RPAREN             { $$ = &ctx.EndFnAtLeast(ctx.Checked($3)); }
    | FN_ORDERED LPAREN             { ctx.BeginFn(); }
        fn_terms RPAREN             { $$ = &ctx.EndFnOrdered(); }
    // A bound on the gaps is a bound on the distance only where there is one
    // pair to measure; over more of them it bounds their total, which a
    // phrase cannot say.
    | FN_MAXGAPS LPAREN NUMBER FN_ORDERED LPAREN { ctx.BeginFn(); }
        fn_terms RPAREN RPAREN      { $$ = &ctx.EndFnMaxGaps(ctx.Checked($3)); }
    | FN_MAXWIDTH LPAREN NUMBER FN_ORDERED LPAREN { ctx.BeginFn(); }
        fn_terms RPAREN RPAREN      { $$ = &ctx.EndFnMaxWidth(ctx.Checked($3)); }
    | FN_OTHER LPAREN fn_args RPAREN  { ctx.Unsupported($1); $$ = nullptr; }
    ;

// What an interval function is applied to, read but not acted on: the
// argument list is consumed so the message names the function rather than
// whatever came after it.
// What an interval function is applied to. Lucene composes these freely;
// here a term is a source this engine can answer for, and anything else is
// read so that the refusal can say what it was rather than where it stopped.
fn_terms:
    fn_source
    | fn_terms fn_source
    ;

fn_source:
    word                            { ctx.AddFnTerm($1); }
    | PREFIX                        { ctx.AddFnOther("a prefix"); }
    | WILDCARD                      { ctx.AddFnOther("a wildcard"); }
    | REGEX                         { ctx.AddFnOther("a regular expression"); }
    | phrase                        { ctx.AddFnOther("a phrase"); }
    | ngram_expr                    { ctx.AddFnOther("a function"); }
    ;

fn_args:
    /* empty */
    | fn_args fn_source
    ;

threshold:
    NUMBER                          { $$ = static_cast<float>(ctx.Checked($1)); }
    | FLOAT                         { $$ = ctx.Checked($1); }
    ;

ngram_terms:
    word                            { ctx.AddNGram($1); }
    | ngram_terms word              { ctx.AddNGram($2); }
    ;

range_expr:
    LBRACKET range_bound TO range_bound RBRACKET
                                    { $$ = &ctx.AddRange($2, $4, true, true); }
    | LBRACE range_bound TO range_bound RBRACE
                                    { $$ = &ctx.AddRange($2, $4, false, false); }
    | LBRACKET range_bound TO range_bound RBRACE
                                    { $$ = &ctx.AddRange($2, $4, true, false); }
    | LBRACE range_bound TO range_bound RBRACKET
                                    { $$ = &ctx.AddRange($2, $4, false, true); }
    ;

range_bound:
    word                            { $$ = $1; }
    | STAR                          { $$ = $1; }
    ;

%%

void yyerror(irs::ParserContext& ctx, yyscan_t, const char *s) {
    ctx.error_message = s;
}

bool irs::ParseQuery(irs::ParserContext& ctx, std::string_view input) {
    irs::Scanner scanner{input};
    auto& root = *ctx.current_root;
    if (yyparse(ctx, scanner.yyscanner) != 0) {
        return false;
    }
    if (root.Empty()) {
        root.Add(std::make_unique<irs::Empty>(), irs::Occur::Must);
    }
    return true;
}
