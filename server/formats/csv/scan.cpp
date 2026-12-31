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

#include "server/formats/csv/scan.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <simdutf.h>

#include <bit>
#include <utility>

#include "absl/cleanup/cleanup.h"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/bignum.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/type_map.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/csv/fields.hpp"
#include "server/formats/values/input_error.hpp"
#include "server/formats/values/parsers.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {
namespace {

constexpr idx_t PROBE_BYTES = 1 << 6;
constexpr idx_t QUOTED_RANGE_MAX = 1 << 21;
constexpr idx_t HEAD_READ_BYTES = 1 << 16;

template<typename VISIT>
idx_t ReadHead(const RowSource& rows, bool accumulate, VISIT&& visit) {
  std::string head;
  idx_t used = 0;
  idx_t offset = 0;
  while (true) {
    const idx_t kept = accumulate ? used : 0;
    if (head.size() < kept + HEAD_READ_BYTES) {
      head.resize_and_overwrite(kept + HEAD_READ_BYTES,
                                [](char*, size_t size) { return size; });
    }
    const idx_t got = rows.Read(&head[kept], HEAD_READ_BYTES, offset);
    used = kept + got;
    const bool last = got == 0 || (got < HEAD_READ_BYTES && !rows.Live());
    const bool done =
      visit(std::string_view(head.data(), used), accumulate ? 0 : offset, last);
    offset += got;
    if (done || last) {
      return offset;
    }
  }
}

inline bool LeanUnquote(const char* data, char quote, idx_t open_end,
                        bool spaced, idx_t& begin, idx_t& end) {
  const bool unterminated = end == open_end;
  idx_t open = begin;
  if (spaced && end - open > 1 && data[open] == ' ' &&
      data[open + 1] == quote) {
    open++;
  }
  if (end <= open || data[open] != quote) {
    return false;
  }
  idx_t close = end;
  while (spaced && close > open + 1 && data[close - 1] == ' ') {
    close--;
  }
  begin = open + 1;
  end = !unterminated && close > begin && data[close - 1] == quote
          ? close - 1
          : std::max(close, begin);
  return true;
}

enum class LeanField : uint8_t {
  VALUE,
  SKIPPED,
  EMPTY,
  RETRY,
  NULL_VALUE,
  ESCAPED,
};

struct LeanFields {
  explicit LeanFields(const LeanSource& source)
    : source(source),
      begins(source.begins),
      begin_stride(source.begin_stride),
      begin_bias(source.begin_bias),
      ends(source.ends),
      stride(source.stride),
      data(source.data),
      shift(source.shift),
      quote(source.quote),
      quotes(source.quotes),
      flag_test(source.quotes || source.padded || source.unquoted_escape ||
                    source.retry_flagged
                  ? ROW_FIELD_FLAG
                  : 0),
      nulls(*source.nulls),
      defaults(source.defaults),
      selected(source.selected) {}

  [[gnu::always_inline]] LeanField Locate(idx_t row, const char*& value,
                                          idx_t& size, bool& quoted) const {
    if (selected && !(*selected)[row]) {
      return LeanField::SKIPPED;
    }
    const uint32_t end_bits = ends[row * stride];
    idx_t begin =
      (begins[row * begin_stride] & ROW_FIELD_MASK) + begin_bias + shift;
    idx_t end = (end_bits & ROW_FIELD_MASK) + shift;
    quoted = false;
    if (end_bits & flag_test) {
      if (begin > end) {
        return LeanField::EMPTY;
      }
      if (source.copy_text) {
        value = data + begin;
        size = end - begin;
        if (CsvNullMatcher::AnyOf(nulls.unquoted, value, size)) {
          return LeanField::NULL_VALUE;
        }
        return IsDefault(value, size) ? LeanField::RETRY : LeanField::ESCAPED;
      }
      if (source.retry_flagged) {
        if (!source.copy_quoted || end - begin < 2 || end == source.open_end ||
            data[begin] != quote || data[end - 1] != quote ||
            memchr(data + begin + 1, quote, end - begin - 2)) {
          return LeanField::RETRY;
        }
        quoted = true;
        value = data + begin + 1;
        size = end - begin - 2;
        return LeanField::VALUE;
      }
      quoted = quotes && LeanUnquote(data, quote, source.open_end,
                                     source.spaced, begin, end);
      if (!quoted && source.unquoted_escape &&
          memchr(data + begin, source.unquoted_escape, end - begin)) {
        return LeanField::RETRY;
      }
    }
    value = data + begin;
    size = end - begin;
    if (nulls.Match(value, size, quoted)) {
      return LeanField::NULL_VALUE;
    }
    return IsDefault(value, size) ? LeanField::RETRY : LeanField::VALUE;
  }

  [[gnu::always_inline]] bool IsDefault(const char* value, idx_t size) const {
    return defaults && defaults->IsDefault(std::string_view(value, size));
  }

  const LeanSource& source;
  const uint32_t* const begins;
  const idx_t begin_stride;
  const idx_t begin_bias;
  const uint32_t* const ends;
  const idx_t stride;
  const char* const data;
  const idx_t shift;
  const char quote;
  const bool quotes;
  const uint32_t flag_test;
  const CsvNullMatcher& nulls;
  const CopyFieldRules* const defaults;
  const std::vector<bool>* const selected;
};

template<typename T, typename PARSE>
void LeanValues(const LeanSource& source, idx_t count, bool force_not_null,
                Vector& vector, PARSE parse, std::vector<idx_t>& retry) {
  T* const out = FlatVector::GetDataMutable<T>(vector);
  const LeanFields fields(source);
  const bool doubled = source.doubled;
  const idx_t first = source.first;
  const sel_t* const rows = source.rows;
  for (idx_t i = first; i < first + count; i++) {
    const idx_t row = rows ? rows[i] : i;
    const char* value;
    idx_t size;
    bool quoted;
    switch (fields.Locate(row, value, size, quoted)) {
      case LeanField::VALUE:
        if ((quoted && doubled && memchr(value, source.escape_probe, size)) ||
            !parse(value, size, out[i])) {
          retry.push_back(i);
          FlatVector::SetNull(vector, i, true);
        }
        break;
      case LeanField::NULL_VALUE:
        if (force_not_null) {
          retry.push_back(i);
        }
        FlatVector::SetNull(vector, i, true);
        break;
      case LeanField::RETRY:
      case LeanField::ESCAPED:
        retry.push_back(i);
        FlatVector::SetNull(vector, i, true);
        break;
      case LeanField::SKIPPED:
      case LeanField::EMPTY:
        FlatVector::SetNull(vector, i, true);
        break;
    }
  }
}

template<typename T, typename PARSE>
bool LeanParses(const LeanSource& source, idx_t count, PARSE parse) {
  D_ASSERT(!source.rows);
  const LeanFields fields(source);
  for (idx_t row = source.first; row < source.first + count; row++) {
    const char* value;
    idx_t size;
    bool quoted;
    switch (fields.Locate(row, value, size, quoted)) {
      case LeanField::VALUE:
        if ((quoted && source.doubled &&
             memchr(value, source.escape_probe, size)) ||
            !TakesValue<T>(parse, value, size)) {
          return false;
        }
        break;
      case LeanField::RETRY:
      case LeanField::ESCAPED:
        return false;
      case LeanField::NULL_VALUE:
      case LeanField::SKIPPED:
      case LeanField::EMPTY:
        break;
    }
  }
  return true;
}

template<typename T, typename REFUSE>
class FormatBatch {
 public:
  FormatBatch(FormatParser<T> parse, T* out, REFUSE refuse)
    : parse(parse), out(out), refuse(std::move(refuse)) {}

  bool Add(const char* value, idx_t size, T& target) {
    if (!plan || size != plan->layout.size) {
      const auto* const other =
        count == 0 ? parse.format.Plans().ForText(size) : nullptr;
      if (!other) {
        return parse(value, size, target);
      }
      plan = other;
    }
    values[count] = value;
    rows[count++] = UnsafeNumericCast<uint32_t>(&target - out);
    if (count == ROWS) {
      Finish();
    }
    return true;
  }

  void Finish() {
    if (count == 0) {
      return;
    }
    reader.Read(*plan, std::span(values).first(count));
    const bool dense = rows[count - 1] - rows[0] == count - 1;
    T* const into = dense ? out + rows[0] : parsed.data();
    if constexpr (std::is_same_v<T, date_t>) {
      reader.Store(&into->days);
    } else {
      reader.Store(&into->value);
    }
    for (idx_t i = 0; !dense && i < count; i++) {
      out[rows[i]] = parsed[i];
    }
    for (idx_t at = 0; at < count; at += reader.kMaskRows) {
      for (auto rest = reader.Irregular()[at / reader.kMaskRows]; rest != 0;
           rest &= rest - 1) {
        const idx_t i = at + std::countr_zero(rest);
        if (!parse(values[i], plan->layout.size, out[rows[i]])) {
          refuse(rows[i]);
        }
      }
    }
    count = 0;
  }

 private:
  static constexpr idx_t ROWS = irs::civil::kMaxRows;

  const FormatParser<T> parse;
  T* const out;
  const REFUSE refuse;
  const irs::civil::ReadPlan* plan = nullptr;
  idx_t count = 0;
  std::array<const char*, ROWS> values;
  std::array<uint32_t, ROWS> rows;
  std::array<T, ROWS> parsed;
  irs::civil::RowReader reader;
};

template<typename T>
void LeanValues(const LeanSource& source, idx_t count, bool force_not_null,
                Vector& vector, FormatParser<T> parse,
                std::vector<idx_t>& retry) {
  FormatBatch batch(parse, FlatVector::GetDataMutable<T>(vector),
                    [&](idx_t row) {
                      retry.push_back(row);
                      FlatVector::SetNull(vector, row, true);
                    });
  LeanValues<T>(
    source, count, force_not_null, vector,
    [&](const char* value, idx_t size, T& target) {
      return batch.Add(value, size, target);
    },
    retry);
  batch.Finish();
}

template<typename T, typename PARSE>
bool LeanParses(const LeanSource& source, idx_t count, PARSE parse, T least) {
  if constexpr (std::is_same_v<PARSE, FormatParser<T>>) {
    std::array<T, irs::civil::kMaxRows> read;
    idx_t taken = 0;
    bool passes = true;
    FormatBatch batch(parse, read.data(), [&](idx_t) { passes = false; });
    const auto finish = [&] {
      batch.Finish();
      for (idx_t i = 0; i < taken; i++) {
        passes &= read[i] >= least;
      }
      taken = 0;
      return passes;
    };
    return LeanParses<T>(source, count,
                         [&](const char* value, idx_t size, T&) {
                           return batch.Add(value, size, read[taken++]) &&
                                  (taken < read.size() || finish());
                         }) &&
           finish();
  } else {
    return LeanParses<T>(source, count,
                         [&](const char* value, idx_t size, T& out) {
                           return parse(value, size, out) && out >= least;
                         });
  }
}

void LeanRawPredicates(const LeanSource& source, idx_t count,
                       std::span<const RawPredicate> predicates,
                       const RawContains* contains,
                       std::vector<bool>& selected) {
  D_ASSERT(count <= STANDARD_VECTOR_SIZE);
  const LeanFields fields(source);
  uint32_t starts[STANDARD_VECTOR_SIZE];
  uint32_t ends[STANDARD_VECTOR_SIZE];
  uint32_t rows[STANDARD_VECTOR_SIZE];
  idx_t gathered = 0;
  for (idx_t row = 0; row < count; row++) {
    if (!selected[row]) {
      continue;
    }
    const char* value = nullptr;
    idx_t size = 0;
    bool quoted = false;
    switch (fields.Locate(row, value, size, quoted)) {
      case LeanField::SKIPPED:
      case LeanField::RETRY:
      case LeanField::ESCAPED:
        continue;
      case LeanField::EMPTY:
        selected[row] = RawPasses(predicates, nullptr, 0, true);
        continue;
      case LeanField::NULL_VALUE:
        selected[row] = RawPasses(predicates, value, size, true);
        continue;
      case LeanField::VALUE:
        break;
    }
    if (quoted && source.doubled && memchr(value, source.escape_probe, size)) {
      continue;
    }
    if (contains) {
      const auto begin = UnsafeNumericCast<uint32_t>(value - source.data);
      starts[gathered] = begin;
      ends[gathered] = begin + UnsafeNumericCast<uint32_t>(size);
      rows[gathered++] = UnsafeNumericCast<uint32_t>(row);
      selected[row] = false;
      continue;
    }
    selected[row] = RawPasses(predicates, value, size, false);
  }
  if (gathered > 0) {
    uint32_t matches[STANDARD_VECTOR_SIZE];
    const auto matched =
      contains->Find(source.data, starts, ends, gathered, matches);
    for (idx_t i = 0; i < matched; i++) {
      selected[rows[matches[i]]] = true;
    }
  }
}

bool LeanUnescapeText(const LeanSource& source, const char* value, idx_t size,
                      Vector& vector, string_t& out) {
  if (value + size > source.valid_end &&
      !simdutf::validate_utf8_text(value, size)) {
    return false;
  }
  auto target = StringVector::EmptyString(vector, size);
  bool escaped_high_or_nul;
  std::string_view text;
  try {
    text = UnescapePostgresText(std::string_view(value, size),
                                target.GetDataWriteable(), escaped_high_or_nul);
  } catch (const irs::SqlError&) {
    return false;
  }
  if (escaped_high_or_nul &&
      !simdutf::validate_utf8_text(text.data(), text.size())) {
    return false;
  }
  out = string_t(text.data(), UnsafeNumericCast<uint32_t>(text.size()));
  return true;
}

void LeanStrings(const LeanSource& source, idx_t count,
                 const CsvScanColumn& column, bool validate,
                 const CsvGrammar& grammar, Vector& vector,
                 std::vector<idx_t>& retry) {
  string_t* const out = FlatVector::GetDataMutable<string_t>(vector);
  const LeanFields fields(source);
  const char* const limit = source.limit;
  const idx_t first = source.first;
  const sel_t* const rows = source.rows;
  for (idx_t i = first; i < first + count; i++) {
    const idx_t row = rows ? rows[i] : i;
    const char* value;
    idx_t size;
    bool quoted;
    switch (fields.Locate(row, value, size, quoted)) {
      case LeanField::VALUE:
        break;
      case LeanField::SKIPPED:
        FlatVector::SetNull(vector, i, true);
        continue;
      case LeanField::EMPTY:
        if (source.pad_empty) {
          out[i] = string_t();
        } else {
          FlatVector::SetNull(vector, i, true);
        }
        continue;
      case LeanField::RETRY:
        retry.push_back(i);
        out[i] = string_t();
        continue;
      case LeanField::NULL_VALUE:
        if (column.force_not_null) {
          out[i] = string_t();
        } else {
          FlatVector::SetNull(vector, i, true);
        }
        continue;
      case LeanField::ESCAPED:
        if (!LeanUnescapeText(source, value, size, vector, out[i])) {
          retry.push_back(i);
          out[i] = string_t();
        }
        continue;
    }
    if (validate && value + size > source.valid_end &&
        !(source.reject_nul ? simdutf::validate_utf8_text(value, size)
                            : irs::utf8_utils::IsValid(
                                value, UnsafeNumericCast<uint32_t>(size)))) {
      retry.push_back(i);
      out[i] = string_t();
      continue;
    }
    if (quoted && source.doubled && memchr(value, source.escape_probe, size)) {
      out[i] = CsvRemoveEscape(value, size, grammar.escape, grammar.quote,
                               grammar.strict_mode, vector);
      continue;
    }
    MakeString(value, size, limit, out[i]);
  }
}

std::string CastMessage(const char* value, idx_t size, std::string_view type) {
  std::string message =
    CastStringExceptionText(std::string_view(value, size), type);
  CsvSanitize(message);
  return message;
}

}  // namespace

bool CsvDecodesDirectly(const LogicalType& type) {
  return type.id() == LogicalTypeId::BIGNUM ||
         type.id() == LogicalTypeId::VARCHAR ||
         ParsesTextDirectly(type, '\0', false);
}

string_t CsvRemoveEscape(const char* value, idx_t size, char escape, char quote,
                         bool strict_mode, Vector& vector) {
  const std::string_view field(value, size);
  auto result = StringVector::EmptyString(vector, size);
  char* out = result.GetDataWriteable();
  const auto rewrite = [&](char*& cursor, idx_t at) -> idx_t {
    if (field[at] != escape) {
      return at + 1;
    }
    if (at + 1 < size) {
      *cursor++ = field[at + 1];
      return at + 2;
    }
    return at + 1;
  };
  const char* end =
    strict_mode ? RewriteSpecials(out, field, MatchAny(escape, quote), rewrite)
                : RewriteSpecials(out, field, MatchAny(escape), rewrite);
  return string_t(out, UnsafeNumericCast<uint32_t>(end - out));
}

void CsvSanitize(std::string& text) {
  text.resize(irs::utf8_utils::MakeValid(text.data(), text.size()));
}

static CsvScanSource FileSource(CSVFileScan& file) {
  CsvScanSource source;
  source.state_machine = file.state_machine;
  source.buffer_manager = file.buffer_manager;
  source.error_handler = file.error_handler;
  source.projection.assign(file.projection_ids.begin(),
                           file.projection_ids.end());
  source.types = file.file_types;
  source.names = file.GetNames();
  source.path = file.GetFileName();
  source.file_row_number = file.file_row_number_idx;
  source.bytes_read = &file.bytes_read;
  source.placeholder = file.column_ids.empty();
  return source;
}

static CsvScanSource FileSource(CSVFileScan& file,
                                optional_ptr<TableFilterSet> filters) {
  auto source = FileSource(file);
  source.filters = filters;
  return source;
}

CsvScanGlobal::CsvScanGlobal(ClientContext& context_p, CSVFileScan& file,
                             optional_ptr<TableFilterSet> filters_p)
  : CsvScanGlobal(context_p, file.options, FileSource(file, filters_p)) {}

CsvScanGlobal::CsvScanGlobal(ClientContext& context_p,
                             const CSVReaderOptions& options_p,
                             CsvScanSource source_p)
  : context(context_p), options(options_p), source(std::move(source_p)) {
  auto& state_machine = *source.state_machine;
  grammar =
    CsvGrammar::For(state_machine.dialect_options.state_machine_options);
  copy = source.sniffing ? nullptr : options.copy.get();
  rules = {
    .text = options.escape_sequences,
    .has_default = options.has_default,
    .quote = grammar.quote,
    .escape = grammar.escape,
    .default_str = options.default_str,
  };
  postgres_fields = options.PostgresRows();
  copy_end_marker = rules.text && !(copy && copy->end_marker_stripped);
  copy_tail_fails = copy_end_marker && !source.sniffing &&
                    TaskScheduler::QueryThreads(context) > 1;

  date_format =
    options.dialect_options.date_format.at(LogicalTypeId::DATE).GetValue();
  const auto& timestamps =
    options.dialect_options.date_format.at(LogicalTypeId::TIMESTAMP);
  timestamp_format = timestamps.GetValue();
  if (timestamps.IsSetByUser()) {
    stated_timestamp_format = timestamp_format;
  }
  decimal_separator = options.decimal_separator[0];
  const auto has_format = [&](const LogicalType& type) {
    if (type.id() == LogicalTypeId::DATE) {
      return !date_format.Empty();
    }
    if (type.IsTimestamp()) {
      return !TimestampFormat(type).Empty();
    }
    return type.IsNumeric() &&
           (options.thousands_separator != '\0' || decimal_separator != '.');
  };
  const auto listed = [](const std::vector<bool>& flags, idx_t column) {
    return column < flags.size() && flags[column];
  };

  for (idx_t i = 0; i < source.projection.size(); i++) {
    CsvScanColumn column;
    column.file_column = source.projection[i].first;
    column.output_column = source.projection[i].second;
    column.type =
      source.types[i].IsDomain() ? source.types[i] : source.types[i].Base();
    const bool rendered =
      options.rendering == ValueRendering::POSTGRES && !source.sniffing &&
      column.type.id() != LogicalTypeId::VARCHAR && !has_format(column.type);
    auto parse_type =
      column.type.IsNamed() || rendered ? LogicalType::VARCHAR : column.type;
    if (CsvDecodesDirectly(parse_type)) {
      column.parse_type = parse_type;
      column.validate_utf8 = true;
    } else {
      column.parse_type = LogicalType::VARCHAR;
      column.validate_utf8 = rendered ||
                             column.type.id() == LogicalTypeId::VARCHAR ||
                             column.type.IsNested();
    }
    const bool not_null = listed(options.force_not_null, column.file_column);
    column.force_not_null = not_null && !options.copy;
    column.nulls =
      CsvNullMatcher(options.null_str,
                     options.allow_quoted_nulls ||
                       listed(options.force_null, column.file_column),
                     !(not_null && options.copy));
    columns.push_back(std::move(column));
  }
  filtered.assign(columns.size(), false);
  if (source.filters) {
    for (auto& entry : *source.filters) {
      CsvScanFilter filter{entry.GetIndex(), entry.Filter()};
      for (idx_t i = 0; i < columns.size(); i++) {
        if (columns[i].output_column == filter.output_column) {
          filtered[i] = true;
          filter.column = i;
        }
      }
      auto& expression_filter =
        ExpressionFilter::GetExpressionFilter(entry.Filter(), "read_csv");
      if (filter.column != DConstants::INVALID_INDEX &&
          expression_filter.column_indexes.empty() &&
          !columns[filter.column].force_not_null &&
          !columns[filter.column].nulls.unquoted.empty()) {
        auto& column = columns[filter.column];
        const bool string_column =
          column.type.id() == LogicalTypeId::VARCHAR &&
          !column.type.IsNamed() &&
          column.parse_type.id() == LogicalTypeId::VARCHAR;
        if (!CollectRawPredicates(*expression_filter.expr, string_column,
                                  filter.raw)) {
          filter.raw.clear();
        }
        filter.contains = RawContains::TryCreate(filter.raw);
      }
      filters.push_back(std::move(filter));
    }
  }
  late_materialization = !filters.empty() && !options.store_rejects.GetValue();
  for (auto& null_string : options.null_str) {
    empty_is_null = empty_is_null || null_string.empty();
  }
  extra_nulls = CsvNullMatcher(options.null_str, options.allow_quoted_nulls);
  ignore_errors = options.SkipsSilently();
  print_line = options.store_rejects.GetValue() || !options.SkipsRows();
  if (source.sniffing) {
    skip_rows = state_machine.dialect_options.skip_rows.GetValue();
    skip_bom = skip_rows + state_machine.dialect_options.header.GetValue() == 0;
  } else {
    skip_rows =
      options.GetSkipRows() + options.dialect_options.header.GetValue();
    skip_bom = !(copy && postgres_fields);
  }

  auto& manager = *source.buffer_manager;
  input =
    std::make_unique<RowInput>(context, manager, source.path,
                               options.encoding == "utf-8", source.bytes_read);
  const bool stream = input->stream;
  const idx_t size = input->size;
  num_columns = source.state_machine->dialect_options.num_cols;
  if (num_columns == 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("CSV scan of \"", source.path, "\" without columns"));
  }
  RowSource* rows = &input->Rows();
  if (!stream && !input->mapped && size <= manager.GetBufferSize()) {
    auto handle = Buffer(0);
    if (handle && handle->actual_size >= size) {
      const char* data = handle->Ptr();
      whole = std::make_shared<MemoryRowSource>(
        std::make_shared<CsvBufferView>(std::move(handle)), data, size);
      rows = whole.get();
    }
  }
  RowSource& head = *rows;
  if (postgres_fields) {
    const auto& new_line =
      options.dialect_options.state_machine_options.new_line;
    const auto dialect = RowDialect::Postgres(
      grammar, rules.text,
      new_line.IsSetByUser() ? new_line.GetValue() : CopyInputLineEnds(head));
    lean = std::make_unique<RowLexer>(dialect, num_columns,
                                      options.maximum_line_size.IsSetByUser()
                                        ? options.maximum_line_size.GetValue()
                                        : std::numeric_limits<idx_t>::max(),
                                      true, options.null_padding, true);
  } else {
    auto dialect = RowDialect::DuckDB(grammar);
    dialect.empty_lines = num_columns == 1 && empty_is_null;
    lean = std::make_unique<RowLexer>(
      dialect, num_columns, options.maximum_line_size.GetValue(),
      !ignore_errors, options.null_padding, true);
  }
  count_only = (columns.empty() || source.placeholder) && filters.empty() &&
               source.file_row_number == DConstants::INVALID_INDEX;
  lean_batches = !count_only && !late_materialization;
  const auto header = FindStart(size, head);
  if (options.header_match && !source.sniffing) {
    MatchHeader(head, header);
  }
  if (!source.sniffing) {
    input->ReadInOrder();
  }
  idx_t range_bytes = DConstants::INVALID_INDEX;
  if (!stream && !source.sniffing) {
    const idx_t data_size = size - std::min(start, size);
    const idx_t threads = TaskScheduler::QueryThreads(context);
    idx_t range_max = lean->Dialect().quoting == RowQuoting::ANYWHERE
                        ? QUOTED_RANGE_MAX
                        : RowRanges::MAX_RANGE_BYTES;
    if (!lean->SettlesAlone() && !count_only && threads > 1) {
      range_max = RowRanges::MIN_RANGE_BYTES;
    }
    const idx_t wanted = RowRanges::RangeBytes(data_size, threads, range_max);
    range_bytes = std::max<idx_t>(
      std::min<idx_t>(options.buffer_size_option.GetValue(), wanted), 1);
  } else if (stream && !source.sniffing && options.parallel) {
    const idx_t limit = RowInput::StreamBytes(input->host_stream != nullptr);
    range_bytes = std::max<idx_t>(
      std::min<idx_t>(options.buffer_size_option.GetValue(), limit), 1);
  }
  ranges =
    std::make_unique<RowRanges>(BufferAllocator::Get(context), *lean, *rows,
                                start, size, range_bytes, skip_rows == 0);
  ranges->path = source.path;
  if (source.sniffing) {
    ranges->feed_bytes = RowWindow::PIECE;
  }
}

CsvPosition CsvScanGlobal::SkipRows(const RowSource& rows, idx_t size,
                                    const RowDialect& dialect, idx_t count,
                                    CsvPosition from) const {
  if (count == 0) {
    return from;
  }
  RowSkip skip(dialect, count, from.offset);
  const idx_t offset =
    ReadHead(rows, false, [&](std::string_view chunk, idx_t at, bool last) {
      return skip.Feed(chunk.data(), at, at + chunk.size(), last);
    });
  if (skip.Start() == DConstants::INVALID_INDEX && source.sniffing) {
    return {};
  }
  return {
    .offset = std::min(
      skip.Start() == DConstants::INVALID_INDEX ? offset : skip.Start(), size),
    .lines = from.lines + skip.Lines(),
  };
}

CsvPosition CsvScanGlobal::FindStart(idx_t size, const RowSource& rows) {
  CsvPosition header;
  if (skip_bom && (skip_rows == 0 || options.header_match)) {
    char head[3];
    header.offset = StringUtil::ByteOrderMarkSize(
      {head, rows.ReadFully(head, sizeof(head), 0)});
  }
  const auto dialect =
    postgres_fields ? lean->Dialect() : RowDialect::DuckDB(grammar);
  const bool apart =
    !source.sniffing && (postgres_fields || options.header_match);
  const idx_t headers =
    apart && options.dialect_options.header.GetValue() ? 1 : 0;
  header =
    SkipRows(rows, size, dialect.SkippedLines(), skip_rows - headers, header);
  const auto data = SkipRows(rows, size, dialect, headers, header);
  start = data.offset;
  start_lines = data.lines;
  return header;
}

NewLineIdentifier CsvScanGlobal::CopyInputLineEnds(
  const RowSource& rows) const {
  RowLineBreakSearch search(RowDialect::Postgres(grammar, rules.text), false);
  ReadHead(rows, true, [&](std::string_view head, idx_t, bool last) {
    return search.Feed(head.data(), head.size(), last);
  });
  return search.Kind();
}

void CsvScanGlobal::MatchHeader(RowSource& rows, CsvPosition header) const {
  const auto& names = copy ? copy->names : source.names;
  const CsvNullMatcher nulls{options.null_str, false};
  const auto fail = [&](std::string_view line, const auto&... why) {
    ThrowCopyError(ERRCODE_BAD_COPY_FILE_FORMAT, absl::StrCat(why...),
                   CopyContext(copy ? absl::StrCat("COPY ", copy->table)
                                    : absl::StrCat("\"", source.path, "\""),
                               header.lines + 1, {}, true, CopyPrintout(line)));
  };
  const auto match = [&](std::string_view line, idx_t count, auto&& field_at) {
    if (count != names.size()) {
      fail(line, "wrong number of fields in header line: got ", count,
           ", expected ", names.size());
    }
    std::string buffer;
    for (idx_t column = 0; column < count; column++) {
      const std::string_view raw = field_at(column);
      buffer.resize_and_overwrite(raw.size(),
                                  [](char*, size_t size) { return size; });
      std::string_view value = raw;
      const auto kind = ReadCopyField(rules, nulls, raw, buffer.data(), value);
      if (kind == CopyFieldKind::NULL_VALUE) {
        fail(line, "column name mismatch in header line field ", column + 1,
             ": got null value (\"", raw, "\"), expected \"", names[column],
             "\"");
      }
      if (value != names[column]) {
        fail(line, "column name mismatch in header line field ", column + 1,
             ": got \"", value, "\", expected \"", names[column], "\"");
      }
    }
  };
  if (start > header.offset) {
    RowLexer lexer(lean->Dialect(), num_columns,
                   std::numeric_limits<idx_t>::max(), true, false, true);
    RowRanges head_ranges(BufferAllocator::Get(context), lexer, rows,
                          header.offset, start, DConstants::INVALID_INDEX,
                          header.offset == 0);
    RowRangeReader reader(head_ranges);
    reader.Start(0, true, false, false);
    const auto result = reader.Advance(1);
    if ((result == RowReadResult::ROWS || result == RowReadResult::FLUSH) &&
        reader.Ready() > 0) {
      auto& fields = reader.fields;
      auto& window = *reader.window.bytes;
      const idx_t shift = reader.cursor.anchor - window.offset;
      const idx_t row_begin = fields.rows[0] + shift;
      const std::string_view line(window.data + row_begin,
                                  reader.RowEnd(0) - window.offset - row_begin);
      if (reader.cursor.unfinished) {
        fail(line, "unterminated CSV quoted field");
      }
      const auto* anomaly = fields.HasAnomalies() ? fields.Anomaly(0) : nullptr;
      const idx_t delimiter_size = lexer.Dialect().delimiter_size;
      match(line, anomaly ? anomaly->fields : num_columns, [&](idx_t column) {
        const idx_t begin = column == 0
                              ? row_begin
                              : (fields.ends[column - 1] & ROW_FIELD_MASK) +
                                  shift + delimiter_size;
        return std::string_view(
          window.data + begin,
          (fields.ends[column] & ROW_FIELD_MASK) + shift - begin);
      });
      return;
    }
  }
  match("", 1, [](idx_t) { return ""; });
}

idx_t CsvScanGlobal::MaxThreads() const {
  if (!options.parallel) {
    return 1;
  }
  return ranges->MaxThreads(context);
}

bool CsvScanGlobal::FinishRange(idx_t range, idx_t lines) {
  source.error_handler->Insert(range, lines);
  return ranges->Finish(range);
}

CsvScan::CsvScan(CsvScanGlobal& global_p)
  : global(global_p),
    source(global_p.source),
    options(global_p.options),
    grammar(global_p.grammar),
    reader(*global_p.ranges),
    bytes(reader.window.bytes),
    cursor(reader.cursor),
    fields(reader.fields) {
  failed.resize(STANDARD_VECTOR_SIZE);
  selected.resize(STANDARD_VECTOR_SIZE);
  keep.Initialize(STANDARD_VECTOR_SIZE);
  filter_candidates.Initialize(STANDARD_VECTOR_SIZE);
  pushed_filters.Initialize(global.context, global.source.filters.get());
}

CsvScan::~CsvScan() {
  if (reserved) {
    global.ranges->FailIntake();
  }
}

void CsvScan::Prepare() {
  prepared = true;
  scratch_chunk.Initialize(Allocator::Get(global.context),
                           {LogicalType::VARCHAR});
  fused_casts = global.copy && global.lean_batches;
  decoders.resize(global.columns.size());
  parse_slots.resize(global.columns.size());
  if (absl::c_any_of(global.columns, [](const CsvScanColumn& column) {
        const auto id = column.parse_type.id();
        return id == LogicalTypeId::TIMESTAMP_TZ ||
               id == LogicalTypeId::TIMESTAMP_TZ_NS;
      })) {
    zoned.emplace(global.context);
  }
  type_map_t<idx_t> type_decoder;
  std::vector<bool> type_shares_text;
  for (idx_t i = 0; i < global.columns.size(); i++) {
    auto& column = global.columns[i];
    if (!NeedsFlushCast(column)) {
      continue;
    }
    auto entry = type_decoder.try_emplace(column.type, type_decoders.size());
    if (entry.second) {
      type_decoders.push_back(
        MakeValueDecoder(global.context, column.type, options.rendering));
      type_shares_text.push_back(
        TypeVisitor::Contains(column.type, [](const LogicalType& type) {
          return type.InternalType() == PhysicalType::VARCHAR;
        }));
    }
    const auto type_index = entry.first->second;
    decoders[i] = type_decoders[type_index].get();
    const bool shares_text = type_shares_text[type_index];
    decoded_text_shared = decoded_text_shared || shares_text;
    if (fused_casts && !shares_text) {
      if (shared_parse_slot == DConstants::INVALID_INDEX) {
        shared_parse_slot = parse_slot_count++;
      }
      parse_slots[i] = shared_parse_slot;
    } else {
      parse_slots[i] = parse_slot_count++;
    }
  }
  if (global.copy) {
    copy_defaulted.resize(global.columns.size());
    copy_defaults.resize(global.columns.size());
    auto& defaults = global.copy->defaults;
    for (idx_t i = 0; i < global.columns.size(); i++) {
      const auto file_column = global.columns[i].file_column;
      if (file_column < defaults.size() && defaults[file_column]) {
        copy_defaults[i] = std::make_unique<ExpressionExecutor>(
          global.context, *defaults[file_column]);
      }
    }
  }
}

void CsvScan::ReserveParseRows(idx_t rows) {
  if (rows <= parse_rows || parse_slot_count == 0) {
    return;
  }
  parse_rows = decoded_text_shared
                 ? STANDARD_VECTOR_SIZE
                 : std::min<idx_t>(std::bit_ceil(rows), STANDARD_VECTOR_SIZE);
  parse_chunk.Destroy();
  parse_chunk.Initialize(
    Allocator::Get(global.context),
    std::vector<LogicalType>(parse_slot_count, LogicalType::VARCHAR),
    parse_rows);
}

void CsvScan::Start(idx_t range_p) {
  range = range_p;
  done = false;
  started = false;
  reserved = global.ranges->Intake();
  counting = false;
  chunk_open = false;
  chunk_rows = 0;
  held = nullptr;
  lean_rows = DConstants::INVALID_INDEX;
  base = 0;
  copy_ended = false;
  copy_tail_reported = false;
}

bool CsvScan::ScanLean(DataChunk& output, idx_t max_rows) {
  bool output_used = false;
  while (true) {
    if (counting) {
      if (lean_rows == 0) {
        return false;
      }
      D_ASSERT(output.ColumnCount() == 0);
      const idx_t count = std::min(lean_rows, max_rows);
      lean_rows -= count;
      output.SetChildCardinality(count);
      return true;
    }
    if (!global.lean_batches) {
      const auto result = reader.Advance(max_rows);
      if (result == RowReadResult::COUNTED) {
        counting = true;
        lean_rows = reader.CountedRows();
        continue;
      }
      if (result == RowReadResult::DONE) {
        return false;
      }
      const idx_t count = std::min(reader.Ready(), max_rows);
      idx_t tail = DConstants::INVALID_INDEX;
      const idx_t rows =
        global.copy_end_marker ? CopyEndMarker(0, count, tail) : count;
      if (rows > 0) {
        DecodeLean(rows, output);
      } else {
        output.Reset();
      }
      if (tail != DConstants::INVALID_INDEX) {
        ReportCopyTail(tail);
      }
      reader.Emit(count);
      if (output.size() > 0) {
        return true;
      }
      continue;
    }
    if (!chunk_open) {
      if (output_used) {
        output.Reset();
      }
      output_used = true;
      parse_chunk.Reset();
      scratch_chunk.Reset();
      chunk_rows = 0;
      chunk_decoded = 0;
      held = nullptr;
      chunk_open = true;
      for (auto& column : sniff_columns) {
        column.checking = column.decode == CsvSniffDecode::CHECK;
      }
    }
    const auto result = reader.Advance(chunk_rows + 1);
    if (result == RowReadResult::ROWS) {
      const idx_t limit = std::min(reader.Ready(), max_rows);
      idx_t tail = DConstants::INVALID_INDEX;
      const idx_t rows = global.copy_end_marker
                           ? CopyEndMarker(chunk_rows, limit - chunk_rows, tail)
                           : limit - chunk_rows;
      if (rows > 0) {
        DecodeLeanBatch(chunk_rows, rows, output);
        chunk_decoded = chunk_rows + rows;
        if (!plain_rows) {
          chunk_open = false;
          return false;
        }
      }
      if (tail != DConstants::INVALID_INDEX) {
        ReportCopyTail(tail);
      }
      chunk_rows = limit;
      reader.Hold(chunk_rows);
      if (chunk_rows < max_rows) {
        continue;
      }
    } else if (chunk_rows == 0) {
      D_ASSERT(result != RowReadResult::COUNTED);
      chunk_open = false;
      return false;
    }
    if (!sniff_columns.empty()) {
      FinishSniffChunk(chunk_decoded, max_rows, output);
    }
    LeanRowNumbers(chunk_decoded, output);
    if (!global.filters.empty()) {
      std::fill(selected.begin(),
                selected.begin() + NumericCast<int64_t>(chunk_decoded), true);
      Filter(chunk_decoded, output);
    }
    FinishLeanChunk(chunk_decoded, output);
    reader.Emit(chunk_rows);
    chunk_open = false;
    if (output.size() > 0) {
      return true;
    }
  }
}

idx_t CsvScan::Lookup(std::span<const int64_t> offsets,
                      std::span<idx_t> result_rows, DataChunk& output) {
  D_ASSERT(offsets.size() <= STANDARD_VECTOR_SIZE);
  if (!prepared) {
    Prepare();
  }
  if (!row_lookup) {
    row_lookup = std::make_unique<RowLookup>(*global.ranges);
  }
  auto& lookup = *row_lookup;
  fields.Clear();
  lookup_offsets = offsets;
  lookup_rows.clear();
  lookup_runs.clear();
  RowCursor merged;
  bool unfinished = false;
  const auto& lexer = *global.lean;
  idx_t anchor = 0;
  if (global.ranges->WholeFile()) {
    anchor = std::numeric_limits<idx_t>::max();
    for (auto offset : offsets) {
      if (offset >= 0 && static_cast<idx_t>(offset) >= global.start) {
        anchor = std::min(anchor, static_cast<idx_t>(offset));
      }
    }
  }
  for (idx_t i = 0; i < offsets.size(); i++) {
    const auto offset = static_cast<idx_t>(offsets[i]);
    if (offsets[i] < 0 || offset < global.start) {
      continue;
    }
    const auto found = lookup.Find(offset > global.start ? offset - 1 : offset,
                                   offset, ROW_LOOKUP_BYTES);
    if (!found.IsValid()) {
      continue;
    }
    const idx_t position = found.GetIndex();
    const bool file_start = offset == global.start && global.skip_rows == 0;
    const bool after_cr = offset > global.start && grammar.carry_on_newline &&
                          *lookup.At(position - 1) == '\r';
    const auto new_run = [&](idx_t at) {
      return lookup_runs.empty() || lookup_runs.back().bytes != lookup.bytes ||
             position < lookup_runs.back().anchor ||
             at - lookup_runs.back().anchor > ROW_FIELD_MASK;
    };
    const auto new_run_anchor = [&] {
      return lookup_runs.empty() && position >= anchor ? anchor : position;
    };
    const auto run_anchor_for = [&](idx_t at) {
      return new_run(at) ? new_run_anchor() : lookup_runs.back().anchor;
    };
    const idx_t rows_before = fields.row_count;
    const idx_t ends_before = fields.end_count;
    const auto fed_bytes = lookup.bytes;
    const idx_t fed_anchor = run_anchor_for(position);
    RowCursor row_cursor;
    lexer.Start(row_cursor, position, true);
    row_cursor.anchor = fed_anchor;
    row_cursor.file_start = file_start;
    row_cursor.after_cr = after_cr;
    bool fed = true;
    idx_t probe_bytes = PROBE_BYTES;
    const idx_t stop = lookup.ReadUntil(ROW_LOOKUP_BYTES, [&] {
      const idx_t arena_end = lookup.End();
      const auto row_end = [&](idx_t term) {
        const idx_t end = term + 1;
        const bool pair = grammar.carry_on_newline &&
                          *lookup.At(term) == '\r' && end < arena_end &&
                          *lookup.At(end) == '\n';
        return optional_idx(end + pair);
      };
      while (fed) {
        const idx_t feed_end =
          std::max(row_cursor.pos, std::min(arena_end, position + probe_bytes));
        const bool last = feed_end == arena_end && lookup.Eof();
        fed = lexer.Feed(row_cursor, lookup.bytes->data, lookup.bytes->offset,
                         feed_end, last, &fields);
        if (fed && row_cursor.first_term != DConstants::INVALID_INDEX) {
          return row_end(row_cursor.first_term);
        }
        if (feed_end == arena_end) {
          return optional_idx();
        }
        probe_bytes *= 2;
      }
      RowCursor probe;
      lexer.Start(probe, position, true, false);
      probe.file_start = file_start;
      probe.after_cr = after_cr;
      lexer.Feed(probe, lookup.bytes->data, lookup.bytes->offset, arena_end,
                 lookup.Eof(), nullptr);
      if (probe.first_term == DConstants::INVALID_INDEX) {
        return optional_idx();
      }
      return row_end(probe.first_term);
    });
    const bool eof = lookup.Eof() && stop == lookup.End();
    if (new_run(stop)) {
      const idx_t run_anchor = new_run_anchor();
      if (!lookup_runs.empty() && lookup_runs.back().first == rows_before) {
        lookup_runs.back() = {rows_before, lookup.bytes, run_anchor};
      } else {
        lookup_runs.push_back({rows_before, lookup.bytes, run_anchor});
      }
    }
    const char* arena = lookup.bytes->data;
    const idx_t arena_base = lookup.bytes->offset;
    const bool same_run = fed && lookup.bytes == fed_bytes &&
                          lookup_runs.back().anchor == fed_anchor;
    const bool cut =
      same_run && row_cursor.first_term != DConstants::INVALID_INDEX &&
      row_cursor.first_term < stop && fields.row_count > rows_before &&
      fields.end_count >= ends_before + lexer.Columns();
    if (cut) {
      fields.Truncate(rows_before + 1, ends_before + lexer.Columns(),
                      lexer.Columns());
    } else if (!same_run || row_cursor.pos != stop ||
               row_cursor.first_term != DConstants::INVALID_INDEX) {
      fields.Truncate(rows_before, ends_before, lexer.Columns());
      lexer.Start(row_cursor, position, true);
      row_cursor.anchor = lookup_runs.back().anchor;
      row_cursor.file_start = file_start;
      row_cursor.after_cr = after_cr;
      if (!lexer.Feed(row_cursor, arena, arena_base, stop, true, &fields)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("CSV row lexer refused the row at byte ",
                                offset, " of \"", source.path, "\""));
      }
    }
    CsvRangeEntry entry;
    if (!cut && !lexer.Finish(row_cursor, arena, arena_base, stop, eof, &fields,
                              CSVState::RECORD_SEPARATOR, entry)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("CSV row lexer refused the row at byte ", offset,
                              " of \"", source.path, "\""));
    }
    merged.quotes = merged.quotes || row_cursor.quotes;
    merged.doubled = merged.doubled || row_cursor.doubled;
    merged.padded = merged.padded || row_cursor.padded;
    merged.non_ascii |= row_cursor.non_ascii;
    merged.long_rows = merged.long_rows || row_cursor.long_rows;
    merged.unstrict = merged.unstrict || row_cursor.unstrict;
    merged.extras_dropped = merged.extras_dropped || row_cursor.extras_dropped;
    merged.open_quote = merged.open_quote || row_cursor.open_quote;
    unfinished = unfinished || row_cursor.unfinished;
    for (idx_t row = rows_before; row < fields.row_count; row++) {
      lookup_rows.push_back(i);
    }
  }
  const idx_t count = fields.row_count;
  merged.unfinished = unfinished;
  idx_t found = 0;
  if (count > 0) {
    DecodeLookupRuns(count, merged, output);
    for (; found < output.size(); found++) {
      result_rows[found] =
        lookup_rows[SourceRow(kept_sliced ? keep.get_index(found) : found)];
    }
  }
  output.SetCardinalityUnsafe(found);
  lookup_offsets = {};
  lookup_runs.clear();
  bytes.reset();
  fields.Clear();
  return found;
}

void CsvScan::DecodeLookupRuns(idx_t count, RowCursor merged,
                               DataChunk& output) {
  if (lookup_runs.size() == 1) {
    merged.anchor = lookup_runs[0].anchor;
    reader.Adopt(lookup_runs[0].bytes, merged);
    DecodeLean(count, output);
    return;
  }
  ReserveParseRows(count);
  output.Reset();
  parse_chunk.Reset();
  scratch_chunk.Reset();
  absl::Cleanup release_window = [&] {
    if (!decoded_text_shared) {
      parse_chunk.Reset();
    }
    scratch_chunk.Reset();
  };
  held = nullptr;
  for (idx_t run = 0; run < lookup_runs.size(); run++) {
    const idx_t first = lookup_runs[run].first;
    const idx_t end =
      run + 1 < lookup_runs.size() ? lookup_runs[run + 1].first : count;
    merged.anchor = lookup_runs[run].anchor;
    reader.Adopt(lookup_runs[run].bytes, merged);
    if (end > first) {
      DecodeLeanBatch(first, end - first, output);
    }
  }
  LeanRowNumbers(count, output);
  if (!global.filters.empty()) {
    std::fill(selected.begin(), selected.begin() + NumericCast<int64_t>(count),
              true);
    Filter(count, output);
  }
  FinishLeanChunk(count, output);
}

bool CsvScan::DecodeValue(const CsvScanColumn& column, const CsvField& field,
                          Vector& vector, idx_t row, idx_t valid_to,
                          CsvRowError& error) {
  const char* value = bytes->data + field.offset;
  idx_t size = field.size;
  const auto parse_id = column.parse_type.id();
  const idx_t position = base + field.start;
  if (!(field.flags & CSV_FIELD_QUOTED) &&
      global.rules.IsDefault({value, size})) {
    return TakeCopyDefault(column, vector, row, position, error);
  }
  if (column.nulls.Match(value, size, field.flags & CSV_FIELD_QUOTED)) {
    return TakeNull(column, vector, row, position, error);
  }
  const bool known_valid = base + field.offset + field.size <= valid_to;
  string_t unescaped;
  if (field.flags & CSV_FIELD_ESCAPED) {
    if (parse_id != LogicalTypeId::VARCHAR) {
      error = CastFailure(column, position, {value, size});
      return false;
    }
    unescaped = CsvRemoveEscape(value, size, grammar.escape, grammar.quote,
                                grammar.strict_mode, vector);
    value = unescaped.GetData();
    size = unescaped.GetSize();
  }
  return ParseField(column, value, size, field.flags & CSV_FIELD_ESCAPED,
                    known_valid, position, vector, row, error);
}

bool CsvScan::TakeNull(const CsvScanColumn& column, Vector& vector, idx_t row,
                       idx_t position, CsvRowError& error) const {
  if (!column.force_not_null) {
    FlatVector::SetNull(vector, row, true);
    return true;
  }
  if (column.parse_type.id() == LogicalTypeId::VARCHAR) {
    FlatVector::GetDataMutable<string_t>(vector)[row] = string_t();
    return true;
  }
  error = {
    .type = CSVErrorType::CAST_ERROR,
    .column = column.file_column,
    .position = position,
  };
  return false;
}

CsvRowError CsvScan::CastFailure(const CsvScanColumn& column, idx_t position,
                                 std::string_view value) const {
  CsvRowError error{
    .type = CSVErrorType::CAST_ERROR,
    .column = column.file_column,
    .position = position,
  };
  if (global.copy) {
    error.message = absl::StrCat("invalid input syntax for type ",
                                 irs::pg::TypeName(global.context, column.type),
                                 ": \"", value, "\"");
    error.errcode = column.type.IsTemporal()
                      ? ERRCODE_INVALID_DATETIME_FORMAT
                      : ERRCODE_INVALID_TEXT_REPRESENTATION;
    error.value = CopyPrintout(value);
    error.has_value = true;
  } else if (!global.ignore_errors) {
    error.message = CastMessage(value.data(), value.size(),
                                magic_enum::enum_name(column.parse_type.id()));
  }
  return error;
}

bool CsvScan::TakeCopyDefault(const CsvScanColumn& column, Vector& vector,
                              idx_t target, idx_t position,
                              CsvRowError& error) {
  const auto column_idx = static_cast<idx_t>(&column - global.columns.data());
  FlatVector::SetNull(vector, target, true);
  if (!global.copy) {
    return true;
  }
  if (copy_defaults[column_idx]) {
    copy_defaulted[column_idx].push_back(target);
    return true;
  }
  error = {
    .type = CSVErrorType::INVALID_STATE,
    .errcode = ERRCODE_BAD_COPY_FILE_FORMAT,
    .column = column.file_column,
    .position = position,
    .message = "unexpected default marker in COPY data",
  };
  error.detail =
    absl::StrCat("Column \"", global.copy->names[column.file_column],
                 "\" has no default value.");
  error.line_value = true;
  return false;
}

idx_t CsvScan::FieldBegin(idx_t file_column, idx_t row) const {
  const idx_t index = row * global.num_columns + file_column;
  return file_column == 0
           ? fields.rows[row]
           : (fields.ends[index - 1] & ROW_FIELD_MASK) + grammar.delimiter_size;
}

std::string_view CsvScan::RawField(idx_t file_column, idx_t row) const {
  const idx_t index = row * global.num_columns + file_column;
  const idx_t shift = cursor.anchor - bytes->offset;
  const idx_t begin = FieldBegin(file_column, row) + shift;
  const idx_t end = (fields.ends[index] & ROW_FIELD_MASK) + shift;
  return {bytes->data + begin, end - begin};
}

bool CsvScan::DecodeCopyValue(const CsvScanColumn& column, idx_t row,
                              Vector& vector, idx_t target, idx_t valid_to,
                              CsvRowError& error) {
  const auto raw = RawField(column.file_column, row);
  const idx_t position =
    static_cast<idx_t>(raw.data() - bytes->data) + bytes->offset;
  if (position + raw.size() > valid_to &&
      options.utf8_validation == Utf8Validation::STRICT_UTF8 &&
      !simdutf::validate_utf8_text(raw.data(), raw.size())) {
    error = {
      .type = CSVErrorType::INVALID_ENCODING,
      .column = column.file_column,
      .position = position,
    };
    return false;
  }
  const bool strings = column.parse_type.id() == LogicalTypeId::VARCHAR;
  string_t unescaped;
  std::string_view value = raw;
  CopyFieldKind kind;
  try {
    kind = ReadCopyFieldInto(
      global.rules, column.nulls, raw,
      [&](idx_t size) -> char* {
        if (strings) {
          unescaped = StringVector::EmptyString(vector, size);
          return unescaped.GetDataWriteable();
        }
        copy_buffer.resize_and_overwrite(
          size, [](char*, size_t buffer_size) { return buffer_size; });
        return copy_buffer.data();
      },
      value);
  } catch (const irs::SqlError& ex) {
    error = {
      .type = CSVErrorType::INVALID_STATE,
      .errcode = ex.Code(),
      .column = column.file_column,
      .position = position,
      .message = ex.Message(),
    };
    error.value = CopyPrintout(raw);
    error.has_value = true;
    error.line_error = true;
    return false;
  }
  if (kind == CopyFieldKind::NULL_VALUE) {
    return TakeNull(column, vector, target, position, error);
  }
  if (kind == CopyFieldKind::DEFAULT_VALUE) {
    return TakeCopyDefault(column, vector, target, position, error);
  }
  return ParseField(column, value.data(), value.size(),
                    value.data() != raw.data(),
                    options.utf8_validation == Utf8Validation::STRICT_UTF8,
                    position, vector, target, error);
}

ValueParseContext CsvScan::ParseContext(const LogicalType& type,
                                        const char* limit) {
  return {
    .date_format = &global.date_format,
    .timestamp_format = &global.TimestampFormat(type),
    .limit = limit,
    .separator = global.decimal_separator,
    .zoned = zoned ? &*zoned : nullptr,
  };
}

bool CsvScan::ParseField(const CsvScanColumn& column, const char* value,
                         idx_t size, bool owned, bool known_valid,
                         idx_t position, Vector& vector, idx_t row,
                         CsvRowError& error) {
  const auto parse_id = column.parse_type.id();
  const auto number =
    CsvNumberText(column.parse_type, std::string_view(value, size),
                  options.thousands_separator, number_buffer);
  value = number.data();
  size = number.size();
  bool success = true;
  if (parse_id == LogicalTypeId::BIGNUM) {
    const auto trimmed =
      absl::StripAsciiWhitespace(std::string_view(value, size));
    value = trimmed.data();
    size = trimmed.size();
    success = Bignum::TryVarcharToBignum(
      string_t(value, NumericCast<uint32_t>(size)), vector,
      FlatVector::GetDataMutable<string_t>(vector)[row]);
  } else if (parse_id != LogicalTypeId::VARCHAR) {
    success = WithValueParser<TextForm::DuckDB>(
      column.parse_type, ParseContext(column.parse_type, value + size),
      [&](auto parsed, auto parse) {
        using T = decltype(parsed)::type;
        return parse(value, size, FlatVector::GetDataMutable<T>(vector)[row]);
      });
  } else {
    auto& out = FlatVector::GetDataMutable<string_t>(vector)[row];
    const auto checked = column.validate_utf8 && !known_valid
                           ? ValidateOrRepairUtf8(options.utf8_validation,
                                                  &vector, value, size, out)
                           : Utf8Checked::VALID;
    switch (checked) {
      case Utf8Checked::VALID:
        out = string_t(value, UnsafeNumericCast<uint32_t>(size));
        break;
      case Utf8Checked::REPAIRED:
        return true;
      case Utf8Checked::INVALID:
        out = string_t();
        error = {
          .type = CSVErrorType::INVALID_ENCODING,
          .column = column.file_column,
          .position = position,
        };
        if (owned) {
          error.value.assign(value, size);
        }
        return false;
    }
  }
  if (!success) {
    error = CastFailure(column, position, {value, size});
    return false;
  }
  return true;
}

std::string CsvScan::LineText(const CsvRow& row, bool& first_nl) const {
  const auto& ranges = *global.ranges;
  const bool lost = row.begin < base && ranges.stream;
  if (lost) {
    first_nl = true;
  }
  if (!global.print_line || row.begin == row.end) {
    return {};
  }
  std::string line;
  if (lost) {
    line.assign(bytes->data, std::min(row.end - base, bytes->size));
  } else if (row.begin < base) {
    line.resize_and_overwrite(row.end - row.begin,
                              [](char*, size_t size) { return size; });
    line.resize(ranges.source.ReadFully(line.data(), line.size(), row.begin));
    first_nl = line[0] == '\n' || line[0] == '\r';
    line.erase(0, first_nl);
  } else {
    const char* data = bytes->data;
    idx_t start = row.begin - base;
    first_nl = data[start] == '\n' || data[start] == '\r';
    start += first_nl;
    line.assign(data + start, std::min(row.end - base, bytes->size) - start);
  }
  CsvSanitize(line);
  return line;
}

CSVError CsvScan::CopyRowError(const CsvRow& row, const CsvRowError& error) {
  auto& copy = *global.copy;
  CSVError result(error.message, error.type,
                  LinesPerBoundary(range, LeanLinesAt(row.end)));
  result.errcode = error.errcode;
  result.detail = error.detail;
  result.hint = error.hint;
  result.copy_table = copy.table;
  bool line_value = error.line_value;
  switch (error.type) {
    case CSVErrorType::TOO_MANY_COLUMNS:
      result.error_message = "extra data after last expected column";
      result.errcode = ERRCODE_BAD_COPY_FILE_FORMAT;
      line_value = true;
      break;
    case CSVErrorType::TOO_FEW_COLUMNS:
      result.error_message = absl::StrCat("missing data for column \"",
                                          copy.names[error.column + 1], "\"");
      result.errcode = ERRCODE_BAD_COPY_FILE_FORMAT;
      line_value = true;
      break;
    case CSVErrorType::UNTERMINATED_QUOTES:
      result.error_message = "unterminated CSV quoted field";
      result.errcode = ERRCODE_BAD_COPY_FILE_FORMAT;
      line_value = true;
      break;
    case CSVErrorType::MAXIMUM_LINE_SIZE:
      result.error_message =
        absl::StrCat("line is longer than MAX_LINE_SIZE (",
                     options.maximum_line_size.GetValue(), " bytes)");
      result.errcode = ERRCODE_PROGRAM_LIMIT_EXCEEDED;
      line_value = true;
      break;
    case CSVErrorType::INVALID_ENCODING: {
      const idx_t at = error.position - bytes->offset;
      result.error_message =
        CopyInvalidUtf8(std::string_view(bytes->data + at, bytes->size - at));
      result.errcode = ERRCODE_CHARACTER_NOT_IN_REPERTOIRE;
      break;
    }
    case CSVErrorType::CAST_ERROR:
      if (!result.errcode) {
        result.errcode = ERRCODE_INVALID_TEXT_REPRESENTATION;
      }
      result.copy_column = copy.names[error.column];
      result.copy_has_value = true;
      result.copy_value = error.value;
      break;
    default:
      if (!result.errcode) {
        result.error_message = global.postgres_fields
                                 ? "unterminated CSV quoted field"
                               : grammar.new_line == NewLineIdentifier::SINGLE_N
                                 ? "unquoted carriage return found in data"
                                 : "unquoted newline found in data";
        result.errcode = ERRCODE_BAD_COPY_FILE_FORMAT;
        line_value = true;
        break;
      }
      if (error.has_value) {
        result.copy_column = copy.names[error.column];
        result.copy_has_value = true;
        result.copy_value = error.value;
      }
      break;
  }
  if (line_value) {
    const idx_t begin = row.start - bytes->offset;
    const idx_t end = std::min(row.end - bytes->offset, bytes->size);
    result.copy_has_value = true;
    result.copy_value = CopyPrintout(
      std::string_view(bytes->data + begin, end > begin ? end - begin : 0));
  }
  return result;
}

void CsvScan::ReportRow(idx_t row_idx, const CsvRow& row,
                        std::vector<CsvRowError>& errors) {
  if (global.copy) {
    const auto order = [](const CsvRowError& error) -> std::pair<int, idx_t> {
      switch (error.type) {
        case CSVErrorType::INVALID_ENCODING:
          return {0, 0};
        case CSVErrorType::TOO_MANY_COLUMNS:
          return {2, 0};
        case CSVErrorType::TOO_FEW_COLUMNS:
          return {3, error.column + 1};
        case CSVErrorType::CAST_ERROR:
          return {3, error.column};
        default:
          return {1, error.column};
      }
    };
    auto chosen = errors.data();
    for (auto& error : errors) {
      if (order(error) < order(*chosen)) {
        chosen = &error;
      }
    }
    if (!options.store_rejects.GetValue()) {
      auto csv_error = CopyRowError(row, *chosen);
      Report(row_idx, csv_error, false);
      return;
    }
    bool first_nl = false;
    const auto line = LineText(row, first_nl);
    for (auto& error : errors) {
      auto csv_error = CopyRowError(row, error);
      csv_error.column_idx = error.column;
      csv_error.csv_row = line;
      csv_error.row_byte_position = row.begin + first_nl;
      csv_error.byte_position = error.position == row.begin
                                  ? error.position + first_nl
                                  : error.position;
      csv_error.first_of_row = &error == chosen;
      Report(row_idx, csv_error, false);
    }
    return;
  }
  if (source.sniffing) {
    for (auto& error : errors) {
      if (error.type != CSVErrorType::INVALID_ENCODING) {
        continue;
      }
      if (options.ignore_errors.GetValue()) {
        return;
      }
      auto encoding = std::move(error);
      errors.clear();
      errors.push_back(std::move(encoding));
      break;
    }
  }
  bool first_nl = false;
  auto line = LineText(row, first_nl);
  const LinesPerBoundary lines(range, row.lines);
  const auto row_position = row.begin + first_nl;
  const auto& names = source.names;
  const std::string_view path = source.path;
  for (auto& error : errors) {
    const optional_idx error_position(
      error.position == row.begin ? error.position + first_nl : error.position);
    CSVError csv_error;
    switch (error.type) {
      case CSVErrorType::TOO_MANY_COLUMNS:
      case CSVErrorType::TOO_FEW_COLUMNS:
        csv_error = CSVError::IncorrectColumnAmountError(
          options, error.column, lines, line, row_position, error_position,
          path);
        break;
      case CSVErrorType::INVALID_ENCODING:
        csv_error = CSVError::InvalidUTF8(options, error.column, lines, line,
                                          row_position, error_position, path);
        break;
      case CSVErrorType::UNTERMINATED_QUOTES:
        csv_error =
          CSVError::UnterminatedQuotesError(options, error.column, lines, line,
                                            row_position, error_position, path);
        break;
      case CSVErrorType::CAST_ERROR: {
        std::string column_name;
        LogicalTypeId type_id = LogicalTypeId::INVALID;
        if (error.column < names.size()) {
          column_name = names[error.column];
        }
        for (auto& column : global.columns) {
          if (column.file_column == error.column) {
            type_id = column.parse_type.id();
          }
        }
        csv_error = CSVError::CastError(options, column_name, error.message,
                                        error.column, line, lines, row_position,
                                        error_position, type_id, path);
        break;
      }
      case CSVErrorType::MAXIMUM_LINE_SIZE:
        csv_error =
          CSVError::LineSizeError(options, lines, line, row_position, path);
        break;
      case CSVErrorType::INVALID_STATE:
        if (error.from_lexer) {
          csv_error =
            CSVError::InvalidState(options, error.column, lines, line,
                                   row_position, error_position, path);
        } else {
          csv_error = CSVError(error.message, CSVErrorType::INVALID_STATE,
                               error.column, line, lines, row_position,
                               error_position, options, {}, path);
        }
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("CSV Error not allowed when inserting row"));
    }
    csv_error.first_of_row = &error == errors.data();
    const bool force =
      (error.from_lexer && error.type == CSVErrorType::INVALID_STATE) ||
      (source.sniffing && error.type == CSVErrorType::INVALID_ENCODING);
    Report(row_idx, csv_error, force);
  }
}

void CsvScan::Report(idx_t row, CSVError& error, bool force) {
  if (lookup_offsets.empty()) {
    source.error_handler->Error(error, force);
    return;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                  ERR_MSG("Could not read the CSV row at byte ",
                          lookup_offsets[lookup_rows[row]], " of \"",
                          source.path, "\": ", error.error_message));
}

bool CsvScan::NeedsFlushCast(const CsvScanColumn& column) {
  auto& type = column.type;
  return type.IsNamed() || (type.id() != LogicalTypeId::VARCHAR &&
                            column.parse_type.id() == LogicalTypeId::VARCHAR);
}

bool CsvScan::EvaluatesOnFieldBytes(const Expression& expr) {
  std::vector<RawPredicate> predicates;
  if (expr.GetExpressionType() == ExpressionType::OPERATOR_NOT) {
    auto& children = downCast<BoundOperatorExpression>(expr).GetChildren();
    return children.size() == 1 &&
           CollectRawPattern(*children[0], true, predicates);
  }
  return CollectRawPattern(expr, false, predicates);
}

void CsvScan::FlushCasts(idx_t from, idx_t count, DataChunk& output, bool late,
                         bool filter_pass, idx_t only) {
  for (idx_t i = 0; i < global.columns.size(); i++) {
    if (!decoders[i] ||
        global.columns[i].output_column >= output.ColumnCount() ||
        (only != DConstants::INVALID_INDEX && i != only)) {
      continue;
    }
    if (late && global.filtered[i] != filter_pass) {
      continue;
    }
    FlushCast(i, from, count, output);
  }
}

void CsvScan::FlushCast(idx_t column_idx, idx_t from, idx_t count,
                        DataChunk& output) {
  auto& column = global.columns[column_idx];
  auto& parse = parse_chunk.data[parse_slots[column_idx]];
  auto& result = output.data[column.output_column];
  irs::pg::SqlErrorData decode_error;
  if (decoders[column_idx]->Decode(parse, result, from, count, decode_error)) {
    return;
  }
  const idx_t end = from + count;
  auto& result_validity = FlatVector::Validity(result);
  auto& parse_validity = FlatVector::Validity(parse);
  bool first = true;
  idx_t lines_now = DConstants::INVALID_INDEX;
  for (idx_t i = from; i < end; i++) {
    if (result_validity.RowIsValid(i) || !parse_validity.RowIsValid(i)) {
      continue;
    }
    const idx_t row = SourceRow(i);
    if (global.copy) {
      if (!std::exchange(first, false) && options.store_rejects.GetValue()) {
        decoders[column_idx]->Decode(parse, result, i, 1, decode_error);
      }
      const auto value = FlatVector::GetData<string_t>(parse)[i];
      CsvRowError row_error{
        .type = CSVErrorType::CAST_ERROR,
        .errcode = decode_error.errcode,
        .column = column.file_column,
        .position = 0,
        .message = std::move(decode_error.errmsg),
        .detail = std::move(decode_error.errdetail),
        .hint = std::move(decode_error.errhint),
      };
      row_error.value = CopyPrintout(value.AsView());
      row_error.has_value = true;
      if (value_errors.empty()) {
        value_errors.resize(STANDARD_VECTOR_SIZE);
      }
      value_errors[row].push_back(std::move(row_error));
      lean_errors = true;
      continue;
    }
    failed[row] = true;
    rows_failed = true;
    if (!global.ignore_errors) {
      const idx_t last_row = SourceRow(end - 1);
      if (lines_now == DConstants::INVALID_INDEX) {
        lines_now = LeanLinesAt(LeanRow(last_row).end + 1);
      }
      const auto csv_row = LeanRow(row);
      bool first_nl = false;
      auto line = LineText(csv_row, first_nl);
      auto value = FlatVector::GetData<string_t>(parse)[i];
      auto message =
        CastMessage(value.GetData(), value.GetSize(),
                    first ? column.type.ToString()
                          : magic_enum::enum_name(column.type.id()));
      idx_t row_position = csv_row.begin + first_nl;
      if (first && csv_row.begin == csv_row.end) {
        row_position = 0;
      }
      const LinesPerBoundary lines(range, lines_now - (last_row + 1) + row);
      auto csv_error = CSVError::CastError(
        options, source.names[column.file_column], message, column.file_column,
        line, lines, row_position, optional_idx::Invalid(), column.type.id(),
        source.path);
      Report(row, csv_error, false);
    }
    first = false;
  }
}

Vector& CsvScan::Target(idx_t column, DataChunk& output) {
  auto& scan_column = global.columns[column];
  if (decoders[column]) {
    return parse_chunk.data[parse_slots[column]];
  }
  if (scan_column.output_column < output.ColumnCount()) {
    return output.data[scan_column.output_column];
  }
  return scratch_chunk.data[0];
}

idx_t CsvScan::FilterLazily(idx_t count, DataChunk& output, idx_t valid_to) {
  idx_t approved = 0;
  for (idx_t row = 0; row < count; row++) {
    if (selected[row]) {
      filter_candidates.set_index(approved++, row);
    }
  }
  filter_selection.Initialize(filter_candidates);
  for (auto& filter : global.filters) {
    FlatVector::SetSize(output.data[filter.output_column], count_t(count));
  }
  const bool numbered_filter = pushed_filters.Filters(source.file_row_number);
  approved = pushed_filters.Apply(
    filter_selection, output, count, approved,
    [&](idx_t column, const SelectionVector* rows, idx_t candidates) {
      if (column == source.file_row_number) {
        LeanRowNumbers(count, output);
        return;
      }
      const bool all = candidates == count;
      if (!all) {
        std::fill(selected.begin(),
                  selected.begin() + NumericCast<int64_t>(count), false);
        for (idx_t i = 0; i < candidates; i++) {
          selected[rows->get_index(i)] = true;
        }
      }
      for (idx_t i = 0; i < global.columns.size(); i++) {
        if (global.filtered[i] && global.columns[i].output_column == column) {
          DecodeLeanColumn(i, 0, count, output, !all, valid_to, bytes, true);
          FlushCasts(0, count, output, true, true, i);
          if (global.copy) {
            ApplyCopyDefaults(output, i);
          }
        }
      }
    });
  if (approved != count) {
    survivors = &filter_selection;
  }
  if (!numbered_filter) {
    LeanRowNumbers(approved, output);
  }
  return approved;
}

idx_t CsvScan::Filter(idx_t count, DataChunk& output) {
  idx_t approved = 0;
  for (idx_t row = 0; row < count; row++) {
    if (selected[row]) {
      filter_candidates.set_index(approved++, row);
    }
  }
  for (auto& filter : global.filters) {
    FlatVector::SetSize(output.data[filter.output_column], count_t(count));
  }
  filter_selection.Initialize(filter_candidates);
  approved = pushed_filters.Apply(filter_selection, output, count, approved);
  std::fill(selected.begin(), selected.begin() + NumericCast<int64_t>(count),
            false);
  for (idx_t i = 0; i < approved; i++) {
    selected[filter_selection.get_index(i)] = true;
  }
  return count;
}

LeanSource CsvScan::LeanSourceFor(const CsvScanColumn& column, idx_t first,
                                  bool selected_only,
                                  const RowBytes& window) const {
  const idx_t columns = global.num_columns;
  LeanSource source;
  source.first = first;
  if (column.file_column == 0) {
    source.begins = fields.rows;
    source.begin_stride = 1;
    source.begin_bias = 0;
  } else {
    source.begins = fields.ends + column.file_column - 1;
    source.begin_stride = columns;
    source.begin_bias = grammar.delimiter_size;
  }
  source.ends = fields.ends + column.file_column;
  source.stride = columns;
  source.data = window.data;
  source.limit = window.data + window.size;
  source.shift = cursor.anchor - window.offset;
  source.quote = grammar.quote;
  source.escape_probe = grammar.EscapeProbe();
  source.open_end =
    &window == bytes.get() ? OpenFieldEnd() : DConstants::INVALID_INDEX;
  source.unquoted_escape = grammar.unquoted_escape ? grammar.escape : '\0';
  source.quotes = cursor.quotes;
  source.doubled = cursor.doubled;
  source.padded = cursor.padded;
  source.spaced = global.lean->Dialect().quoted_spaces;
  source.pad_empty = column.force_not_null || column.nulls.unquoted.empty();
  source.nulls = &column.nulls;
  source.selected = selected_only ? &selected : nullptr;
  source.rows = survivors ? survivors->data() : nullptr;
  source.defaults = global.rules.has_default ? &global.rules : nullptr;
  if (global.postgres_fields) {
    source.quotes = false;
    source.doubled = false;
    source.unquoted_escape = '\0';
    source.spaced = false;
    source.retry_flagged = true;
    source.copy_quoted = !global.rules.text &&
                         global.rules.escape == global.rules.quote &&
                         column.nulls.quoted.empty();
    source.reject_nul = true;
    source.copy_text = global.rules.text;
  }
  return source;
}

bool CsvScan::LeanRawFilter(idx_t count) {
  bool applied = false;
  for (auto& filter : global.filters) {
    if (filter.raw.empty()) {
      continue;
    }
    applied = true;
    LeanRawPredicates(
      LeanSourceFor(global.columns[filter.column], 0, false, *bytes), count,
      filter.raw, filter.contains.get(), selected);
  }
  return applied;
}

void CsvScan::DecodeLeanColumn(idx_t column_idx, idx_t first, idx_t count,
                               DataChunk& output, bool selected_only,
                               idx_t valid_to,
                               const std::shared_ptr<RowBytes>& window,
                               bool hold) {
  auto& column = global.columns[column_idx];
  auto& vector = Target(column_idx, output);
  auto source = LeanSourceFor(column, first, selected_only, *window);
  const idx_t valid_bytes =
    std::min(std::max(valid_to, window->offset), window->offset + window->size);
  source.valid_end = window->data + (valid_bytes - window->offset);
  const bool force = column.force_not_null;
  retry.clear();
  if (column.parse_type.id() == LogicalTypeId::VARCHAR) {
    if (hold && (decoded_text_shared || !NeedsFlushCast(column))) {
      StringVector::AddAuxiliaryData(vector,
                                     std::make_unique<RowBytesHolder>(window));
    }
    LeanStrings(source, count, column, column.validate_utf8, grammar, vector,
                retry);
  } else if (CsvStripsThousands(column.parse_type,
                                options.thousands_separator) &&
             ParsesTextDirectly(column.parse_type, '\0', false)) {
    static constexpr idx_t NUMBER_BYTES = 64;
    char digits[NUMBER_BYTES + sizeof(uint64_t)] = {};
    const char separator = options.thousands_separator;
    WithValueParser<TextForm::DuckDB>(
      column.parse_type,
      ParseContext(column.parse_type, digits + sizeof(digits)),
      [&](auto parsed, auto parse) {
        using T = decltype(parsed)::type;
        const auto stripped = [&](const char* value, idx_t size, T& out) {
          if (size > NUMBER_BYTES) {
            return false;
          }
          const auto number =
            CsvStripThousands(std::string_view(value, size), separator, digits);
          return parse(number.data(), number.size(), out);
        };
        LeanValues<T>(source, count, force, vector, stripped, retry);
        return true;
      });
  } else if (!ParsesTextDirectly(column.parse_type, options.thousands_separator,
                                 false)) {
    const idx_t columns = global.num_columns;
    for (idx_t i = first; i < first + count; i++) {
      const idx_t row = SourceRow(i);
      if (selected_only && !selected[row]) {
        FlatVector::SetNull(vector, i, true);
        continue;
      }
      const uint32_t end_bits = fields.ends[row * columns + column.file_column];
      const idx_t begin = FieldBegin(column.file_column, row);
      if ((end_bits & ROW_FIELD_FLAG) && begin > (end_bits & ROW_FIELD_MASK)) {
        FlatVector::SetNull(vector, i, true);
        continue;
      }
      retry.push_back(i);
    }
  } else {
    WithValueParser<TextForm::DuckDB>(
      column.parse_type, ParseContext(column.parse_type, source.limit),
      [&](auto parsed, auto parse) {
        using T = decltype(parsed)::type;
        LeanValues<T>(source, count, force, vector, parse, retry);
        return true;
      });
  }
  if (!retry.empty()) {
    LeanRetry(column, vector, valid_to);
  }
}

CsvField CsvScan::LeanField(const CsvScanColumn& column, idx_t row) const {
  const idx_t columns = global.num_columns;
  const idx_t shift = cursor.anchor - bytes->offset;
  const idx_t index = row * columns + column.file_column;
  const uint32_t end_bits = fields.ends[index];
  idx_t begin = FieldBegin(column.file_column, row) + shift;
  idx_t end = (end_bits & ROW_FIELD_MASK) + shift;
  CsvField field{static_cast<uint32_t>(begin), 0, 0, 0};
  const char probe = grammar.EscapeProbe();
  if ((end_bits & ROW_FIELD_FLAG) && cursor.quotes &&
      LeanUnquote(bytes->data, grammar.quote, OpenFieldEnd(),
                  global.lean->Dialect().quoted_spaces, begin, end)) {
    field.flags |= CSV_FIELD_QUOTED;
    if (cursor.doubled && memchr(bytes->data + begin, probe, end - begin)) {
      field.flags |= CSV_FIELD_ESCAPED;
    }
  } else if ((end_bits & ROW_FIELD_FLAG) && grammar.unquoted_escape &&
             end > begin &&
             memchr(bytes->data + begin, grammar.escape, end - begin)) {
    field.flags |= CSV_FIELD_ESCAPED;
  }
  field.offset = static_cast<uint32_t>(begin);
  field.size = static_cast<uint32_t>(end - begin);
  return field;
}

void CsvScan::LeanRetry(const CsvScanColumn& column, Vector& vector,
                        idx_t valid_to) {
  base = bytes->offset;
  auto& validity = FlatVector::ValidityMutable(vector);
  for (const auto target : retry) {
    const idx_t row = SourceRow(target);
    validity.SetValid(target);
    CsvRowError error;
    const bool decoded =
      global.postgres_fields
        ? DecodeCopyValue(column, row, vector, target, valid_to, error)
        : DecodeValue(column, LeanField(column, row), vector, target, valid_to,
                      error);
    if (!decoded) {
      FlatVector::SetNull(vector, target, true);
      if (value_errors.empty()) {
        value_errors.resize(STANDARD_VECTOR_SIZE);
      }
      value_errors[row].push_back(std::move(error));
      lean_errors = true;
    }
  }
}

CsvRow CsvScan::LeanRow(idx_t row) const {
  CsvRow result;
  result.start = cursor.anchor + fields.rows[row];
  result.end = reader.RowEnd(row);
  result.begin = reader.RowBegin(row);
  if (result.begin == DConstants::INVALID_INDEX ||
      result.begin >= result.start) {
    result.begin = result.start > 0 ? result.start - 1 : 0;
  } else if (grammar.comment) {
    idx_t content = result.start - 1;
    while (content > result.begin && content >= bytes->offset &&
           (bytes->data[content - bytes->offset] == '\n' ||
            bytes->data[content - bytes->offset] == '\r')) {
      content--;
    }
    if (content > result.begin && content >= bytes->offset) {
      result.begin = content + 1;
    }
  }
  const bool crlf = grammar.carry_on_newline && result.end >= bytes->offset &&
                    result.end < bytes->offset + bytes->size &&
                    bytes->data[result.end - bytes->offset] == '\r';
  result.last_position = result.end + 1 + crlf;
  result.lines = 0;
  return result;
}

bool CsvScan::LeanNullExtra(idx_t begin, idx_t end, uint32_t end_bits) const {
  const idx_t shift = cursor.anchor - bytes->offset;
  begin += shift;
  end += shift;
  bool quoted = false;
  if ((end_bits & ROW_FIELD_FLAG) && cursor.quotes) {
    quoted = LeanUnquote(bytes->data, grammar.quote, OpenFieldEnd(),
                         global.lean->Dialect().quoted_spaces, begin, end);
  }
  return global.extra_nulls.Match(bytes->data + begin, end - begin, quoted);
}

idx_t CsvScan::LeanLinesAt(idx_t position) {
  if (!lookup_offsets.empty()) {
    return 0;
  }
  return reader.LinesAt(position, range == 0 ? global.start_lines : 0);
}

idx_t CsvScan::CopyEndMarker(idx_t first, idx_t count, idx_t& tail) {
  if (copy_tail_reported || (copy_ended && !global.copy_tail_fails)) {
    return 0;
  }
  const idx_t columns = global.num_columns;
  const idx_t shift = cursor.anchor - bytes->offset;
  const auto data_row = [&](idx_t row) {
    while (row < first + count &&
           reader.RowEnd(row) - bytes->offset == fields.rows[row] + shift) {
      row++;
    }
    return row;
  };
  const auto marker_row = [&] {
    uint32_t flags = 0;
    for (idx_t row = first; row < first + count; row++) {
      flags |= fields.ends[row * columns];
    }
    if (!(flags & ROW_FIELD_FLAG)) {
      return first + count;
    }
    idx_t row = first;
    for (; row < first + count; row++) {
      if (!(fields.ends[row * columns] & ROW_FIELD_FLAG)) {
        continue;
      }
      const auto marker = RawField(0, row);
      if (marker != "\\." ||
          marker.data() + marker.size() >= bytes->data + bytes->size) {
        continue;
      }
      const auto* anomaly =
        fields.HasAnomalies() ? fields.Anomaly(row) : nullptr;
      if ((anomaly ? anomaly->fields : columns) == 1) {
        break;
      }
    }
    return row;
  };
  idx_t rows = 0;
  idx_t after = first;
  if (!copy_ended) {
    const idx_t marker = marker_row();
    if (data_row(first) < marker) {
      if (global.copy_data_range.load() < range) {
        global.copy_data_range.fetch_max(range);
      }
      if (global.copy_marker_range.load() < range) {
        copy_ended = true;
      }
    }
    if (!copy_ended) {
      rows = marker - first;
      if (marker == first + count) {
        return rows;
      }
      copy_ended = true;
      global.copy_marker_range.fetch_min(range);
      after = marker + 1;
      if (global.copy_tail_fails && global.copy_data_range.load() > range) {
        tail = marker;
        return rows;
      }
    }
  }
  if (global.copy_tail_fails) {
    const idx_t row = data_row(after);
    if (row < first + count) {
      tail = row;
    }
  }
  return rows;
}

void CsvScan::ReportCopyTail(idx_t row) {
  copy_tail_reported = true;
  reader.ResetLines();
  CsvRowError error{
    .type = CSVErrorType::INVALID_STATE,
    .errcode = ERRCODE_BAD_COPY_FILE_FORMAT,
    .column = 0,
    .position = 0,
    .message = "end-of-copy marker is followed by data",
  };
  auto csv_row = LeanRow(row);
  csv_row.lines = LeanLinesAt(csv_row.start);
  row_errors.clear();
  row_errors.push_back(std::move(error));
  ReportRow(row, csv_row, row_errors);
}

void CsvScan::ApplyCopyDefaults(DataChunk& output, idx_t only) {
  for (idx_t i = 0; i < copy_defaulted.size(); i++) {
    auto& rows = copy_defaulted[i];
    if (rows.empty() || (only != DConstants::INVALID_INDEX && i != only)) {
      continue;
    }
    auto& column = global.columns[i];
    if (column.output_column < output.ColumnCount()) {
      auto& target = output.data[column.output_column];
      DataChunk input;
      input.SetCardinalityUnsafe(rows.size());
      Vector values(target.GetType(), rows.size());
      copy_defaults[i]->ExecuteExpression(input, values);
      for (idx_t j = 0; j < rows.size(); j++) {
        VectorOperations::Copy(values, target, j + 1, j, rows[j]);
      }
    }
    rows.clear();
  }
}

void CsvScan::ClearRowState(idx_t first, idx_t count) {
  std::fill(failed.begin() + NumericCast<int64_t>(first),
            failed.begin() + NumericCast<int64_t>(first + count), false);
  for (auto& rows : copy_defaulted) {
    rows.clear();
  }
  lean_errors = false;
  survivors = nullptr;
  reader.ResetLines();
  base = bytes->offset;
}

void CsvScan::LeanReport(idx_t first, idx_t count) {
  if (cursor.extras_dropped || cursor.unstrict) {
    used_unstrictness = true;
  }
  const idx_t end_row = first + count;
  const idx_t base = fields.base;
  auto anomaly = std::lower_bound(
    fields.anomalies.begin() + NumericCast<int64_t>(fields.anomaly_head),
    fields.anomalies.end(), first + base,
    [](const RowAnomaly& entry, idx_t row) { return entry.row < row; });
  auto event = std::lower_bound(
    fields.events.cbegin() + NumericCast<int64_t>(fields.event_head),
    fields.events.cend(), first + base,
    [](const RowEvent& entry, idx_t row) { return entry.row < row; });
  const idx_t unfinished_row = cursor.unfinished && reader.Finished()
                                 ? fields.row_count - 1
                                 : DConstants::INVALID_INDEX;
  const bool anomalies =
    anomaly != fields.anomalies.end() && anomaly->row < end_row + base;
  const bool events =
    event != fields.events.cend() && event->row < end_row + base;
  const bool reported = lean_errors || anomalies || events || cursor.long_rows;
  if (MatchesPlainRows()) {
    const bool starts_at_once =
      first > 0 || reader.emitted_rows > 0 ||
      (cursor.anchor + fields.rows[0] == global.start &&
       (fields.ends[global.num_columns - 1] & ROW_FIELD_MASK) > fields.rows[0]);
    plain_rows = plain_rows && starts_at_once && !reported &&
                 !used_unstrictness &&
                 unfinished_row == DConstants::INVALID_INDEX;
    return;
  }
  if (!reported) {
    return;
  }
  lean_errors = false;
  if (value_errors.empty()) {
    value_errors.resize(STANDARD_VECTOR_SIZE);
  }
  const idx_t max_line_size = options.maximum_line_size.GetValue();
  for (idx_t row = first; row < end_row; row++) {
    auto& values = value_errors[row];
    const RowAnomaly* row_anomaly = nullptr;
    if (anomaly != fields.anomalies.end() && anomaly->row == row + base) {
      row_anomaly = &*anomaly;
      ++anomaly;
    }
    const bool row_events =
      event != fields.events.cend() && event->row == row + base;
    const bool unfinished = row == unfinished_row;
    bool long_row = false;
    if (cursor.long_rows && !unfinished) {
      const auto csv_row = LeanRow(row);
      long_row = csv_row.end - csv_row.begin > max_line_size;
    }
    if (values.empty() && !row_anomaly && !row_events && !long_row) {
      continue;
    }
    row_errors.clear();
    LeanRowErrors(row, row_anomaly, event, unfinished, long_row, values,
                  row_errors);
    values.clear();
    if (row_errors.empty()) {
      continue;
    }
    failed[row] = true;
    rows_failed = true;
    const bool fails_read =
      !source.sniffing &&
      absl::c_any_of(row_errors, [](const CsvRowError& error) {
        return error.from_lexer && error.type == CSVErrorType::INVALID_STATE;
      });
    if (!global.ignore_errors || fails_read) {
      auto csv_row = LeanRow(row);
      csv_row.lines = LeanLinesAt(csv_row.start);
      ReportRow(row, csv_row, row_errors);
    }
  }
}

CSVErrorType CsvScan::EventType(const RowEvent& event) const {
  const idx_t position = cursor.anchor + event.position;
  D_ASSERT(position >= bytes->offset);
  const auto at = [&](idx_t offset) {
    return bytes->data[offset - bytes->offset];
  };
  const idx_t limit = bytes->offset + bytes->size;
  const bool quoted =
    grammar.quote && position < limit &&
    (at(position) == grammar.quote ||
     (grammar.empty_space && at(position) == ' ' && position + 1 < limit &&
      at(position + 1) == grammar.quote));
  return quoted ? CSVErrorType::UNTERMINATED_QUOTES
                : CSVErrorType::INVALID_STATE;
}

CsvRowError CsvScan::EventError(const RowEvent& event) const {
  const idx_t position = cursor.anchor + event.position;
  if (!event.line_end) {
    CsvRowError error{
      .type = EventType(event),
      .column = event.column,
      .position = position,
    };
    error.from_lexer = true;
    return error;
  }
  const bool text = global.rules.text;
  const bool carriage = event.line_end == '\r';
  CsvRowError error{
    .type = CSVErrorType::INVALID_STATE,
    .column = event.column,
    .position = position,
    .message =
      absl::StrCat(text ? "literal " : "unquoted ",
                   carriage ? "carriage return" : "newline", " found in data"),
  };
  error.from_lexer = true;
  error.errcode = ERRCODE_BAD_COPY_FILE_FORMAT;
  if (text) {
    error.hint = carriage ? "Use \"\\r\" to represent carriage return."
                          : "Use \"\\n\" to represent newline.";
  } else {
    error.hint = carriage ? "Use quoted CSV field to represent carriage return."
                          : "Use quoted CSV field to represent newline.";
  }
  return error;
}

void CsvScan::LeanRowErrors(idx_t row, const RowAnomaly* anomaly,
                            std::vector<RowEvent>::const_iterator& event,
                            bool unfinished, bool long_row,
                            std::span<CsvRowError> values,
                            std::vector<CsvRowError>& errors) {
  const idx_t columns = global.num_columns;
  const auto events_end = fields.events.cend();
  const idx_t event_row = row + fields.base;
  idx_t field_count = anomaly ? anomaly->fields : columns;
  if (unfinished) {
    for (auto it = event; it != events_end; ++it) {
      D_ASSERT(it->row == event_row);
      field_count = it->column;
    }
  }
  absl::c_stable_sort(values, [](const CsvRowError& a, const CsvRowError& b) {
    return a.column < b.column;
  });
  idx_t value = 0;
  const auto add_events_until = [&](idx_t column) {
    while (event != events_end && event->row == event_row &&
           event->column <= column) {
      errors.push_back(EventError(*event));
      ++event;
    }
  };
  for (idx_t column = 0; column < std::min(field_count, columns); column++) {
    add_events_until(column);
    while (value < values.size() && values[value].column == column) {
      errors.push_back(std::move(values[value++]));
    }
  }
  if (anomaly && anomaly->fields > columns) {
    idx_t begin = (fields.ends[(row + 1) * columns - 1] & ROW_FIELD_MASK) +
                  grammar.delimiter_size;
    for (idx_t extra = 0; extra < anomaly->fields - columns; extra++) {
      add_events_until(columns + extra);
      const uint32_t end_bits = fields.extras[anomaly->extras + extra];
      const idx_t end = end_bits & ROW_FIELD_MASK;
      if (extra > 0 || !LeanNullExtra(begin, end, end_bits)) {
        errors.push_back({
          .type = CSVErrorType::TOO_MANY_COLUMNS,
          .column = columns + extra,
          .position = cursor.anchor + begin,
        });
      }
      begin = end + grammar.delimiter_size;
    }
  }
  add_events_until(std::numeric_limits<idx_t>::max());
  if (unfinished) {
    return;
  }
  if (long_row) {
    errors.push_back({
      .type = CSVErrorType::MAXIMUM_LINE_SIZE,
      .column = 1,
      .position = LeanRow(row).last_position,
    });
  }
  if (anomaly && anomaly->fields < columns && !options.null_padding) {
    const idx_t last_position = LeanRow(row).last_position;
    for (idx_t column = anomaly->fields; column < columns; column++) {
      errors.push_back({
        .type = CSVErrorType::TOO_FEW_COLUMNS,
        .column = column - 1,
        .position = last_position,
      });
    }
  }
}

void CsvScan::LeanRowNumbers(idx_t count, DataChunk& output) {
  if (source.file_row_number == DConstants::INVALID_INDEX ||
      source.file_row_number >= output.ColumnCount()) {
    return;
  }
  auto data =
    FlatVector::GetDataMutable<int64_t>(output.data[source.file_row_number]);
  for (idx_t i = 0; i < count; i++) {
    const idx_t row = SourceRow(i);
    data[i] = lookup_offsets.empty()
                ? static_cast<int64_t>(cursor.anchor + fields.rows[row])
                : lookup_offsets[lookup_rows[row]];
  }
}

idx_t CsvScan::ValidTo(idx_t from, idx_t to) const {
  const auto data = bytes->data + (from - bytes->offset);
  idx_t size = to - from;
  if (global.postgres_fields) {
    if (const auto nul = static_cast<const char*>(memchr(data, '\0', size))) {
      size = static_cast<idx_t>(nul - data);
    }
  }
  if (cursor.non_ascii) {
    size = irs::utf8_utils::ValidPrefixLength(data, size);
  }
  return from + size;
}

void CsvScan::DecodeLean(idx_t count, DataChunk& output) {
  ReserveParseRows(count);
  output.Reset();
  if (decoded_text_shared) {
    parse_chunk.Reset();
  }
  absl::Cleanup release_window = [&] {
    if (!decoded_text_shared) {
      parse_chunk.Reset();
    }
    scratch_chunk.Reset();
  };
  const idx_t columns = global.num_columns;
  const idx_t end =
    cursor.anchor + (fields.ends[count * columns - 1] & ROW_FIELD_MASK);
  const idx_t valid_to = ValidTo(cursor.anchor + fields.rows[0], end);
  const bool late = global.late_materialization;
  std::fill(selected.begin(), selected.begin() + NumericCast<int64_t>(count),
            true);
  ClearRowState(0, count);
  idx_t emitted = count;
  if (!late) {
    for (idx_t i = 0; i < global.columns.size(); i++) {
      DecodeLeanColumn(i, 0, count, output, false, valid_to, bytes, true);
    }
  } else {
    if (valid_to == end ||
        options.utf8_validation == Utf8Validation::STRICT_UTF8) {
      LeanRawFilter(count);
    }
    emitted = FilterLazily(count, output, valid_to);
    for (idx_t i = 0; i < global.columns.size(); i++) {
      if (!global.filtered[i]) {
        DecodeLeanColumn(i, 0, emitted, output, false, valid_to, bytes, true);
      }
    }
  }
  ReportAndCast(0, count, emitted, late, output);
  if (!late) {
    LeanRowNumbers(count, output);
    if (!global.filters.empty()) {
      Filter(count, output);
    }
  }
  FinishLeanChunk(emitted, output);
}

void CsvScan::DecodeLeanBatch(idx_t first, idx_t count, DataChunk& output) {
  ReserveParseRows(first + count);
  const idx_t columns = global.num_columns;
  const idx_t to = cursor.anchor + (fields.ends[(first + count) * columns - 1] &
                                    ROW_FIELD_MASK);
  const idx_t valid_to = ValidTo(cursor.anchor + fields.rows[first], to);
  const bool hold = bytes.get() != held;
  ClearRowState(first, count);
  const bool compares =
    source.sniffing == CsvSniffMode::COMPARE || MatchesPlainRows();
  other_dialect = other_dialect || (compares && FindOtherDialect(first, count));
  const bool sniff = !sniff_columns.empty();
  if (sniff &&
      (sniff_batches.empty() || sniff_batches.back().second != bytes)) {
    sniff_batches.emplace_back(first, bytes);
  }
  for (idx_t i = 0; i < global.columns.size(); i++) {
    if (!sniff || SniffDecodes(i, first, count, valid_to == to, output)) {
      const bool cast = fused_casts && decoders[i] &&
                        global.columns[i].output_column < output.ColumnCount();
      if (cast && parse_slots[i] == shared_parse_slot) {
        parse_chunk.ResetColumn(shared_parse_slot);
      }
      DecodeLeanColumn(i, first, count, output, false, valid_to, bytes, hold);
      if (cast) {
        FlushCast(i, first, count, output);
      }
    }
  }
  held = bytes.get();
  ReportAndCast(first, count, count, false, output);
}

void CsvScan::ReportAndCast(idx_t first, idx_t count, idx_t cast_count,
                            bool late, DataChunk& output) {
  if (global.copy) {
    if (!fused_casts) {
      FlushCasts(first, cast_count, output, late, false);
    }
    LeanReport(first, count);
    ApplyCopyDefaults(output);
  } else {
    LeanReport(first, count);
    FlushCasts(first, cast_count, output, late, false);
  }
}

void CsvScan::FinishLeanChunk(idx_t count, DataChunk& output) {
  output.SetChildCardinality(count);
  const bool flags = !global.filters.empty() && !survivors;
  kept_sliced = false;
  if (flags || rows_failed) {
    idx_t kept = 0;
    for (idx_t i = 0; i < count; i++) {
      const idx_t row = SourceRow(i);
      if ((!flags || selected[row]) && !failed[row]) {
        keep.set_index(kept++, i);
      }
    }
    if (kept != count) {
      output.Slice(keep, kept);
      kept_sliced = true;
    }
    output.SetChildCardinality(kept);
  }
  rows_failed = false;
}

void CsvScan::SniffColumns(std::vector<CsvSniffColumn> columns,
                           const ValueParseContext& context) {
  D_ASSERT(columns.size() == global.columns.size());
  for (idx_t i = 0; i < columns.size(); i++) {
    if (columns[i].decode == CsvSniffDecode::CHECK &&
        (global.columns[i].force_not_null ||
         global.columns[i].nulls.unquoted.empty())) {
      columns[i].decode = CsvSniffDecode::STRINGS;
    }
  }
  sniff_columns = std::move(columns);
  sniff_context = context;
}

bool CsvScan::FindOtherDialect(idx_t first, idx_t count) const {
  const auto& dialect = options.dialect_options.state_machine_options;
  const idx_t columns = global.num_columns;
  const idx_t shift = cursor.anchor - bytes->offset;
  const char* const data = bytes->data;
  const idx_t from = fields.rows[first] + shift;
  const idx_t to = first + count < fields.row_count
                     ? fields.rows[first + count] + shift
                     : cursor.pos - bytes->offset;
  const std::string_view text(data + from, to - from);
  const auto occurs = [&](char byte) {
    return byte != '\0' && text.contains(byte);
  };
  const char doubled[] = {grammar.quote, grammar.quote};
  if ((MatchesPlainRows() && !dialect.comment.IsSetByUser() &&
       occurs(grammar.comment)) ||
      (grammar.quote != '\0' && grammar.escape == '\0' &&
       !dialect.escape.IsSetByUser() &&
       text.contains(std::string_view(doubled, sizeof(doubled))))) {
    return true;
  }
  const auto opens_field = [&](char quote) {
    if (quote == grammar.quote || !occurs(quote)) {
      return false;
    }
    for (idx_t row = first; row < first + count; row++) {
      for (idx_t column = 0; column < columns; column++) {
        idx_t begin = FieldBegin(column, row) + shift;
        idx_t end =
          (fields.ends[row * columns + column] & ROW_FIELD_MASK) + shift;
        if (begin < end && LeanUnquote(data, quote, DConstants::INVALID_INDEX,
                                       grammar.empty_space, begin, end)) {
          return true;
        }
      }
    }
    return false;
  };
  return !dialect.quote.IsSetByUser() &&
         (opens_field('"') || opens_field('\''));
}

bool CsvScan::ColumnParses(idx_t column, idx_t first, idx_t count) const {
  const auto& sniffed = sniff_columns[column];
  const auto values =
    LeanSourceFor(global.columns[column], first, false, *bytes);
  if (sniffed.type.id() == LogicalTypeId::SQLNULL) {
    return LeanParses<bool>(values, count,
                            [](const char*, idx_t, bool&) { return false; });
  }
  auto context = sniff_context;
  context.limit = values.limit;
  return WithValueParser<TextForm::DuckDBStrict>(
    sniffed.type, context, [&]<typename T>(ParsedAs<T>, auto parse) {
      if constexpr (std::is_same_v<T, date_t> ||
                    std::is_same_v<T, timestamp_t>) {
        return LeanParses(values, count, parse,
                          sniffed.long_years ? Cast::Operation<date_t, T>(
                                                 Date::FromDate(100, 1, 1))
                                             : T::ninfinity());
      } else {
        return LeanParses<T>(values, count, parse);
      }
    });
}

bool CsvScan::SniffDecodes(idx_t column, idx_t first, idx_t count,
                           bool utf8_valid, DataChunk& output) {
  auto& sniffed = sniff_columns[column];
  if (sniffed.decode == CsvSniffDecode::SKIP) {
    return !utf8_valid;
  }
  if (!sniffed.checking) {
    return true;
  }
  if (utf8_valid && ColumnParses(column, first, count)) {
    return false;
  }
  if (MatchesPlainRows()) {
    plain_rows = false;
    return false;
  }
  sniffed.checking = false;
  SniffStrings(column, first, output);
  return true;
}

void CsvScan::SniffStrings(idx_t column, idx_t end, DataChunk& output) {
  for (idx_t i = 0; i < sniff_batches.size() && sniff_batches[i].first < end;
       i++) {
    const idx_t from = sniff_batches[i].first;
    const idx_t to = i + 1 < sniff_batches.size()
                       ? std::min(sniff_batches[i + 1].first, end)
                       : end;
    DecodeLeanColumn(column, from, to - from, output, false,
                     std::numeric_limits<idx_t>::max(), sniff_batches[i].second,
                     true);
  }
}

void CsvScan::FinishSniffChunk(idx_t count, idx_t max_rows, DataChunk& output) {
  const bool continues = (count < max_rows || rows_failed) &&
                         !(reader.Finished() && reader.Ready() == chunk_rows);
  for (idx_t i = 0; i < sniff_columns.size(); i++) {
    auto& column = sniff_columns[i];
    if (column.checking && continues) {
      SniffStrings(i, count, output);
      column.checking = false;
    }
    if (column.decode == CsvSniffDecode::CHECK && !column.checking) {
      column.decode = CsvSniffDecode::STRINGS;
    } else if (column.decode != CsvSniffDecode::STRINGS) {
      FlatVector::ValidityMutable(Target(i, output)).SetAllInvalid(count);
    }
  }
  sniff_batches.clear();
}

bool CsvScan::Scan(DataChunk& output, idx_t max_rows,
                   optional_ptr<TableFunctionInput> function_input) {
  absl::Cleanup fail = [&] { global.ranges->FailIntake(); };
  const bool finished = ScanRange(output, max_rows, function_input);
  std::move(fail).Cancel();
  return finished;
}

bool CsvScan::ScanRange(DataChunk& output, idx_t max_rows,
                        optional_ptr<TableFunctionInput> function_input) {
  D_ASSERT(!done);
  if (!started) {
    started = true;
    if (!reserved) {
      reader.Start(range, !global.count_only, !source.sniffing,
                   !global.columns.empty() &&
                     options.utf8_validation == Utf8Validation::STRICT_UTF8);
    } else {
      reserved = false;
      if (!reader.ReadIntake(
            range, !global.count_only, !source.sniffing,
            !global.columns.empty() &&
              options.utf8_validation == Utf8Validation::STRICT_UTF8)) {
        done = true;
        return global.AllFinished();
      }
      cutting = true;
    }
  }
  if (cutting) {
    const auto turn = reader.ClaimIntake(function_input);
    if (turn == RowTurn::PARKED) {
      return false;
    }
    cutting = false;
    if (turn == RowTurn::ENDED) {
      done = true;
      return global.AllFinished();
    }
  }
  if (!prepared) {
    Prepare();
  }
  source.error_handler->ErrorIfNeeded();
  if (ScanLean(output, max_rows)) {
    return false;
  }
  done = true;
  output.Reset();
  parse_chunk.Reset();
  scratch_chunk.Reset();
  reader.window.DropParts();
  if (source.sniffing) {
    return true;
  }
  auto& ranges = *global.ranges;
  auto& input = *global.input;
  if (!input.stream) {
    *source.bytes_read += ranges.RangeEnd(range) - ranges.RangeBegin(range);
  } else if (!input.file) {
    *source.bytes_read += reader.Stop() - reader.Begin();
  }
  const idx_t range_lines = reader.RangeLines();
  const idx_t lines = range_lines == DConstants::INVALID_INDEX
                        ? 0
                        : range_lines + (range == 0 ? global.start_lines : 0);
  const bool finished = global.FinishRange(range, lines);
  if (input.file && input.stream && finished) {
    const idx_t counted =
      input.file->released * source.buffer_manager->GetBufferSize();
    const idx_t size = ranges.Size();
    *source.bytes_read += size > counted ? size - counted : 0;
  }
  return finished;
}

}  // namespace duckdb
