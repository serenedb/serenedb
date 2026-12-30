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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_replace.h>

#include <algorithm>
#include <span>
#include <string>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "server/formats/csv/grammar.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"
#include "server/formats/values/parsers.hpp"

namespace duckdb {

struct TryCastFloatingOperator {
  template<typename OP, typename T>
  static bool Operation(string_t input) {
    T result;
    std::string error_message;
    CastParameters parameters(false, &error_message);
    return OP::Operation(input, result, parameters);
  }
};

static bool StartsWithNumericDate(std::string& separator,
                                  const string_t& value) {
  auto begin = value.GetData();
  auto end = begin + value.GetSize();

  // StrpTimeFormat::Parse will skip whitespace, so we can too
  auto field1 = std::find_if_not(begin, end, absl::ascii_isspace);
  if (field1 == end) {
    return false;
  }

  // first numeric field must start immediately
  if (!absl::ascii_isdigit(*field1)) {
    return false;
  }
  auto literal1 = std::find_if_not(field1, end, absl::ascii_isdigit);
  if (literal1 == end) {
    return false;
  }

  // second numeric field must exist
  auto field2 = std::find_if(literal1, end, absl::ascii_isdigit);
  if (field2 == end) {
    return false;
  }
  auto literal2 = std::find_if_not(field2, end, absl::ascii_isdigit);
  if (literal2 == end) {
    return false;
  }

  // third numeric field must exist
  auto field3 = std::find_if(literal2, end, absl::ascii_isdigit);
  if (field3 == end) {
    return false;
  }

  // second literal must match first
  if (((field3 - literal2) != (field2 - literal1)) ||
      strncmp(literal1, literal2, NumericCast<size_t>((field2 - literal1))) !=
        0) {
    return false;
  }

  // copy the literal as the separator, escaping percent signs
  separator.clear();
  while (literal1 < field2) {
    const auto literal_char = *literal1++;
    if (literal_char == '%') {
      separator.push_back(literal_char);
    }
    separator.push_back(literal_char);
  }

  return true;
}

std::string GenerateDateFormat(const std::string& separator,
                               std::string_view format_template) {
  // All our date formats must have at least one -
  D_ASSERT(format_template.find('-') != std::string_view::npos);
  return absl::StrReplaceAll(format_template, {{"-", separator}});
}

const StrpTimeFormat& CSVSniffer::ParsedDateFormat(
  const std::string& format_specifier) {
  auto entry = parsed_date_formats.find(format_specifier);
  if (entry == parsed_date_formats.end()) {
    StrpTimeFormat format;
    StrTimeFormat::ParseFormatSpecifier(format_specifier, format);
    entry =
      parsed_date_formats.emplace(format_specifier, std::move(format)).first;
  }
  return entry->second;
}

void CSVSniffer::SetDateFormat(CSVStateMachine& candidate,
                               const std::string& format_specifier,
                               const LogicalTypeId& sql_type) {
  auto& date_format = candidate.dialect_options.date_format[sql_type];
  if (date_format.GetValue().format_specifier == format_specifier) {
    return;
  }
  date_format.Set(ParsedDateFormat(format_specifier), false);
}

idx_t CSVSniffer::LinesSniffed() const { return lines_sniffed; }

bool CSVSniffer::EmptyOrOnlyHeader() const {
  return (single_row_file &&
          best_candidate->state_machine->dialect_options.header.GetValue()) ||
         lines_sniffed == 0;
}

bool CSVSniffer::CanYouCastBignum(const char* value_ptr, idx_t value_size) {
  const auto trimmed =
    absl::StripAsciiWhitespace(std::string_view(value_ptr, value_size));
  value_ptr = trimmed.data();
  const idx_t trimmed_size = trimmed.size();
  if (trimmed_size == 0 || *value_ptr == '+') {
    return false;
  }
  idx_t digit_pos = value_ptr[0] == '-' ? 1 : 0;
  if (digit_pos == trimmed_size) {
    return false;
  }
  if (!absl::ascii_isdigit(value_ptr[digit_pos])) {
    return false;
  }
  if (digit_pos + 1 < trimmed_size && value_ptr[digit_pos] == '0' &&
      absl::ascii_isdigit(value_ptr[digit_pos + 1])) {
    return false;
  }
  for (idx_t pos = digit_pos + 1; pos < trimmed_size; pos++) {
    if (!absl::ascii_isdigit(value_ptr[pos])) {
      return false;
    }
  }
  return true;
}

bool CSVSniffer::CanYouCastIt(ClientContext& context, const string_t value,
                              const LogicalType& type,
                              const DialectOptions& dialect_options,
                              const bool is_null, const char decimal_separator,
                              const char thousands_separator,
                              std::string& number_buffer) {
  if (is_null) {
    return true;
  }
  const auto number =
    CsvNumberText(type, value.AsView(), thousands_separator, number_buffer);
  const auto value_ptr = number.data();
  const auto value_size = number.size();
  if (type.id() == LogicalTypeId::DECIMAL && decimal_separator != ',' &&
      decimal_separator != '.') {
    throw InvalidInputException(
      "Decimals can only have ',' and '.' as decimal separators");
  }
  if (ParsesTextDirectly(type, '\0', true)) {
    auto parse_context = StrictParseContext(dialect_options, decimal_separator);
    parse_context.limit = value_ptr + value_size;
    return ValueParses(type, value_ptr, value_size, parse_context);
  }
  if (type.id() == LogicalTypeId::TIMESTAMP_TZ) {
    timestamp_t timestamp;
    bool has_offset = false;
    string_t zone(nullptr, 0);
    if (Timestamp::TryConvertTimestampTZ(value_ptr, value_size, timestamp, true,
                                         has_offset, zone, nullptr, true) !=
        TimestampCastResult::SUCCESS) {
      return false;
    }
    if (has_offset && zone.GetSize() == 0) {
      return true;
    }
  }
  switch (type.id()) {
    case LogicalTypeId::BIGNUM:
      return CanYouCastBignum(value_ptr, value_size);
    case LogicalTypeId::VARCHAR:
      return true;
    case LogicalTypeId::SQLNULL:
      return false;
    default: {
      // We do Value Try Cast for non-basic types.
      std::string error_message;
      Value str_value(value);
      auto new_value = str_value.TryCastAs(context, type, &error_message, true);
      return new_value.has_value() && error_message.empty();
    }
  }
}

static std::span<const std::string_view> DateFormatTemplates(
  LogicalTypeId sql_type) {
  static constexpr std::string_view DATE_TEMPLATES[] = {
    "%m-%d-%Y", "%m-%d-%y", "%d-%m-%Y", "%d-%m-%y", "%Y-%m-%d", "%y-%m-%d"};
  static constexpr std::string_view TIMESTAMP_TEMPLATES[] = {
    "%Y-%m-%d %H:%M:%S.%f", "%m-%d-%Y %I:%M:%S %p", "%m-%d-%y %I:%M:%S %p",
    "%d-%m-%Y %H:%M:%S",    "%d-%m-%y %H:%M:%S",    "%Y-%m-%d %H:%M:%S",
    "%y-%m-%d %H:%M:%S"};
  if (sql_type == LogicalTypeId::DATE) {
    return DATE_TEMPLATES;
  }
  D_ASSERT(sql_type == LogicalTypeId::TIMESTAMP);
  return TIMESTAMP_TEMPLATES;
}

void CSVSniffer::GenerateDateFormats(DateTimestampSniffing& format_candidate,
                                     const std::string& separator,
                                     LogicalTypeId sql_type) {
  if (!format_candidate.generated.empty() &&
      format_candidate.generated_separator == separator) {
    return;
  }
  format_candidate.generated.clear();
  format_candidate.generated_formats.clear();
  format_candidate.generated_separator = separator;
  for (const auto format_template : DateFormatTemplates(sql_type)) {
    auto format_string = GenerateDateFormat(separator, format_template);
    // don't parse ISO 8601
    if (format_string.find("%Y-%m-%d") == std::string::npos) {
      format_candidate.generated_formats.push_back(
        &ParsedDateFormat(format_string));
      format_candidate.generated.push_back(std::move(format_string));
    }
  }
}

void CSVSniffer::InitializeDateAndTimeStampDetection(
  const std::string& separator, const LogicalType& sql_type) {
  auto& format_candidate = format_candidates[sql_type.id()];
  if (format_candidate.initialized) {
    return;
  }
  format_candidate.initialized = true;
  // if user set a format, we add that as well
  auto user_format = options.dialect_options.date_format.find(sql_type.id());
  if (user_format->second.IsSetByUser()) {
    format_candidate.format.emplace_back(
      user_format->second.GetValue().format_specifier);
  } else {
    GenerateDateFormats(format_candidate, separator, sql_type.id());
    format_candidate.format.insert(format_candidate.format.end(),
                                   format_candidate.generated.begin(),
                                   format_candidate.generated.end());
  }
}

ValueParseContext CSVSniffer::StrictParseContext(
  const DialectOptions& dialect_options, char decimal_separator) {
  const auto& date_formats = dialect_options.date_format;
  return {&date_formats.find(LogicalTypeId::DATE)->second.GetValue(),
          &date_formats.find(LogicalTypeId::TIMESTAMP)->second.GetValue(),
          nullptr, decimal_separator};
}

static bool ParsesWithoutDetection(const LogicalType& type,
                                   const HasType& has_type,
                                   char thousands_separator) {
  const auto id = type.id();
  if ((id == LogicalTypeId::DATE && !has_type.date) ||
      (id == LogicalTypeId::TIMESTAMP && !has_type.timestamp)) {
    return false;
  }
  return ParsesTextDirectly(type, thousands_separator, true);
}

template<typename T, typename PARSE>
static idx_t FirstUnparsed(const string_t* values, const ValidityMask& validity,
                           idx_t row, idx_t end, PARSE&& parse) {
  for (; row < end; row++) {
    if (!validity.RowIsValid(row)) {
      continue;
    }
    const auto& text = values[row];
    if constexpr (requires { parse.limit; }) {
      parse.limit = TextParse::Limit(text);
    }
    if (!TakesValue<T>(parse, text.GetData(), text.GetSize())) {
      break;
    }
  }
  return row;
}

static idx_t FirstUnparsedValue(const LogicalType& type, const string_t* values,
                                const ValidityMask& validity, idx_t row,
                                idx_t end, const ValueParseContext& context) {
  WithValueParser<TextForm::DuckDBStrict>(
    type, context, [&](auto parsed, auto parse) {
      row = FirstUnparsed<typename decltype(parsed)::type>(values, validity,
                                                           row, end, parse);
      return true;
    });
  return row;
}

static bool StartsWithLongYear(const char* value, idx_t size) {
  return size > 4 && value[4] == '-' &&
         std::all_of(value, value + 4, absl::ascii_isdigit);
}

template<typename T>
static idx_t FirstUnsettled(const StrpTimeFormat& format,
                            const string_t* values,
                            const ValidityMask& validity, idx_t row,
                            idx_t end) {
  constexpr bool DATE = std::is_same_v<T, date_t>;
  using Form = TextForm::DuckDBStrict;
  StrpTimeFormat::ParseResult result;
  return FirstUnparsed<T>(
    values, validity, row, end, [&](const char* value, idx_t size, T& out) {
      if (!format.Empty()) {
        if (!format.Parse(value, size, result, true)) {
          return false;
        }
        if constexpr (DATE) {
          return result.TryToDate(out);
        } else {
          return result.TryToTimestamp(out);
        }
      }
      if (!StartsWithLongYear(value, size)) {
        return false;
      }
      if constexpr (DATE) {
        return TextParse::Date<Form>(value, size, out).Ok();
      } else {
        return TextParse::Timestamp<Form>(value, size, out).Ok();
      }
    });
}

idx_t CSVSniffer::FirstUnsettledValue(const LogicalType& type,
                                      const CSVStateMachine& state_machine,
                                      const string_t* values,
                                      const ValidityMask& validity, idx_t row,
                                      idx_t end) const {
  const bool date = type.id() == LogicalTypeId::DATE;
  if (!date && type.id() != LogicalTypeId::TIMESTAMP) {
    return row;
  }
  const auto& format =
    state_machine.dialect_options.date_format.at(type.id()).GetValue();
  const auto sniffed = format_candidates.find(type.id());
  const bool settled =
    sniffed != format_candidates.end() && sniffed->second.initialized
      ? sniffed->second.format.back() == format.format_specifier
      : format.Empty() &&
          !options.dialect_options.date_format.at(type.id()).IsSetByUser();
  if (!settled) {
    return row;
  }
  return date ? FirstUnsettled<date_t>(format, values, validity, row, end)
              : FirstUnsettled<timestamp_t>(format, values, validity, row, end);
}

static bool SameOrder(const StrpTimeFormat& a, const StrpTimeFormat& b) {
  constexpr idx_t DATE_PARTS = 3;
  const auto part = [](StrTimeSpecifier specifier) {
    return specifier == StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED
             ? StrTimeSpecifier::YEAR_DECIMAL
             : specifier;
  };
  const auto left = a.Specifiers();
  const auto right = b.Specifiers();
  return left.size() >= DATE_PARTS && right.size() >= DATE_PARTS &&
         absl::c_equal(left.first(DATE_PARTS), right.first(DATE_PARTS),
                       [&](auto x, auto y) { return part(x) == part(y); });
}

void CSVSniffer::FollowKnownDateOrder(
  const DataChunk& data_chunk,
  const irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>&
    info_sql_types_candidates,
  idx_t start_idx_detection, CSVStateMachine& state_machine) {
  for (const auto& [type, option] : options.dialect_options.date_format) {
    const auto& known = option.GetValue();
    const auto& sniffed =
      state_machine.dialect_options.date_format.at(type).GetValue();
    if (option.IsSetByUser() || known.Empty() || SameOrder(known, sniffed)) {
      continue;
    }
    const auto reads_all = [&](const StrpTimeFormat* format) {
      for (idx_t col = 0; col < data_chunk.ColumnCount(); col++) {
        if (info_sql_types_candidates.at(col).back().id() != type) {
          continue;
        }
        const auto& vector = data_chunk.data[col];
        const auto values = FlatVector::GetData<string_t>(vector);
        const auto& validity = FlatVector::Validity(vector);
        const auto reads = [&](const StrpTimeFormat* by, idx_t row, idx_t end) {
          return FirstUnparsedValue(type, values, validity, row, end,
                                    {by, by, nullptr, '.'}) == end;
        };
        if (!reads(format, start_idx_detection, data_chunk.size()) ||
            (!reads(format, 0, start_idx_detection) &&
             reads(&sniffed, 0, start_idx_detection))) {
          return false;
        }
      }
      return true;
    };
    if (sniffed.Empty()) {
      if (reads_all(&known)) {
        SetDateFormat(state_machine, known.format_specifier, type);
      }
      continue;
    }
    const auto& forms = format_candidates.at(type).generated_formats;
    const auto form =
      std::find_if(forms.rbegin(), forms.rend(), [&](const auto* format) {
        return SameOrder(*format, known) && reads_all(format);
      });
    if (form != forms.rend()) {
      SetDateFormat(state_machine, (*form)->format_specifier, type);
    }
  }
}

bool CSVSniffer::TryCastVector(const Vector& vector, idx_t size,
                               const LogicalType& type,
                               const DialectOptions& dialect) const {
  const auto values = FlatVector::GetData<string_t>(vector);
  const auto& validity = FlatVector::Validity(vector);
  const char decimal_separator = options.decimal_separator[0];
  const char thousands_separator = options.thousands_separator;
  if (ParsesTextDirectly(type, thousands_separator, true)) {
    return FirstUnparsedValue(type, values, validity, 0, size,
                              StrictParseContext(dialect, decimal_separator)) ==
           size;
  }
  std::string number_buffer;
  for (idx_t row = 0; row < size; row++) {
    if (!CanYouCastIt(buffer_manager->context, values[row], type, dialect,
                      !validity.RowIsValid(row), decimal_separator,
                      thousands_separator, number_buffer)) {
      return false;
    }
  }
  return true;
}

bool ValidSeparator(const std::string& separator) {
  // We use https://en.wikipedia.org/wiki/List_of_date_formats_by_country as
  // reference
  return separator == "-" || separator == "." || separator == "/" ||
         separator == " ";
}
void CSVSniffer::DetectDateAndTimeStampFormats(CSVStateMachine& candidate,
                                               const LogicalType& sql_type,
                                               const std::string& separator,
                                               const string_t& dummy_val) {
  if (!ValidSeparator(separator)) {
    return;
  }
  auto& format_candidate = format_candidates[sql_type.id()];
  const bool is_set_by_user =
    options.dialect_options.date_format.find(sql_type.id())
      ->second.IsSetByUser();
  StrpTimeFormat::ParseResult result;
  if (!format_candidate.initialized && !is_set_by_user) {
    D_ASSERT(format_candidate.format.empty() && !format_candidate.had_match);
    const auto has_form = [&] {
      GenerateDateFormats(format_candidate, separator, sql_type.id());
      return absl::c_any_of(format_candidate.generated_formats,
                            [&](const auto* format) {
                              return format->Parse(dummy_val, result, true);
                            });
    };
    if (StartsWithLongYear(dummy_val.GetData(), dummy_val.GetSize()) ||
        !has_form()) {
      SetDateFormat(candidate, "", sql_type.id());
      return;
    }
  }
  // If it is the first time running date/timestamp detection we must initialize
  // the format variables
  InitializeDateAndTimeStampDetection(separator, sql_type);
  auto& type_format_candidates = format_candidate.format;
  // check all formats and keep the first one that works
  std::vector<std::string> popped_format_candidates;
  while (!type_format_candidates.empty() && !is_set_by_user) {
    // avoid using exceptions for flow control...
    if (ParsedDateFormat(type_format_candidates.back())
          .Parse(dummy_val, result, true)) {
      format_candidate.had_match = true;
      break;
    }
    // doesn't work - move to the next one
    popped_format_candidates.push_back(
      std::move(type_format_candidates.back()));
    type_format_candidates.pop_back();
  }
  // if none match, then this is not a value of type sql_type,
  if (type_format_candidates.empty()) {
    // so restore the candidates that did work.
    D_ASSERT(format_candidate.had_match);
    type_format_candidates.assign(
      std::make_move_iterator(popped_format_candidates.rbegin()),
      std::make_move_iterator(popped_format_candidates.rend()));
  }
  SetDateFormat(candidate, type_format_candidates.back(), sql_type.id());
}

void CSVSniffer::SniffTypes(
  DataChunk& data_chunk, CSVStateMachine& state_machine,
  irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>&
    info_sql_types_candidates,
  idx_t start_idx_detection) {
  const idx_t chunk_size = data_chunk.size();
  HasType has_type;
  const char decimal_separator = state_machine.options.decimal_separator[0];
  const char thousands_separator = state_machine.options.thousands_separator;
  const auto context =
    StrictParseContext(state_machine.dialect_options, decimal_separator);
  std::string number_buffer;
  for (idx_t col_idx = 0; col_idx < data_chunk.ColumnCount(); col_idx++) {
    auto& cur_vector = data_chunk.data[col_idx];
    D_ASSERT(cur_vector.GetVectorType() == VectorType::FLAT_VECTOR);
    D_ASSERT(cur_vector.GetType() == LogicalType::VARCHAR);
    auto vector_data = FlatVector::GetData<string_t>(cur_vector);
    auto null_mask = FlatVector::ValidityMutable(cur_vector);
    auto& col_type_candidates = info_sql_types_candidates[col_idx];
    for (idx_t row_idx = start_idx_detection;
         row_idx < chunk_size && col_type_candidates.size() > 1; row_idx++) {
      if (!null_mask.RowIsValid(row_idx)) {
        continue;
      }
      const auto& top = col_type_candidates.back();
      row_idx = ParsesWithoutDetection(top, has_type, thousands_separator)
                  ? FirstUnparsedValue(top, vector_data, null_mask, row_idx,
                                       chunk_size, context)
                  : FirstUnsettledValue(top, state_machine, vector_data,
                                        null_mask, row_idx, chunk_size);
      if (row_idx == chunk_size) {
        break;
      }
      // col_type_candidates can't be empty since anything in a CSV file should
      // at least be a string and we validate utf-8 compatibility when creating
      // the type
      D_ASSERT(!col_type_candidates.empty());
      auto cur_top_candidate = col_type_candidates.back();
      // try cast from string to sql_type
      while (col_type_candidates.size() > 1) {
        const auto& sql_type = col_type_candidates.back();
        // try formatting for date types if the user did not specify one, and it
        // starts with numeric values.
        std::string separator;
        // If Value has a numeric date format, and the current investigated
        // candidate is either a timestamp or a date
        if (StartsWithNumericDate(separator, vector_data[row_idx]) &&
            ((col_type_candidates.back().id() == LogicalTypeId::TIMESTAMP &&
              !has_type.timestamp) ||
             (col_type_candidates.back().id() == LogicalTypeId::DATE &&
              !has_type.date))) {
          DetectDateAndTimeStampFormats(state_machine, sql_type, separator,
                                        vector_data[row_idx]);
        }
        // try cast from string to sql_type
        if (sql_type == LogicalType::VARCHAR) {
          // Nothing to convert it to
          continue;
        }
        if (CanYouCastIt(buffer_manager->context, vector_data[row_idx],
                         sql_type, state_machine.dialect_options, false,
                         decimal_separator, thousands_separator,
                         number_buffer)) {
          break;
        }
        D_ASSERT(cur_top_candidate.id() == LogicalTypeId::VARCHAR ||
                 col_type_candidates.size() > 1);
        if (row_idx != start_idx_detection &&
            (cur_top_candidate == LogicalType::BOOLEAN ||
             cur_top_candidate == LogicalType::DATE ||
             cur_top_candidate == LogicalType::TIME ||
             (cur_top_candidate == LogicalType::TIMESTAMP &&
              col_type_candidates[col_type_candidates.size() - 2] !=
                LogicalType::TIMESTAMP_TZ) ||
             cur_top_candidate == LogicalType::TIMESTAMP_TZ)) {
          // If we thought this was a boolean value (i.e., T,F, True, False) and
          // it is not, we immediately pop to varchar.
          while (col_type_candidates.back() != LogicalType::VARCHAR) {
            col_type_candidates.pop_back();
          }
          break;
        }
        col_type_candidates.pop_back();
      }
    }
    if (col_type_candidates.back().id() == LogicalTypeId::DATE) {
      has_type.date = true;
    }
    if (col_type_candidates.back().id() == LogicalTypeId::TIMESTAMP) {
      has_type.timestamp = true;
    }
  }
  FollowKnownDateOrder(data_chunk, info_sql_types_candidates,
                       start_idx_detection, state_machine);
}

// If we have a predefined date/timestamp format we set it
void CSVSniffer::SetUserDefinedDateTimeFormat(CSVStateMachine& candidate) {
  const std::vector<LogicalTypeId> data_time_formats{LogicalTypeId::DATE,
                                                     LogicalTypeId::TIMESTAMP};
  for (auto& date_time_format : data_time_formats) {
    auto& user_option =
      options.dialect_options.date_format.at(date_time_format);
    if (user_option.IsSetByUser()) {
      SetDateFormat(candidate, user_option.GetValue().format_specifier,
                    date_time_format);
    }
  }
}
std::optional<CSVError> CSVSniffer::DetectTypes() {
  idx_t min_varchar_cols = max_columns_found + 1;
  idx_t min_errors = std::numeric_limits<idx_t>::max();
  // check which info candidate leads to the minimum number of non-varchar
  // columns...
  for (idx_t index = 0; index < candidates.size(); index++) {
    const auto& counter = candidates[index].counter;
    if (counter->FinishedFile() &&
        absl::c_any_of(
          std::span(candidates).first(index),
          [&](const auto& earlier) { return earlier.counter == counter; })) {
      continue;
    }
    auto& sniffing_state_machine = *candidates[index].state_machine;
    irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>
      info_sql_types_candidates;
    for (idx_t i = 0; i < max_columns_found; i++) {
      info_sql_types_candidates[i] =
        sniffing_state_machine.options.auto_type_candidates;
    }
    D_ASSERT(max_columns_found > 0);

    // Reset candidate for parsing
    auto candidate = std::make_unique<CsvSniffScanner>(
      buffer_manager, candidates[index].state_machine, detection_error_handler);
    SetUserDefinedDateTimeFormat(sniffing_state_machine);
    // Parse chunk and read csv with info-candidate
    auto& data_chunk = candidate->ParseChunk().ToChunk();
    if (candidate->error_handler->AnyErrors() &&
        !candidate->error_handler->HasError(MAXIMUM_LINE_SIZE) &&
        !candidate->state_machine->options.ignore_errors.GetValue()) {
      continue;
    }
    idx_t start_idx_detection = 0;
    idx_t chunk_size = data_chunk.size();
    if (chunk_size > 1 && (!options.dialect_options.header.IsSetByUser() ||
                           (options.dialect_options.header.IsSetByUser() &&
                            options.dialect_options.header.GetValue()))) {
      // This means we have more than one row, hence we can use the first row to
      // detect if we have a header
      start_idx_detection = 1;
    }
    // First line where we start our type detection
    SniffTypes(data_chunk, sniffing_state_machine, info_sql_types_candidates,
               start_idx_detection);

    // Count the number of varchar columns
    idx_t varchar_cols = 0;
    for (idx_t col = 0; col < info_sql_types_candidates.size(); col++) {
      auto& col_type_candidates = info_sql_types_candidates[col];
      // check the number of varchar columns
      const auto& col_type = col_type_candidates.back();
      if (col_type == LogicalType::VARCHAR) {
        varchar_cols++;
      }
    }

    // it's good if the dialect creates more non-varchar columns
    const bool has_less_varchar_cols = varchar_cols < min_varchar_cols;
    // but only if we sacrifice < 30% of best_num_cols.
    const bool acceptable_best_num_cols =
      static_cast<double>(info_sql_types_candidates.size()) >
      static_cast<double>(max_columns_found) * 0.7;
    const idx_t number_of_errors = candidate->error_handler->GetSize();
    const bool better_strictness =
      best_candidate_is_strict ? !candidate->UsedUnstrictness() : true;
    const bool acceptable_candidate =
      has_less_varchar_cols && acceptable_best_num_cols && better_strictness;
    // If we escaped an unquoted character when strict is false.
    if (!best_candidate ||
        (acceptable_candidate && (!options.ignore_errors.GetValue() ||
                                  number_of_errors < min_errors))) {
      min_errors = number_of_errors;
      // we have a new best_options candidate
      best_candidate = std::move(candidate);
      min_varchar_cols = varchar_cols;
      best_candidate_is_strict = !best_candidate->UsedUnstrictness();
      best_sql_types_candidates_per_column_idx =
        std::move(info_sql_types_candidates);
      best_header_row.clear();
      if (chunk_size > 0) {
        single_row_file = chunk_size == 1;
        best_header_row = FirstRow(data_chunk);
      }
    }
  }
  if (best_candidate) {
    return std::nullopt;
  }
  DialectCandidates dialect_candidates(
    options.dialect_options.state_machine_options);
  return CSVError::SniffingError(options, dialect_candidates.Print(),
                                 max_columns_found, set_columns, true);
}

}  // namespace duckdb
