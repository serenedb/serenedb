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

#include "iresearch/common/error_data.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <fast_float/fast_float.h>

#include <string>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/stacktrace.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_error_context.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {
namespace {

bool ParseLocationNumber(std::string_view text, idx_t& result) {
  idx_t parsed = 0;
  if (fast_float::from_chars(text.data(), text.data() + text.size(), parsed)
        .ec != std::errc{}) {
    return false;
  }
  result = parsed;
  return true;
}

}  // namespace

ErrorData::ErrorData() : initialized(false), type(ExceptionType::INVALID) {}

ErrorData::ErrorData(const std::exception& ex, const std::exception_ptr& ptr)
  : ErrorData(ex.what()) {
  if (const auto* outer = dynamic_cast<const ExceptionWithContext*>(&ex)) {
    auto& context = extra_info["context"];
    absl::StrAppend(&context, context.empty() ? "" : "\n", outer->Context());
  }
  this->exception_ptr = ptr;
}

ErrorData::ErrorData(ExceptionType type, std::string message)
  : initialized(true),
    type(type),
    raw_message(SanitizeErrorMessage(std::move(message))) {
  // In the case of ExceptionType::INTERNAL, the stack trace is part of the
  // final message. To construct it, we need to access extra_info, which has to
  // be initialized first. Thus, we only set final_message in the constructor's
  // body.
  final_message = ConstructFinalMessage();
}

ErrorData::ErrorData(std::string_view message)
  : initialized(true), type(ExceptionType::INVALID) {
  // parse the constructed JSON
  if (message.empty() || message[0] != '{') {
    // Not a JSON-formatted message.
    // Use the message as a raw Exception message and leave the type as
    // uninitialized.
    if (message == std::bad_alloc().what()) {
      type = ExceptionType::OUT_OF_MEMORY;
      raw_message = "Allocation failure";
    } else {
      raw_message = message;
    }
    final_message = ConstructFinalMessage();
    return;
  }

  // JSON-formatted message.
  auto info = StringUtil::ParseJSONMap(message);
  for (auto& entry : info) {
    if (entry.first == "exception_type") {
      type = Exception::StringToExceptionType(entry.second);
    } else if (entry.first == "exception_message") {
      raw_message = SanitizeErrorMessage(entry.second);
    } else {
      extra_info[entry.first] = entry.second;
    }
  }
  final_message = ConstructFinalMessage();
}

std::string ErrorData::SanitizeErrorMessage(std::string error) {
  return absl::StrReplaceAll(error, {{std::string_view("\0", 1), "\\0"}});
}

std::string ErrorData::ConstructFinalMessage() const {
  const bool typed = type != ExceptionType::UNKNOWN_TYPE;
  const bool internal = type == ExceptionType::INTERNAL;
  // Ensure that we print the stack trace for internal and fatal exceptions.
  const auto entry =
    internal ? extra_info.find("stack_trace_pointers") : extra_info.end();
  const bool has_stack_trace = entry != extra_info.end();
  return absl::StrCat(
    typed ? Exception::ExceptionTypeToString(type) : std::string_view(),
    typed ? " " : "", "Error: ", raw_message,
    internal ? "\nThis error signals an assertion failure within SereneDB. "
               "This usually occurs due "
               "to unexpected conditions or errors in the program's "
               "logic.\nPlease open an issue "
               "at https://github.com/serenedb/serenedb/issues"
             : "",
    has_stack_trace ? "\n\nStack Trace:\n" : "",
    has_stack_trace ? StackTrace::ResolveStacktraceSymbols(entry->second)
                    : std::string());
}

void ErrorData::Throw(std::string_view prepended_message) const {
  D_ASSERT(initialized);
  try {
    if (exception_ptr) {
      std::rethrow_exception(exception_ptr);
    }
  } catch (const Exception&) {
    if (prepended_message.empty()) {
      throw;
    }
  }
  throw Exception(extra_info, type,
                  absl::StrCat(prepended_message, raw_message));
}

const ExceptionType& ErrorData::Type() const {
  D_ASSERT(initialized);
  return this->type;
}

void ErrorData::ConvertErrorToJSON() {
  if (!raw_message.empty() && raw_message[0] == '{') {
    // empty or already JSON
    return;
  }
  raw_message = StringUtil::ExceptionToJSONMap(type, raw_message, extra_info);
  final_message = raw_message;
}

void ErrorData::FinalizeError() {
  auto entry = extra_info.find("stack_trace_pointers");
  if (entry != extra_info.end()) {
    auto stack_trace = StackTrace::ResolveStacktraceSymbols(entry->second);
    extra_info["stack_trace"] = std::move(stack_trace);
    extra_info.erase("stack_trace_pointers");
  }
}

void ErrorData::AddErrorLocation(std::string_view query) {
  if (!query.empty()) {
    auto entry = extra_info.find("position");
    if (entry != extra_info.end()) {
      // the query location (if present) carries the length so we can underline
      // the full source range
      idx_t error_length = 0;
      auto location_entry = extra_info.find("location");
      if (location_entry != extra_info.end()) {
        auto comma = location_entry->second.find(',');
        if (comma != std::string::npos) {
          // value is formatted as "[start,length]"
          auto length_str =
            std::string_view(location_entry->second).substr(comma + 1);
          if (!length_str.empty() && length_str.back() == ']') {
            length_str.remove_suffix(1);
          }
          ParseLocationNumber(length_str, error_length);
        }
        extra_info.erase(location_entry);
      }
      idx_t position = 0;
      if (ParseLocationNumber(entry->second, position)) {
        raw_message =
          QueryErrorContext::Format(query, raw_message, position, error_length);
      }
      extra_info.erase(entry);
    }
  }
  {
    auto entry = extra_info.find("stack_trace");
    if (entry != extra_info.end() && !entry->second.empty()) {
      absl::StrAppend(&raw_message, "\n\nStack Trace:\n", entry->second);
      entry->second = "";
    }
  }
  final_message = ConstructFinalMessage();
}

void ErrorData::AddQueryLocation(QueryLocation query_location) {
  Exception::SetQueryLocation(query_location, extra_info);
}

void ErrorData::AddQueryLocation(QueryErrorContext error_context) {
  AddQueryLocation(error_context.query_location);
}

void ErrorData::AddQueryLocation(const ParsedExpression& ref) {
  AddQueryLocation(ref.GetQueryLocation());
}

void ErrorData::AddQueryLocation(const TableRef& ref) {
  AddQueryLocation(ref.query_location);
}

}  // namespace duckdb
