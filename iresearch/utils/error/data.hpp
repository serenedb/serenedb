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

#include <exception>
#include <string>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

class ErrorData {
 public:
  //! Not initialized, default constructor
  ErrorData() : initialized(false), type(ExceptionType::INVALID) {}
  //! From std::exception
  ErrorData(const std::exception&
              ex,  // NOLINT: allow implicit construction from exception
            const std::exception_ptr& ptr = std::current_exception());
  //! From a raw string and exception type
  ErrorData(ExceptionType type, std::string raw_message);
  //! From a raw string
  explicit ErrorData(std::string_view raw_message);

 public:
  //! Throw the error
  [[noreturn]] void Throw(std::string_view prepended_message = "") const;
  //! Get the internal exception type of the error.
  const ExceptionType& Type() const {
    D_ASSERT(initialized);
    return type;
  }
  //! Used in clients like C-API, creates the final message and returns a
  //! reference to it
  const std::string& Message() const { return final_message; }
  const std::string& RawMessage() const { return raw_message; }

  //! Returns true, if this error data contains an exception, else false.
  inline bool HasError() const { return initialized; }
  const irs::containers::FlatHashMap<std::string, std::string>& ExtraInfo()
    const {
    return extra_info;
  }

  void FinalizeError();
  void AddErrorLocation(std::string_view query);
  void ConvertErrorToJSON();

  void AddQueryLocation(QueryLocation query_location);
  void AddQueryLocation(const Located auto& at) {
    AddQueryLocation(at.GetQueryLocation());
  }

 private:
  //! Whether this ErrorData contains an exception or not
  bool initialized;
  //! The ExceptionType of the preserved exception
  ExceptionType type;
  //! The message the exception was constructed with (does not contain the
  //! Exception Type)
  std::string raw_message;
  std::string final_message;
  //! Extra exception info
  irs::containers::FlatHashMap<std::string, std::string> extra_info;
  //! Original exception
  std::exception_ptr exception_ptr;

 private:
  static std::string SanitizeErrorMessage(std::string error);
  std::string ConstructFinalMessage() const;
};

}  // namespace duckdb
