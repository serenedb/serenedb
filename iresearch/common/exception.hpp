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

#pragma once

#include <absl/strings/str_cat.h>

#include <cstdio>
#include <exception>
#include <span>
#include <stdexcept>
#include <vector>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception_format_value.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

enum class PhysicalType : uint8_t;
struct LogicalType;
class Expression;
class ParsedExpression;
class QueryErrorContext;
class TableRef;
struct hugeint_t;
class optional_idx;  // NOLINT: matching std style
struct QueryLocation;

inline void AssertRestrictFunction(const void* left_start, const void* left_end,
                                   const void* right_start,
                                   const void* right_end, const char* fname,
                                   int linenr) {
  // assert that the two pointers do not overlap
#ifdef DEBUG
  if (!(left_end <= right_start || right_end <= left_start)) {
    std::fputs(
      absl::StrCat("ASSERT RESTRICT FAILED: ", fname, ":", linenr, "\n")
        .c_str(),
      stdout);
    D_ASSERT(0);
  }
#endif
}

#define ASSERT_RESTRICT(left_start, left_end, right_start, right_end)  \
  AssertRestrictFunction(left_start, left_end, right_start, right_end, \
                         __FILE__, __LINE__)

//===--------------------------------------------------------------------===//
// Exception Types
//===--------------------------------------------------------------------===//

enum class ExceptionType : uint8_t {
  INVALID = 0,           // invalid type
  OUT_OF_RANGE = 1,      // value out of range error
  CONVERSION = 2,        // conversion/casting error
  UNKNOWN_TYPE = 3,      // unknown type
  DECIMAL = 4,           // decimal related
  MISMATCH_TYPE = 5,     // type mismatch
  DIVIDE_BY_ZERO = 6,    // divide by 0
  OBJECT_SIZE = 7,       // object size exceeded
  INVALID_TYPE = 8,      // incompatible for operation
  SERIALIZATION = 9,     // serialization
  NOT_IMPLEMENTED = 11,  // method not implemented
  EXPRESSION = 12,       // expression parsing
  PARSER = 14,           // parser related
  PLANNER = 15,          // planner related
  SCHEDULER = 16,        // scheduler related
  EXECUTOR = 17,         // executor related
  CONSTRAINT = 18,       // constraint related
  INDEX = 19,            // index related
  STAT = 20,             // stat related
  CONNECTION = 21,       // connection related
  SYNTAX = 22,           // syntax related
  SETTINGS = 23,         // settings related
  BINDER = 24,           // binder related
  NETWORK = 25,          // network related
  OPTIMIZER = 26,        // optimizer related
  NULL_POINTER = 27,     // nullptr exception
  IO = 28,               // IO exception
  INTERRUPT = 29,        // interrupt
  FATAL = 30,  // Fatal exceptions are non-recoverable, and render the entire DB
               // in an unusable state
  INTERNAL = 31,       // Internal exceptions indicate something went wrong
                       // internally (i.e. bug in the code base)
  INVALID_INPUT = 32,  // Input or arguments error
  OUT_OF_MEMORY = 33,  // out of memory
  PERMISSION = 34,     // insufficient permissions
  PARAMETER_NOT_RESOLVED = 35,  // parameter types could not be resolved
  PARAMETER_NOT_ALLOWED = 36,   // parameter types not allowed
  HTTP = 38,
  INVALID_CONFIGURATION =
    42,  // An invalid configuration was detected (e.g. a Secret param was
         // missing, or a required setting not found)
  DATA_CORRUPTION = 43,  // Data corruption was detected in persistent storage
};

class Exception : public std::runtime_error {
 public:
  Exception(ExceptionType exception_type, std::string_view message);

  Exception(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    ExceptionType exception_type, std::string_view message);

 public:
  static std::string_view ExceptionTypeToString(ExceptionType type);
  static ExceptionType StringToExceptionType(std::string_view type);

  template<typename... ARGS>
  static std::string ConstructMessage(std::string_view msg,
                                      ARGS const&... params) {
    if constexpr (sizeof...(ARGS) == 0) {
      return std::string(msg);
    } else {
      const ExceptionFormatValue values[]{
        ExceptionFormatValue::CreateFormatValue(params)...};
      return FormatMessage(msg, values);
    }
  }
  static std::string FormatMessage(
    std::string_view msg, std::span<const ExceptionFormatValue> values);

  static irs::containers::FlatHashMap<std::string, std::string>
  InitializeExtraInfo(const Expression& expr);
  static irs::containers::FlatHashMap<std::string, std::string>
  InitializeExtraInfo(const ParsedExpression& expr);
  static irs::containers::FlatHashMap<std::string, std::string>
  InitializeExtraInfo(const QueryErrorContext& error_context);
  static irs::containers::FlatHashMap<std::string, std::string>
  InitializeExtraInfo(const TableRef& ref);
  static irs::containers::FlatHashMap<std::string, std::string>
  InitializeExtraInfo(QueryLocation error_location);
  static irs::containers::FlatHashMap<std::string, std::string>
  InitializeExtraInfo(std::string_view subtype, QueryLocation error_location);

  //! Whether this exception type can occur during execution of a query
  static bool IsExecutionError(ExceptionType type);
  static bool IsSystemError(ExceptionType type);
  static std::string ToJSON(ExceptionType type, std::string_view message);

  static std::string ToJSON(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    ExceptionType type, std::string_view message);

  static bool UncaughtException();

  static void SetQueryLocation(
    QueryLocation error_location,
    irs::containers::FlatHashMap<std::string, std::string>& extra_info);
};

class ExceptionWithContext final : public Exception {
 public:
  explicit ExceptionWithContext(const Exception& exception)
    : Exception{exception} {}

  template<typename Self>
  auto& Context(this Self& self) noexcept {
    return self._context;
  }

 private:
  std::string _context;
};

//===--------------------------------------------------------------------===//
// Exception derived classes
//===--------------------------------------------------------------------===//
class ConnectionException : public Exception {
 public:
  explicit ConnectionException(std::string_view msg);

  template<typename... ARGS>
  explicit ConnectionException(std::string_view msg, ARGS&&... params)
    : ConnectionException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class PermissionException : public Exception {
 public:
  explicit PermissionException(std::string_view msg);

  template<typename... ARGS>
  explicit PermissionException(std::string_view msg, ARGS&&... params)
    : PermissionException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  static PermissionException WithDetail(std::string_view detail,
                                        std::string_view msg,
                                        ARGS&&... params) {
    return PermissionException(
      irs::containers::FlatHashMap<std::string, std::string>{
        {"detail", std::string(detail)}},
      ConstructMessage(msg, std::forward<ARGS>(params)...));
  }
  template<typename... ARGS>
  static PermissionException WithHint(std::string_view hint,
                                      std::string_view msg, ARGS&&... params) {
    return PermissionException(
      irs::containers::FlatHashMap<std::string, std::string>{
        {"hint", std::string(hint)}},
      ConstructMessage(msg, std::forward<ARGS>(params)...));
  }

 private:
  PermissionException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg);
};

class OutOfRangeException : public Exception {
 public:
  explicit OutOfRangeException(std::string_view msg);

  template<typename... ARGS>
  explicit OutOfRangeException(std::string_view msg, ARGS&&... params)
    : OutOfRangeException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
  OutOfRangeException(const double value, const PhysicalType orig_type,
                      const PhysicalType new_type);
};

class ObjectSizeException : public Exception {
 public:
  explicit ObjectSizeException(std::string_view msg);

  template<typename... ARGS>
  explicit ObjectSizeException(std::string_view msg, ARGS&&... params)
    : ObjectSizeException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class OutOfMemoryException : public Exception {
 public:
  explicit OutOfMemoryException(std::string_view msg);

  template<typename... ARGS>
  explicit OutOfMemoryException(std::string_view msg, ARGS&&... params)
    : OutOfMemoryException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

 private:
  std::string ExtendOutOfMemoryError(std::string_view msg);
};

class SyntaxException : public Exception {
 public:
  explicit SyntaxException(std::string_view msg);
  explicit SyntaxException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg);

  template<typename... ARGS>
  explicit SyntaxException(std::string_view msg, ARGS&&... params)
    : SyntaxException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class ConstraintException : public Exception {
 public:
  explicit ConstraintException(std::string_view msg);

  template<typename... ARGS>
  explicit ConstraintException(std::string_view msg, ARGS&&... params)
    : ConstraintException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class IOException : public Exception {
 public:
  explicit IOException(std::string_view msg);

  explicit IOException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg);
  explicit IOException(ExceptionType exception_type, std::string_view msg)
    : Exception(exception_type, msg) {}

  template<typename... ARGS>
  explicit IOException(std::string_view msg, ARGS&&... params)
    : IOException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit IOException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg, ARGS&&... params)
    : IOException(extra_info,
                  ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class DataCorruptionException : public Exception {
 public:
  explicit DataCorruptionException(std::string_view msg);

  template<typename... ARGS>
  explicit DataCorruptionException(std::string_view msg, ARGS&&... params)
    : DataCorruptionException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class NotImplementedException : public Exception {
 public:
  explicit NotImplementedException(std::string_view msg);
  explicit NotImplementedException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg);

  template<typename... ARGS>
  explicit NotImplementedException(std::string_view msg, ARGS&&... params)
    : NotImplementedException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
  template<typename... ARGS>
  explicit NotImplementedException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg, ARGS&&... params)
    : NotImplementedException(
        extra_info, ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class SerializationException : public Exception {
 public:
  explicit SerializationException(std::string_view msg);

  template<typename... ARGS>
  explicit SerializationException(std::string_view msg, ARGS&&... params)
    : SerializationException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class InterruptException : public Exception {
 public:
  static constexpr const char* INTERRUPT_MESSAGE = "Interrupted!";
  static constexpr const char* TIMEOUT_MESSAGE =
    "Query exceeded maximum execution time";
  InterruptException();
  explicit InterruptException(const std::string& message);
};

class FatalException : public Exception {
 public:
  explicit FatalException(std::string_view msg)
    : FatalException(ExceptionType::FATAL, msg) {}
  template<typename... ARGS>
  explicit FatalException(std::string_view msg, ARGS&&... params)
    : FatalException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

 protected:
  explicit FatalException(ExceptionType type, std::string_view msg);
  template<typename... ARGS>
  explicit FatalException(ExceptionType type, std::string_view msg,
                          ARGS&&... params)
    : FatalException(type,
                     ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class InternalException : public Exception {
 public:
  explicit InternalException(std::string_view msg);
  InternalException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg);

  template<typename... ARGS>
  explicit InternalException(std::string_view msg, ARGS&&... params)
    : InternalException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit InternalException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg, ARGS&&... params)
    : InternalException(extra_info,
                        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class InvalidInputException : public Exception {
 public:
  explicit InvalidInputException(std::string_view msg);
  explicit InvalidInputException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg);

  template<typename... ARGS>
  explicit InvalidInputException(std::string_view msg, ARGS&&... params)
    : InvalidInputException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit InvalidInputException(const Expression& expr, std::string_view msg,
                                 ARGS&&... params)
    : InvalidInputException(
        Exception::InitializeExtraInfo(expr),
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

class InvalidConfigurationException : public Exception {
 public:
  explicit InvalidConfigurationException(std::string_view msg);

  explicit InvalidConfigurationException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg);

  template<typename... ARGS>
  explicit InvalidConfigurationException(std::string_view msg, ARGS&&... params)
    : InvalidConfigurationException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
  template<typename... ARGS>
  explicit InvalidConfigurationException(const Expression& expr,
                                         std::string_view msg, ARGS&&... params)
    : InvalidConfigurationException(
        ConstructMessage(msg, std::forward<ARGS>(params)...),
        Exception::InitializeExtraInfo(expr)) {}
};

class InvalidTypeException : public Exception {
 public:
  InvalidTypeException(const LogicalType& type, std::string_view msg);
  explicit InvalidTypeException(std::string_view msg);
};

class TypeMismatchException : public Exception {
 public:
  TypeMismatchException(const LogicalType& type_1, const LogicalType& type_2,
                        std::string_view msg);
  TypeMismatchException(QueryLocation error_location, const LogicalType& type_1,
                        const LogicalType& type_2, std::string_view msg);
};

class ParameterNotAllowedException : public Exception {
 public:
  explicit ParameterNotAllowedException(std::string_view msg);

  template<typename... ARGS>
  explicit ParameterNotAllowedException(std::string_view msg, ARGS&&... params)
    : ParameterNotAllowedException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

//! Special exception that should be thrown in the binder if parameter types
//! could not be resolved This will cause prepared statements to be forcibly
//! rebound with the actual parameter values This exception is fatal if thrown
//! outside of the binder (i.e. it should never be thrown outside of the binder)
class ParameterNotResolvedException : public Exception {
 public:
  explicit ParameterNotResolvedException();
};

}  // namespace duckdb
