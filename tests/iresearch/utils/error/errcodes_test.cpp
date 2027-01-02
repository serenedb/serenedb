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

#include <cerrno>
#include <cstdint>
#include <exception>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

template<typename Class>
bool ThrownAs(int code, bool remote = false) {
  try {
    irs::ThrowSqlError({.errcode = code, .remote = remote, .errmsg = "thrown"});
  } catch (const Class& error) {
    return error.Code() == code && error.Message() == "thrown";
  } catch (const irs::SqlException&) {
    return false;
  }
}

std::exception_ptr WithContext(irs::pg::SqlErrorData error) {
  try {
    irs::ThrowSqlError(std::move(error));
  } catch (const std::exception& thrown) {
    try {
      irs::pg::ThrowWithContext("while testing", thrown);
    } catch (...) {
      return std::current_exception();
    }
  }
}

}  // namespace

TEST(pg_errcodes_test, file_access_errors_say_what_failed) {
  const std::pair<int, int> expected[] = {
    {EPERM, ERRCODE_INSUFFICIENT_PRIVILEGE},
    {EACCES, ERRCODE_INSUFFICIENT_PRIVILEGE},
    {EROFS, ERRCODE_INSUFFICIENT_PRIVILEGE},
    {ENOENT, ERRCODE_UNDEFINED_FILE},
    {EEXIST, ERRCODE_DUPLICATE_FILE},
    {ENOTDIR, ERRCODE_WRONG_OBJECT_TYPE},
    {EISDIR, ERRCODE_WRONG_OBJECT_TYPE},
    {ENOTEMPTY, ERRCODE_WRONG_OBJECT_TYPE},
    {ENOSPC, ERRCODE_DISK_FULL},
    {ENOMEM, ERRCODE_OUT_OF_MEMORY},
    {ENFILE, ERRCODE_INSUFFICIENT_RESOURCES},
    {EMFILE, ERRCODE_INSUFFICIENT_RESOURCES},
    {EIO, ERRCODE_IO_ERROR},
    {ENAMETOOLONG, ERRCODE_FILE_NAME_TOO_LONG},
    {EINVAL, ERRCODE_IO_ERROR},
  };
  for (const auto [error, code] : expected) {
    EXPECT_EQ(code, irs::pg::ErrcodeForFileAccess(error)) << error;
  }
}

TEST(pg_errcodes_test, the_code_of_an_error_decides_its_class) {
  EXPECT_TRUE(ThrownAs<irs::QueryCanceled>(ERRCODE_QUERY_CANCELED));
  EXPECT_TRUE(ThrownAs<irs::OutOfMemory>(ERRCODE_OUT_OF_MEMORY));
  EXPECT_TRUE(ThrownAs<irs::SyntaxError>(ERRCODE_SYNTAX_ERROR));
  EXPECT_TRUE(ThrownAs<irs::UndefinedObject>(ERRCODE_UNDEFINED_OBJECT));
  EXPECT_TRUE(ThrownAs<irs::TransactionResolutionUnknown>(
    ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN));
  EXPECT_FALSE(ThrownAs<irs::SyntaxError>(ERRCODE_UNDEFINED_OBJECT));
}

TEST(pg_errcodes_test, the_class_of_a_general_code_takes_the_narrower_ones) {
  EXPECT_TRUE(ThrownAs<irs::DataException>(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE));
  EXPECT_TRUE(ThrownAs<irs::InsufficientResources>(ERRCODE_DISK_FULL));
  EXPECT_TRUE(ThrownAs<irs::InternalError>(ERRCODE_DATA_CORRUPTED));
  EXPECT_FALSE(ThrownAs<irs::DataCorrupted>(ERRCODE_INTERNAL_ERROR));
  EXPECT_TRUE(ThrownAs<irs::SystemError>(ERRCODE_IO_ERROR));
  EXPECT_TRUE(
    ThrownAs<irs::ProgramLimitExceeded>(ERRCODE_STATEMENT_TOO_COMPLEX));
  constexpr auto kUnknownCondition = MAKE_SQLSTATE('2', '2', 'Z', 'Z', '9');
  EXPECT_TRUE(ThrownAs<irs::DataException>(kUnknownCondition));
  constexpr auto kUnknownClass = MAKE_SQLSTATE('Z', 'Z', '0', '0', '1');
  EXPECT_TRUE(ThrownAs<irs::SqlError>(kUnknownClass));
}

TEST(pg_errcodes_test, errors_split_by_who_can_go_on_after_them) {
  for (const auto code :
       {ERRCODE_QUERY_CANCELED, ERRCODE_OUT_OF_MEMORY, ERRCODE_INTERNAL_ERROR,
        ERRCODE_DATA_CORRUPTED, ERRCODE_TOO_MANY_CONNECTIONS, ERRCODE_DISK_FULL,
        ERRCODE_CONFIGURATION_LIMIT_EXCEEDED, ERRCODE_ADMIN_SHUTDOWN}) {
    EXPECT_TRUE(ThrownAs<irs::StatementAborted>(code)) << code;
    EXPECT_FALSE(ThrownAs<irs::SqlError>(code)) << code;
  }
  for (const auto code :
       {ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
        ERRCODE_UNIQUE_VIOLATION, ERRCODE_UNDEFINED_DATABASE,
        ERRCODE_UNDEFINED_SCHEMA, ERRCODE_SYNTAX_ERROR, ERRCODE_UNDEFINED_TABLE,
        ERRCODE_STATEMENT_TOO_COMPLEX}) {
    EXPECT_TRUE(ThrownAs<irs::InputError>(code)) << code;
    EXPECT_FALSE(ThrownAs<irs::StatementAborted>(code)) << code;
  }
  for (const auto code :
       {ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_T_R_SERIALIZATION_FAILURE,
        ERRCODE_LOCK_NOT_AVAILABLE, ERRCODE_EXTERNAL_ROUTINE_EXCEPTION,
        ERRCODE_IO_ERROR}) {
    EXPECT_TRUE(ThrownAs<irs::SqlError>(code)) << code;
    EXPECT_FALSE(ThrownAs<irs::InputError>(code)) << code;
  }
}

TEST(pg_errcodes_test, no_error_of_another_server_aborts_the_statement) {
  for (const auto code :
       {ERRCODE_QUERY_CANCELED, ERRCODE_OUT_OF_MEMORY, ERRCODE_INTERNAL_ERROR,
        ERRCODE_INSUFFICIENT_RESOURCES, ERRCODE_ADMIN_SHUTDOWN}) {
    EXPECT_TRUE(ThrownAs<irs::SqlError>(code, true)) << code;
    EXPECT_FALSE(ThrownAs<irs::StatementAborted>(code, true)) << code;
  }
  EXPECT_TRUE(ThrownAs<irs::SyntaxError>(ERRCODE_SYNTAX_ERROR, true));

  const auto failed = WithContext(SQL_ERROR_DATA(
    ERR_REMOTE(), ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("broken")));
  EXPECT_THROW(std::rethrow_exception(failed), irs::SqlError);
  EXPECT_EQ("while testing: broken", irs::pg::ToSqlError(failed).errmsg);
}

TEST(pg_errcodes_test, an_error_stored_and_thrown_again_stays_what_it_was) {
  const auto canceled = irs::MakeSqlError(
    SQL_ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED), ERR_MSG("stopped"),
                   ERR_DETAIL("the detail"), ERR_HINT("the hint")));
  EXPECT_THROW(std::rethrow_exception(canceled), irs::QueryCanceled);
  const auto error = irs::pg::ToSqlError(canceled);
  EXPECT_EQ(ERRCODE_QUERY_CANCELED, error.errcode);
  EXPECT_EQ("stopped", error.errmsg);
  EXPECT_EQ("the detail", error.errdetail);
  EXPECT_EQ("the hint", error.errhint);
}

TEST(pg_errcodes_test, large_unsigned_numbers_keep_their_value) {
  const auto error =
    SQL_ERROR_DATA(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                   ERR_MSG(std::numeric_limits<unsigned>::max(), " ",
                           std::numeric_limits<unsigned long>::max(), " ",
                           std::numeric_limits<unsigned long long>::max()));
  EXPECT_EQ("4294967295 18446744073709551615 18446744073709551615",
            error.errmsg);
}

TEST(pg_errcodes_test, an_error_prints_every_kind_of_value) {
  const char* const missing = nullptr;
  const char* const given = "given";
  const std::string text = "a text too long to be kept in the string itself";
  const auto error = SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_DATA_EXCEPTION), ERR_HTTP_STATUS(404),
    ERR_MSG(missing, given, " ", text, " ", std::string_view{text}.substr(0, 6),
            " ", -1, " ", std::numeric_limits<int64_t>::min(), " ", 2.5, " ",
            true),
    ERR_SCHEMA(text), ERR_TABLE("t"), ERR_COLUMN(std::string{"c"}),
    ERR_DATATYPE(given), ERR_CONSTRAINT(std::string_view{"k"}));
  EXPECT_EQ(
    "given a text too long to be kept in the string itself a text -1 "
    "-9223372036854775808 2.5 1",
    error.errmsg);
  EXPECT_EQ(404, error.http_status);
  EXPECT_EQ(text, error.schema);
  EXPECT_EQ("t", error.table);
  EXPECT_EQ("c", error.column);
  EXPECT_EQ("given", error.datatype);
  EXPECT_EQ("k", error.constraint);
}

TEST(pg_errcodes_test, the_texts_of_a_raised_error_are_utf8) {
  const auto stored = irs::MakeSqlError(SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("cannot open \"caf\xe9\""),
    ERR_DETAIL("\xff"), ERR_HINT("caf\u00e9"), ERR_CONTEXT("cut \xe2\x82")));
  const auto error = irs::pg::ToSqlError(stored);
  EXPECT_EQ("cannot open \"caf\uFFFD\"", error.errmsg);
  EXPECT_EQ("\uFFFD", error.errdetail);
  EXPECT_EQ("caf\u00e9", error.errhint);
  EXPECT_EQ("cut \uFFFD", error.context);
  try {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("caf\xe9"));
  } catch (const irs::SystemError& thrown) {
    EXPECT_EQ("caf\uFFFD", thrown.Message());
  }
}

TEST(pg_errcodes_test, a_context_changes_the_message_alone) {
  const auto undefined = WithContext(
    SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_TABLE), ERR_MSG("no table"),
                   ERR_DETAIL("the detail"), ERR_HINT("the hint"),
                   CURSOR_POS(duckdb::QueryLocation(6, 2))));
  EXPECT_THROW(std::rethrow_exception(undefined), irs::UndefinedTable);
  const auto error = irs::pg::ToSqlError(undefined);
  EXPECT_EQ("while testing: no table", error.errmsg);
  EXPECT_EQ("the detail", error.errdetail);
  EXPECT_EQ("the hint", error.errhint);
  EXPECT_LE(error.cursorpos, 0);

  const auto canceled = WithContext(
    SQL_ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED), ERR_MSG("stopped")));
  EXPECT_THROW(std::rethrow_exception(canceled), irs::QueryCanceled);
  EXPECT_EQ("stopped", irs::pg::ToSqlError(canceled).errmsg);
}

TEST(pg_errcodes_test, what_is_no_sql_error_gets_a_code) {
  EXPECT_EQ(ERRCODE_OUT_OF_MEMORY,
            irs::pg::ToSqlError(std::bad_alloc{}).errcode);
  const auto broken = irs::pg::ToSqlError(std::runtime_error{"broken"});
  EXPECT_EQ(ERRCODE_INTERNAL_ERROR, broken.errcode);
  EXPECT_EQ("broken", broken.errmsg);
  const auto unknown = irs::pg::ToSqlError(std::make_exception_ptr(42));
  EXPECT_EQ(ERRCODE_INTERNAL_ERROR, unknown.errcode);
  EXPECT_EQ("unknown exception", unknown.errmsg);
}
