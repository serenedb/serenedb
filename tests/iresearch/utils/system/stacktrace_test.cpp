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

#include <absl/strings/match.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

[[gnu::noinline]] void BreakAnInvariant() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("broken invariant"));
}

TEST(StackTraceTest, internal_errors_name_their_frames) {
  try {
    BreakAnInvariant();
    FAIL();
  } catch (const irs::InternalError& e) {
    const auto message = irs::pg::FullMessage(e.Error());
    EXPECT_TRUE(absl::StrContains(message, "BreakAnInvariant()")) << message;
    EXPECT_TRUE(
      absl::StrContains(message, "internal_errors_name_their_frames_Test"))
      << message;
  }
}

}  // namespace
