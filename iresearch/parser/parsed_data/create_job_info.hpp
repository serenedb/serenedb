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

#pragma once

#include <memory>
#include <span>
#include <string>

#include "iresearch/common/enums/job_schedule_kind.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct ParsedSchedule {
  std::string ToString() const;

  std::shared_ptr<const ParsedExpression> interval;
  std::shared_ptr<const ParsedExpression> offset;
  std::shared_ptr<const ParsedExpression> randomize;
  JobScheduleKind kind = JobScheduleKind::EVERY;
  bool concurrent = false;
};

struct CreateJobInfo final
  : CreateInfoOf<CreateJobInfo, sdb::catalog::Kind::Job> {
  std::string ToString() const final;

  ParsedSchedule schedule;
  std::string script;
  bool suspended = false;
  bool quoted = false;
};

}  // namespace duckdb
