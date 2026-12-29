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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class ClientContext;
class Task;
struct ProducerToken;

enum class TaskExecutionMode : uint8_t {
  PROCESS_ALL,
  PROCESS_PARTIAL,
};

enum class TaskExecutionResult : uint8_t {
  TASK_FINISHED,
  TASK_NOT_FINISHED,
  TASK_ERROR,
  TASK_BLOCKED,
};

//! Generic parallel task
class Task : public std::enable_shared_from_this<Task> {
 public:
  virtual ~Task() = default;

 public:
  //! Execute the task in the specified execution mode
  //! If mode is PROCESS_ALL, Execute should always finish processing and return
  //! TASK_FINISHED If mode is PROCESS_PARTIAL, Execute can return
  //! TASK_NOT_FINISHED, in which case Execute will be called again In case of
  //! an error, TASK_ERROR is returned In case the task has interrupted, BLOCKED
  //! is returned.
  virtual TaskExecutionResult Execute(TaskExecutionMode mode) = 0;

  //! Descheduling a task ensures the task is not executed, but remains
  //! available for rescheduling as long as required, generally until some code
  //! in an operator calls the InterruptState::Callback() method of a state of
  //! the InterruptMode::TASK mode.
  virtual void Deschedule() {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot deschedule task of base Task class"));
  }

  //! Ensures a task is rescheduled to the correct queue
  virtual void Reschedule(std::shared_ptr<Task> self) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot reschedule task of base Task class"));
  }

  virtual std::string TaskType() const { return "UnnamedTask"; }

 public:
  optional_ptr<ProducerToken> token;
  bool blocking = false;
};

}  // namespace duckdb
