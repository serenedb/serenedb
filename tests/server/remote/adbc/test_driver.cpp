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

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>

#include "server/remote/adbc/adbc.h"

namespace sdb::test {
namespace {

struct State {
  int64_t offset = 0;
  int64_t rows = 0;
  bool done = false;
};

template<typename T>
T* Make() {
  return new (std::calloc(1, sizeof(T))) T{};
}

AdbcStatusCode Fail(AdbcError* error, const char* message) {
  if (error) {
    error->message = ::strdup(message);
    error->release = [](AdbcError* self) {
      std::free(self->message);
      self->message = nullptr;
      self->release = nullptr;
    };
  }
  return ADBC_STATUS_INVALID_ARGUMENT;
}

bool ParseInt(const char* text, int64_t& value) {
  value = 0;
  if (!*text) {
    return false;
  }
  for (; *text; ++text) {
    if (*text < '0' || *text > '9') {
      return false;
    }
    value = value * 10 + (*text - '0');
  }
  return true;
}

void ReleaseSchema(ArrowSchema* schema) {
  for (int64_t i = 0; i < schema->n_children; ++i) {
    std::free(schema->children[i]);
  }
  std::free(schema->children);
  schema->release = nullptr;
}

void ReleaseArray(ArrowArray* array) {
  for (int64_t i = 0; i < array->n_children; ++i) {
    auto* child = array->children[i];
    std::free(const_cast<void*>(child->buffers[1]));
    std::free(child->buffers);
    std::free(child);
  }
  std::free(array->children);
  std::free(array->buffers);
  array->release = nullptr;
}

int GetSchema(ArrowArrayStream*, ArrowSchema* out) {
  auto* id = Make<ArrowSchema>();
  id->format = "l";
  id->name = "id";
  id->release = [](ArrowSchema* self) { self->release = nullptr; };
  *out = {};
  out->format = "+s";
  out->name = "";
  out->n_children = 1;
  out->children = static_cast<ArrowSchema**>(std::calloc(1, sizeof(id)));
  out->children[0] = id;
  out->release = ReleaseSchema;
  return 0;
}

int GetNext(ArrowArrayStream* stream, ArrowArray* out) {
  auto& state = *static_cast<State*>(stream->private_data);
  *out = {};
  if (state.done) {
    return 0;
  }
  state.done = true;
  auto* values =
    static_cast<int64_t*>(std::calloc(state.rows + 1, sizeof(int64_t)));
  for (int64_t i = 0; i < state.rows; ++i) {
    values[i] = state.offset + i;
  }
  auto* id = Make<ArrowArray>();
  id->length = state.rows;
  id->n_buffers = 2;
  id->buffers = static_cast<const void**>(std::calloc(2, sizeof(void*)));
  id->buffers[1] = values;
  id->release = [](ArrowArray* self) { self->release = nullptr; };
  out->length = state.rows;
  out->n_buffers = 1;
  out->buffers = static_cast<const void**>(std::calloc(1, sizeof(void*)));
  out->n_children = 1;
  out->children = static_cast<ArrowArray**>(std::calloc(1, sizeof(id)));
  out->children[0] = id;
  out->release = ReleaseArray;
  return 0;
}

template<typename T>
AdbcStatusCode Release(T* object, AdbcError*) {
  std::free(object->private_data);
  object->private_data = nullptr;
  return ADBC_STATUS_OK;
}

AdbcStatusCode DatabaseNew(AdbcDatabase* database, AdbcError*) {
  database->private_data = Make<State>();
  return ADBC_STATUS_OK;
}

AdbcStatusCode DatabaseSetOption(AdbcDatabase* database, const char* key,
                                 const char* value, AdbcError* error) {
  auto& state = *static_cast<State*>(database->private_data);
  if (std::strcmp(key, "offset") != 0 || !ParseInt(value, state.offset)) {
    return Fail(error, "the test driver takes only a numeric offset");
  }
  return ADBC_STATUS_OK;
}

AdbcStatusCode DatabaseInit(AdbcDatabase*, AdbcError*) {
  return ADBC_STATUS_OK;
}

AdbcStatusCode ConnectionNew(AdbcConnection* connection, AdbcError*) {
  connection->private_data = Make<State>();
  return ADBC_STATUS_OK;
}

AdbcStatusCode ConnectionInit(AdbcConnection* connection,
                              AdbcDatabase* database, AdbcError*) {
  *static_cast<State*>(connection->private_data) =
    *static_cast<State*>(database->private_data);
  return ADBC_STATUS_OK;
}

AdbcStatusCode StatementNew(AdbcConnection* connection,
                            AdbcStatement* statement, AdbcError*) {
  statement->private_data = Make<State>();
  *static_cast<State*>(statement->private_data) =
    *static_cast<State*>(connection->private_data);
  return ADBC_STATUS_OK;
}

AdbcStatusCode StatementSetSqlQuery(AdbcStatement* statement, const char* query,
                                    AdbcError* error) {
  auto& state = *static_cast<State*>(statement->private_data);
  const char* digits = std::strpbrk(query, "0123456789");
  if (!digits) {
    return Fail(error, "the test driver takes a row count as its query");
  }
  state.rows = 0;
  for (; *digits >= '0' && *digits <= '9'; ++digits) {
    state.rows = state.rows * 10 + (*digits - '0');
  }
  return ADBC_STATUS_OK;
}

AdbcStatusCode StatementExecuteQuery(AdbcStatement* statement,
                                     ArrowArrayStream* out, int64_t*,
                                     AdbcError*) {
  auto* state = Make<State>();
  *state = *static_cast<State*>(statement->private_data);
  *out = {};
  out->get_schema = GetSchema;
  out->get_next = GetNext;
  out->get_last_error = [](ArrowArrayStream*) -> const char* {
    return nullptr;
  };
  out->release = [](ArrowArrayStream* self) {
    std::free(self->private_data);
    self->release = nullptr;
  };
  out->private_data = state;
  return ADBC_STATUS_OK;
}

}  // namespace

extern "C" __attribute__((visibility("default"))) AdbcStatusCode
AdbcDriverInit(int version, void* raw_driver, AdbcError* error) {
  if (version != ADBC_VERSION_1_0_0) {
    Fail(error, "the test driver speaks ADBC 1.0.0");
    return ADBC_STATUS_NOT_IMPLEMENTED;
  }
  auto& driver = *static_cast<AdbcDriver*>(raw_driver);
  driver.release = [](AdbcDriver* self, AdbcError*) -> AdbcStatusCode {
    self->release = nullptr;
    return ADBC_STATUS_OK;
  };
  driver.DatabaseNew = DatabaseNew;
  driver.DatabaseSetOption = DatabaseSetOption;
  driver.DatabaseInit = DatabaseInit;
  driver.DatabaseRelease = Release<AdbcDatabase>;
  driver.ConnectionNew = ConnectionNew;
  driver.ConnectionInit = ConnectionInit;
  driver.ConnectionRelease = Release<AdbcConnection>;
  driver.StatementNew = StatementNew;
  driver.StatementSetSqlQuery = StatementSetSqlQuery;
  driver.StatementExecuteQuery = StatementExecuteQuery;
  driver.StatementRelease = Release<AdbcStatement>;
  return ADBC_STATUS_OK;
}

}  // namespace sdb::test
