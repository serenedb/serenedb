add_library(
    database_connector
    STATIC
    pushdown.cpp
    sql_session.cpp
    sql_statement.cpp
    sql_writer.cpp
)
target_link_libraries(database_connector PUBLIC iresearch)
