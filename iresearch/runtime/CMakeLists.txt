target_sources(iresearch PRIVATE files.cpp runtime.cpp)

sdb_unity_sources(
    iresearch
    runtime
    client_context.cpp
    config.cpp
    settings.cpp
    user_settings.cpp
)

sdb_unity_sources(
    iresearch
    runtime_log
    log/logger.cpp
    log/manager.cpp
    log/storage.cpp
    log/type.cpp
)
