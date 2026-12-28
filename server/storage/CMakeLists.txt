target_sources(
    sereneserver
    PRIVATE storage.cpp backup/pins.cpp maintenance/merge_executor.cpp
)
