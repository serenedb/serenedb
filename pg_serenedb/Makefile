MODULE_big = pg_serenedb
OBJS = pg_serenedb.o inverted.o sync.o $(if $(filter no,$(with_local)),no_local.o,local.o)
EXTENSION = pg_serenedb
DATA = pg_serenedb--1.0.sql

PG_CONFIG = pg_config
PG_CPPFLAGS = -I$(shell $(PG_CONFIG) --includedir)
SHLIB_LINK = -lpq
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
