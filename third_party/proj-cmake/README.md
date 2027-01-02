# Coordinate reference systems

The table behind `iresearch/utils/geo/coordinate_system.hpp`: every system of the EPSG and ESRI registries, and the shifts between their datums and WGS 84. It is generated from the database of [PROJ](https://proj.org), which is released under the MIT License. The definitions themselves are the EPSG Geodetic Parameter Dataset of the International Association of Oil & Gas Producers, used under its [terms](../../resources/licenses/epsg/TERMS), and those of Esri's projection engine, under the [Apache License](../../resources/licenses/esri/LICENSE).

EPSG publishes a new version a few times a year, and every release of PROJ takes the newest one. To update, set `PROJ_VERSION` and the checksum of its sources in the script, then:

```sh
python3 scripts/generate_coordinate_systems.py
```

It builds that release of PROJ into `~/.cache/serenedb-proj/<version>` on first use, in about a minute, so that the tables come out the same on every machine. It prints how many systems there are and how far off the shifts that stand for several steps are at most, and records what the table was made from in [generated_from.txt](../generated_from.txt). Then run `serenedb iresearch-test --gtest_filter='CoordinateSystem*'`, which reads every system back from the texts it is written as, and the tests in `tests/sqllogic/any/pg/geometry/`.
