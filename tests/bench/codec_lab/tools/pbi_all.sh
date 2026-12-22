#!/usr/bin/env bash
cd /home/mbkkt/data/codec/raw/publicbi
ls *.csv.bz2 | sed 's/\.csv\.bz2$//' | xargs -P 12 -I{} sh -c '/home/mbkkt/data/codec/tools/pbi_one.sh {} > tmp/{}.log 2>&1 && echo "ok {} $(cat tmp/{}.log | tr "\n" " ")" || echo "FAIL {} $(tail -3 tmp/{}.log | tr "\n" " ")"'
