"""evaluate.py <probe dir> <tries>: what parts.py has printed"""
import sys

print(open(f"{sys.argv[1]}/parts.txt").read())
