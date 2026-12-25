import re

FACTOR = re.compile(r"(\d+(\.\d*)?|\.\d+)")


def scale_factor(scale):
    if not FACTOR.fullmatch(str(scale)):
        return None
    value = float(scale)
    return value if value > 0 else None
