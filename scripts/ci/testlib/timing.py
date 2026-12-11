import json
from pathlib import Path

TYPICAL_MIN_UNITS = 20


def kind(unit_id):
    return unit_id.split(":", 1)[0], unit_id.endswith("_slow")


class Timing:
    def __init__(self, units=None, priors=None):
        self.units = dict(units or {})
        self.priors = dict(priors or {})
        sums = {}
        for unit_id, seconds in self.units.items():
            total, count = sums.get(kind(unit_id), (0.0, 0))
            sums[kind(unit_id)] = (total + seconds, count + 1)
        self.kinds = {k: total / count for k, (total, count) in sums.items() if count >= TYPICAL_MIN_UNITS}

    @classmethod
    def load(cls, path):
        if not path:
            return cls()
        p = Path(path)
        if not p.is_file():
            return cls()
        data = json.loads(p.read_text())
        return cls(data.get("units", {}), data.get("priors", {}))

    def expect(self, unit_id):
        return self.units.get(unit_id, self.priors.get(unit_id))

    def measured(self, unit_id):
        return unit_id in self.units

    def typical(self, unit_id):
        return self.kinds.get(kind(unit_id))
