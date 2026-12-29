import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

from serened import Serened
from testlib.bench import api, pgwire

from common import TimedOut, directory_size, drive, emit

INTEGERS = (20, 21, 23, 26)
FLOATS = (700, 701, 1700)
BOOLEAN = 16
QUERY_CANCELED = "57014"


def value(raw, oid):
    if raw is None:
        return None
    text = raw.decode()
    if oid in INTEGERS:
        return int(text)
    if oid in FLOATS:
        return float(text)
    if oid == BOOLEAN:
        return text == "t"
    return text


class SereneDb:
    def __init__(self, args):
        self.args = args
        self.datadir = args.work / "data"
        self.datadir.mkdir()
        (self.datadir / "pg_hba.conf").write_text(api.TRUST_HBA)
        self.server = Serened(args.serened, datadir=str(self.datadir), extra_args=args.server_arg,
                              log_path=args.work / "serened.log")
        self.conn = None
        self.start(api.LOAD_TIMEOUT)

    def start(self, timeout):
        self.server.start()
        emit("process", pid=self.server.pid())
        self.conn = pgwire.Connection("127.0.0.1", self.server.port, timeout=timeout)

    def stop(self):
        if self.conn:
            self.conn.close()
            self.conn = None
        self.server.graceful_stop(timeout=300)

    def describe(self):
        return {"version": self.conn.query("SELECT version()").text()[0][0]}

    def load(self):
        for statement in self.args.statements:
            self.conn.query(statement)
        api.wait_idle(self.conn)

    def restart(self):
        self.stop()
        self.start(self.args.timeout + 60)
        self.conn.query(f"SET statement_timeout = '{int(self.args.timeout)}s'")

    def size(self):
        return directory_size(self.datadir)

    def execute(self, statement):
        try:
            result = self.conn.query(statement)
        except pgwire.QueryError as e:
            if e.sqlstate == QUERY_CANCELED:
                raise TimedOut from e
            raise
        oids = [oid for _, oid in result.columns]
        return [name for name, _ in result.columns], [[value(v, oid) for v, oid in zip(row, oids)]
                                                      for row in result.rows]

    def recover(self):
        if not self.server.running():
            self.restart()

    def close(self):
        if self.conn:
            self.conn.close()
        self.server.stop(keep_datadir=True)


if __name__ == "__main__":
    drive(SereneDb, extra=((("--serened",), {"required": True}),
                           (("--server-arg",), {"action": "append", "default": []})))
