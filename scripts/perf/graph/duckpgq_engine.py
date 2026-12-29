import threading

import duckdb

from common import TimedOut, directory_size, drive


class DuckPgq:
    def __init__(self, args):
        self.args = args
        self.path = args.work / "graph.duckdb"
        self.conn = None
        self.open()

    def open(self):
        self.conn = duckdb.connect(str(self.path))
        self.conn.execute("INSTALL duckpgq FROM community")
        self.conn.execute("LOAD duckpgq")
        self.conn.execute("SET active_grammar_extensions = ['duckpgq']")
        self.conn.execute(f"SET memory_limit = '{self.args.memory * 3 // 4}GB'")

    def describe(self):
        (extension,) = self.conn.execute(
            "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'duckpgq'").fetchall()[0]
        return {"version": f"DuckDB {duckdb.__version__}, duckpgq {extension}"}

    def load(self):
        for statement in self.args.statements:
            self.conn.execute(statement)
        self.conn.execute("CHECKPOINT")

    def restart(self):
        self.close()
        self.open()

    def size(self):
        return directory_size(self.args.work)

    def execute(self, statement):
        timer = threading.Timer(self.args.timeout, self.conn.interrupt)
        timer.start()
        try:
            result = self.conn.execute(statement)
            return [column[0] for column in result.description or ()], result.fetchall()
        except duckdb.InterruptException as e:
            raise TimedOut from e
        finally:
            timer.cancel()

    def recover(self):
        pass

    def close(self):
        if self.conn:
            self.conn.close()
            self.conn = None


if __name__ == "__main__":
    drive(DuckPgq)
