import importlib

from common import TimedOut, directory_size, drive


class Kuzu:
    def __init__(self, args):
        self.args = args
        self.module = importlib.import_module(args.module)
        self.path = args.work / "db"
        self.db = None
        self.conn = None
        self.open()

    def open(self):
        self.db = self.module.Database(str(self.path), buffer_pool_size=self.args.memory * 3 // 4 << 30)
        self.conn = self.module.Connection(self.db)
        self.conn.set_query_timeout(int(self.args.timeout * 1000))

    def describe(self):
        return {"version": self.module.__version__}

    def load(self):
        for statement in self.args.statements:
            self.conn.execute(statement)

    def restart(self):
        self.close()
        self.open()

    def size(self):
        return directory_size(self.args.work)

    def execute(self, statement):
        try:
            result = self.conn.execute(statement)
        except RuntimeError as e:
            if "interrupt" in str(e).lower():
                raise TimedOut from e
            raise
        if isinstance(result, list):
            result = result[-1]
        return result.get_column_names(), result.get_all()

    def recover(self):
        pass

    def close(self):
        if self.conn:
            self.conn.close()
            self.conn = None
        if self.db:
            self.db.close()
            self.db = None


if __name__ == "__main__":
    drive(Kuzu, extra=((("--module",), {"default": "kuzu"}),))
