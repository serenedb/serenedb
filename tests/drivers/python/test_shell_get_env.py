# fmt: off
from shell_harness import ShellTest, shell  # noqa: F401


def test_get_env(shell):
    test = (
        ShellTest(shell)
            .statement("SET default_collation=getenv('DEFAULT_COLLATION');")
            .statement("SELECT CASE WHEN 'a' = 'A' THEN 'same' ELSE 'different' END AS r;")
    )
    test.environment['DEFAULT_COLLATION'] = 'nocase'
    result = test.run()
    result.check_stdout('same')

    test.environment['DEFAULT_COLLATION'] = 'noaccent'
    result = test.run()
    result.check_stdout('different')

def test_get_env_permissions(shell):
    test = (
        ShellTest(shell)
            .statement('SET enable_external_access=false')
            .statement("SELECT getenv('DEFAULT_COLLATION');")
    )
    test.environment['DEFAULT_COLLATION'] = 'nocase'
    result = test.run()
    result.check_stderr('disabled through configuration')

# fmt: on
