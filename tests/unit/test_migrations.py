"""Migrations keep the previous release working.

During a deploy, the previous release keeps running against the migrated database: CI migrates
first, and the old instance serves until the new one is up. So a migration may add to the
schema, but anything that removes, renames or tightens what the previous release uses must wait
for a later release, once no running code needs it: expand first, contract later.

This test reads what each migration's upgrade() runs, the functions of the same file that it
calls included, and flags such operations. A migration that needs one anyway must say why it is
safe, in a module-level string named safe_for_previous_release, which a reviewer then reads. The
check knows Alembic's operations; it cannot judge raw SQL, so raw SQL that creates, alters, drops
or renames needs the same statement.

It reads code, so it is a lint, not a proof: it cannot see functions of other modules, SQL built
at run time or kept in a variable, or a change of meaning such as a new default value. Running
the previous release's tests against the migrated schema would.
"""

import ast
import re
import textwrap
from pathlib import Path

import pytest
from alembic.script import ScriptDirectory

MIGRATIONS = Path(__file__).resolve().parents[2] / "alembic"
# The first migration written after milestone 5.2 let the previous release run against a newer
# schema. The four before it break that rule: 0004, for one, makes producer_id required. Every
# migration after it is checked, found through Alembic's chain of revisions rather than by file
# name: `alembic revision` names the file after a random revision ID unless given --rev-id.
CHECKED_FROM = "0005"
STATEMENT = "safe_for_previous_release"

REMOVING = {
    "drop_table": "drops a table",
    "drop_column": "drops a column",
    "drop_index": "drops an index",
    "drop_constraint": "drops a constraint",
    "rename_table": "renames a table",
}
# Rules that the previous release's writes may break.
TIGHTENING = {
    "create_unique_constraint": "adds a unique constraint",
    "create_check_constraint": "adds a check constraint",
    "create_foreign_key": "adds a foreign key",
    "create_primary_key": "adds a primary key",
    "create_exclude_constraint": "adds an exclusion constraint",
}
RAW_DDL = re.compile(r"\b(create|alter|drop|rename)\b", re.IGNORECASE)


def keyword(call: ast.Call, name: str) -> ast.expr | None:
    return next((given.value for given in call.keywords if given.arg == name), None)


def is_constant(node: ast.expr | None, value: object) -> bool:
    return isinstance(node, ast.Constant) and node.value is value


def called(call: ast.Call) -> str:
    function = call.func
    if isinstance(function, ast.Attribute):
        return function.attr
    return function.id if isinstance(function, ast.Name) else ""


def requires_a_value(column: ast.Call) -> bool:
    """A Column that every INSERT must fill: NOT NULL, with no default on the server."""
    required = is_constant(keyword(column, "nullable"), False) or is_constant(
        keyword(column, "primary_key"), True
    )
    default = keyword(column, "server_default")
    return required and (default is None or is_constant(default, None))


def breaks_previous_release(call: ast.Call) -> str | None:
    """How this operation would break the previous release, or None if it would not."""
    name = called(call)
    if name in REMOVING:
        return REMOVING[name]
    if name in TIGHTENING:
        return TIGHTENING[name]
    if name == "create_index" and is_constant(keyword(call, "unique"), True):
        return "adds a unique index"
    if name == "alter_column":
        if keyword(call, "new_column_name") is not None:
            return "renames a column"
        if keyword(call, "type_") is not None:
            return "changes a column's type"
        if is_constant(keyword(call, "nullable"), False):
            return "makes a column NOT NULL"
        # None removes the default; Alembic's own default, False, leaves it alone. The previous
        # release's inserts leave such columns out, and rely on the default.
        if is_constant(keyword(call, "server_default"), None):
            return "removes a column's server default"
    if name == "add_column":
        given = [*call.args, *(kw.value for kw in call.keywords if kw.arg == "column")]
        columns = [
            node for node in given if isinstance(node, ast.Call) and called(node) == "Column"
        ]
        if any(requires_a_value(column) for column in columns):
            return "adds a NOT NULL column without a server default"
    if name == "execute":
        texts = [
            node.value
            for node in ast.walk(call)
            if isinstance(node, ast.Constant) and isinstance(node.value, str)
        ]
        if any(RAW_DDL.search(text) for text in texts):
            return "runs SQL that creates, alters, drops or renames, which this check cannot judge"
    return None


def says_why_it_is_safe(tree: ast.Module) -> bool:
    for node in tree.body:
        targets = node.targets if isinstance(node, ast.Assign) else []
        if isinstance(node, ast.AnnAssign):
            targets = [node.target]
        value = getattr(node, "value", None)
        if (
            any(isinstance(target, ast.Name) and target.id == STATEMENT for target in targets)
            and isinstance(value, ast.Constant)
            and isinstance(value.value, str)
            and value.value.strip()
        ):
            return True
    return False


def run_by_upgrade(tree: ast.Module) -> list[ast.FunctionDef]:
    """upgrade(), and the functions of the same file that it calls, directly or through others.
    downgrade() and the functions only it calls are left out: they run only to go back, and
    remove on purpose."""
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    reached: dict[str, ast.FunctionDef] = {}
    waiting = ["upgrade"]
    while waiting:
        name = waiting.pop()
        if name in functions and name not in reached:
            reached[name] = functions[name]
            waiting += [
                called(node) for node in ast.walk(functions[name]) if isinstance(node, ast.Call)
            ]
    return list(reached.values())


def breaking_operations(source: str) -> list[str]:
    """What upgrade() runs that would break the previous release, unless the migration says why
    it is safe."""
    tree = ast.parse(source)
    if says_why_it_is_safe(tree):
        return []
    found = []
    for function in run_by_upgrade(tree):
        for node in ast.walk(function):
            if isinstance(node, ast.Call) and (reason := breaks_previous_release(node)) is not None:
                found.append((node.lineno, f"line {node.lineno}: {called(node)} {reason}"))
    return [problem for _, problem in sorted(found)]


def migrations_from(directory: Path, first: str) -> list[Path]:
    """The files of the migrations from `first` to the newest, whatever they are called."""
    scripts = ScriptDirectory(str(directory)).iterate_revisions("heads", first, inclusive=True)
    return sorted(Path(script.path) for script in scripts)


@pytest.mark.parametrize(
    "migration",
    migrations_from(MIGRATIONS, CHECKED_FROM),
    ids=lambda path: path.stem.split("_")[0],
)
def test_every_migration_keeps_the_previous_release_working(migration: Path):
    problems = breaking_operations(migration.read_text())

    if problems:
        pytest.fail(
            f"{migration.name} would break the previous release, which keeps running during a "
            "deploy:\n"
            + "".join(f"  {problem}\n" for problem in problems)
            + "Add first, and remove, rename or tighten only in a later release, once no running "
            "code needs the old shape. Such a migration must say why it is safe, in a "
            f"module-level string named {STATEMENT}. See ARCHITECTURE.md, Deployment.",
            pytrace=False,
        )


def migration(
    upgrade: str,
    statement: str | None = None,
    *,
    functions: str = "",
    downgrade: str = 'op.drop_table("things")',
) -> str:
    """A migration file around the given body of upgrade(), after any other functions, with a
    downgrade() that removes."""
    lines = ["import sqlalchemy as sa", "from alembic import op", ""]
    if statement is not None:
        lines.append(f"{STATEMENT} = {statement!r}")
    lines += ["", functions, "def upgrade() -> None:", textwrap.indent(upgrade, "    "), ""]
    lines += ["def downgrade() -> None:", textwrap.indent(downgrade, "    ")]
    return "\n".join(lines)


@pytest.mark.parametrize(
    ("upgrade", "reason"),
    [
        ('op.drop_table("api_keys")', "drops a table"),
        ('op.drop_column("deliveries", "event_type")', "drops a column"),
        ('op.drop_index("ix_deliveries_due", table_name="deliveries")', "drops an index"),
        ('op.drop_constraint("uq_x", "deliveries", type_="unique")', "drops a constraint"),
        ('op.rename_table("deliveries", "jobs")', "renames a table"),
        ('op.alter_column("deliveries", "event_type", new_column_name="type")', "renames a column"),
        ('op.alter_column("deliveries", "event_type", type_=sa.Text())', "changes a column's type"),
        ('op.alter_column("deliveries", "producer_id", nullable=False)', "makes a column NOT NULL"),
        (
            'op.alter_column("deliveries", "attempt_base", server_default=None)',
            "removes a column's server default",
        ),
        (
            'op.add_column("deliveries", sa.Column("region", sa.String(), nullable=False))',
            "adds a NOT NULL column without a server default",
        ),
        (
            'with op.batch_alter_table("deliveries") as batch_op:\n'
            '    batch_op.drop_column("event_type")',
            "drops a column",
        ),
        ('op.create_unique_constraint("uq_x", "deliveries", ["event_type"])', "adds a unique"),
        ('op.create_check_constraint("ck_x", "deliveries", "attempt_count < 9")', "adds a check"),
        (
            'op.create_foreign_key("fk_x", "deliveries", "producers", ["producer_id"], ["id"])',
            "adds a foreign key",
        ),
        ('op.create_index("ix_x", "deliveries", ["event_type"], unique=True)', "unique index"),
        ('op.execute("ALTER TABLE deliveries DROP COLUMN event_type")', "runs SQL"),
        ('op.execute(sa.text("alter table deliveries rename column a to b"))', "runs SQL"),
        ('op.execute("CREATE UNIQUE INDEX ix_x ON deliveries (event_type)")', "runs SQL"),
    ],
)
def test_an_operation_that_breaks_the_previous_release_is_flagged(upgrade, reason):
    [problem] = breaking_operations(migration(upgrade))

    assert reason in problem


def test_the_functions_upgrade_calls_are_read_too():
    functions = (
        "def drop_old_columns() -> None:\n"
        '    op.drop_column("deliveries", "event_type")\n'
        "\n"
        "def tidy_up() -> None:\n"
        "    drop_old_columns()\n"
    )

    [problem] = breaking_operations(migration("tidy_up()", functions=functions))

    # Line 6 is in drop_old_columns(), which upgrade() reaches through tidy_up().
    assert problem == "line 6: drop_column drops a column"
    # Called by downgrade() alone, which removes on purpose, they are not read.
    add = 'op.add_column("deliveries", sa.Column("region", sa.String()))'
    assert breaking_operations(migration(add, functions=functions, downgrade="tidy_up()")) == []


def test_a_migration_is_found_whatever_its_file_is_called(tmp_path):
    versions = tmp_path / "versions"
    versions.mkdir()
    (versions / "0005_numbered.py").write_text('revision = "0005"\ndown_revision = None\n')
    # As `alembic revision -m "..."` names it, without --rev-id.
    (versions / "9657bd605113_drop_the_event_type.py").write_text(
        'revision = "9657bd605113"\ndown_revision = "0005"\n'
    )

    found = migrations_from(tmp_path, "0005")

    assert [path.name for path in found] == [
        "0005_numbered.py",
        "9657bd605113_drop_the_event_type.py",
    ]


@pytest.mark.parametrize(
    "upgrade",
    [
        'op.create_table("things", sa.Column("id", sa.Integer(), primary_key=True))',
        'op.add_column("deliveries", sa.Column("region", sa.String(), nullable=True))',
        'op.add_column("deliveries", sa.Column("tries", sa.Integer(), server_default="0", '
        "nullable=False))",
        'op.create_index("ix_x", "deliveries", ["event_type"])',
        'op.alter_column("deliveries", "event_type", nullable=True)',
        'op.alter_column("deliveries", "region", server_default="eu")',
        "op.execute(\"UPDATE deliveries SET region = 'eu' WHERE region IS NULL\")",
    ],
)
def test_an_operation_that_only_adds_passes(upgrade):
    # downgrade() drops a table: going back removes on purpose, and is not checked.
    assert breaking_operations(migration(upgrade)) == []


def test_a_breaking_operation_passes_with_a_statement_of_why_it_is_safe():
    drop = 'op.drop_column("deliveries", "region")'

    assert breaking_operations(migration(drop, "unused since 0.6.0, the oldest running")) == []
    assert breaking_operations(migration(drop, "  ")) != []
