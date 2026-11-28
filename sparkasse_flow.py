"""Poll the Sparkasse inbox and materialize the SQLite transactions asset."""
import argparse
from contextlib import closing
from pathlib import Path
import sqlite3

from prefect import flow, get_run_logger
from prefect.assets import materialize
from prefect.cache_policies import NO_CACHE

from parsers.sparkasse_parser import (
    DEFAULT_DATABASE,
    DEFAULT_DIRECTORY,
    SparkasseParser,
    write_expenses,
)


@materialize(
    'sqlite://expenses.sqlite/sparkasse_tranasctions',
    cache_policy=NO_CACHE,
)
def import_statement(pdf: Path, database: Path) -> int:
    frame = SparkasseParser().parse_pdf(pdf)
    return write_expenses(frame, pdf, database, match_filename=True)


@flow(name='sparkasse-import')
def import_sparkasse(
    directory: Path = DEFAULT_DIRECTORY, database: Path = DEFAULT_DATABASE
) -> None:
    """Import each PDF whose filename is absent from the SQLite import ledger."""
    logger = get_run_logger()
    imported_names = set()
    if database.is_file():
        with closing(sqlite3.connect(f'{database.resolve().as_uri()}?mode=ro', uri=True)) as connection:
            if connection.execute("""
                SELECT 1 FROM sqlite_schema
                WHERE type = 'table' AND name = 'sparkasse_imports'
            """).fetchone():
                imported_names = {
                    name for (name,) in connection.execute(
                        'SELECT source_file FROM sparkasse_imports'
                    ).fetchall()
                }

    failures = []
    for pdf in sorted(directory.iterdir()):
        if pdf.suffix.lower() != '.pdf' or not pdf.is_file() or pdf.name in imported_names:
            continue
        state = import_statement(pdf, database, return_state=True)
        if state.is_completed():
            logger.info('Imported %s rows from %s', state.result(), pdf.name)
        else:
            failures.append(pdf.name)

    if failures:
        raise RuntimeError(f'Could not import: {", ".join(failures)}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--once', action='store_true', help='Run a single folder scan')
    if parser.parse_args().once:
        import_sparkasse()
    else:
        import_sparkasse.serve(name='watch-folder', interval=60, global_limit=1)
