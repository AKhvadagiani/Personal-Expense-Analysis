"""Discover Sparkasse PDFs and submit one Prefect run per new filename."""
import argparse
import asyncio
from contextlib import closing
from hashlib import sha256
import logging
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from urllib.error import URLError
from urllib.request import urlopen
from uuid import UUID, uuid4

from prefect import flow, get_run_logger
from prefect.assets import materialize
from prefect.cache_policies import NO_CACHE
from prefect.deployments import arun_deployment
from prefect.runner import Runner
from prefect.settings import PREFECT_API_URL, temporary_settings

from parsers.sparkasse_parser import (
    DEFAULT_DATABASE,
    DEFAULT_DIRECTORY,
    SparkasseParser,
    create_expense_tables,
    write_expenses,
)

SCAN_SECONDS = 5
LOGGER = logging.getLogger(__name__)
LOCAL_API = 'http://127.0.0.1:4200/api'


def pending_pdfs(directory: Path, database: Path) -> list[Path]:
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
                    )
                }
    return [
        pdf for pdf in sorted(directory.iterdir())
        if pdf.suffix.lower() == '.pdf' and pdf.name not in imported_names and pdf.is_file()
    ]


@materialize(
    'sqlite://expenses.sqlite/sparkasse_tranasctions',
    cache_policy=NO_CACHE,
)
def import_statement(pdf: Path, database: Path) -> int:
    frame = SparkasseParser().parse_pdf(pdf)
    return write_expenses(frame, pdf, database, match_filename=True)


@flow(name='sparkasse-import', flow_run_name='{filename}')
def import_sparkasse(
    filename: str, directory: Path = DEFAULT_DIRECTORY, database: Path = DEFAULT_DATABASE
) -> int:
    """Import one filename partition into SQLite."""
    if Path(filename).name != filename or Path(filename).suffix.lower() != '.pdf':
        raise ValueError('Provide a PDF filename from the Sparkasse inbox')
    pdf = directory / filename
    if pdf not in pending_pdfs(directory, database):
        get_run_logger().info('No pending PDF for %s', filename)
        return 0
    rows = import_statement(pdf, database)
    get_run_logger().info('Imported %s rows from %s', rows, filename)
    return rows


async def watch_pdfs(deployment_id: UUID, directory: Path, database: Path) -> None:
    # A fresh watcher can replay the same filenames after a database reset.
    session_id = uuid4().hex
    attempted = {}
    while True:
        try:
            pending = pending_pdfs(directory, database)
            attempted = {pdf: signature for pdf, signature in attempted.items() if pdf in pending}
            for pdf in pending:
                try:
                    info = pdf.stat()
                except FileNotFoundError:
                    continue
                signature = (info.st_size, info.st_mtime_ns)
                if attempted.get(pdf) == signature or time.time_ns() - info.st_mtime_ns < SCAN_SECONDS * 10**9:
                    continue
                run = await arun_deployment(
                    deployment_id,
                    parameters={'filename': pdf.name, 'directory': str(directory), 'database': str(database)},
                    idempotency_key=sha256(
                        repr((session_id, pdf.name, signature)).encode()
                    ).hexdigest(),
                    poll_interval=2,
                )
                attempted[pdf] = signature
                LOGGER.info('Finished %s with state %s', pdf.name, run.state_name)
        except Exception:
            LOGGER.exception('Sparkasse sensor could not submit a run')
        await asyncio.sleep(SCAN_SECONDS)


async def serve_sensor(
    directory: Path = DEFAULT_DIRECTORY, database: Path = DEFAULT_DATABASE
) -> None:
    if database.is_file():
        with closing(sqlite3.connect(database)) as connection, connection:
            connection.execute('BEGIN IMMEDIATE')
            create_expense_tables(connection)
    runner = Runner(name='sparkasse-sensor', limit=1)
    deployment_id = await runner.add_flow(
        import_sparkasse, name='watch-folder', schedules=[], paused=False, concurrency_limit=1
    )
    LOGGER.info('Watching %s for new PDFs', directory)
    sensor = asyncio.create_task(watch_pdfs(deployment_id, directory, database))
    try:
        await runner.start()
    finally:
        sensor.cancel()
        await asyncio.gather(sensor, return_exceptions=True)


def local_server_ready() -> bool:
    try:
        with urlopen(f'{LOCAL_API}/health', timeout=1) as response:
            return response.read().strip() == b'true'
    except (URLError, TimeoutError):
        return False


def start_local_prefect() -> None:
    server = None
    try:
        if not local_server_ready():
            server = subprocess.Popen(
                [sys.executable, '-m', 'prefect', 'server', 'start',
                 '--host', '127.0.0.1', '--port', '4200'],
                env={**os.environ, 'PREFECT_API_URL': LOCAL_API},
            )
            deadline = time.monotonic() + 45
            while not local_server_ready():
                if server.poll() is not None:
                    raise RuntimeError(f'Prefect server exited with status {server.returncode}')
                if time.monotonic() >= deadline:
                    raise RuntimeError('Prefect server did not become ready on port 4200')
                time.sleep(0.25)
        with temporary_settings(updates={PREFECT_API_URL: LOCAL_API}):
            asyncio.run(serve_sensor())
    except KeyboardInterrupt:
        pass
    finally:
        if server is not None and server.poll() is None:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument('--once', action='store_true', help='Run a single folder scan')
    options.add_argument('--start-server', action='store_true', help='Start the local server and sensor')
    args = parser.parse_args()
    if args.once:
        failed = [
            pdf.name for pdf in pending_pdfs(DEFAULT_DIRECTORY, DEFAULT_DATABASE)
            if not import_sparkasse(pdf.name, return_state=True).is_completed()
        ]
        if failed:
            parser.exit(1, f'Could not import: {", ".join(failed)}\n')
    else:
        logging.basicConfig(level=logging.INFO, format='%(message)s')
        if args.start_server:
            start_local_prefect()
        else:
            asyncio.run(serve_sensor())
