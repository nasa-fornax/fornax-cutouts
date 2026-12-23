from click.testing import CliRunner

from fornax_cutouts import __version__
from fornax_cutouts.cli import cli
from fornax_cutouts.constants import VALID_QUEUES


def test_version_flag():
    runner = CliRunner()
    result = runner.invoke(cli, ["--version"])
    assert result.exit_code == 0
    assert result.output.strip() == f"fornax-cutouts, version {__version__}"


def test_version_short_flag():
    runner = CliRunner()
    result = runner.invoke(cli, ["-V"])
    assert result.exit_code == 0
    assert __version__ in result.output


def test_worker_default_queues_include_all_valid_queues(monkeypatch):
    captured = {}

    def fake_worker_main(args):
        captured["args"] = args

    monkeypatch.setattr("fornax_cutouts.app.celery_app.celery_app.worker_main", fake_worker_main)
    result = CliRunner().invoke(cli, ["worker"])
    assert result.exit_code == 0
    assert f"--queues={','.join(VALID_QUEUES)}" in captured["args"]
    assert "large_cutouts" in VALID_QUEUES


def test_worker_rejects_invalid_queue():
    result = CliRunner().invoke(cli, ["worker", "-Q", "cutouts,not_a_queue"])
    assert result.exit_code != 0
    assert "Invalid queue: not_a_queue" in result.output
