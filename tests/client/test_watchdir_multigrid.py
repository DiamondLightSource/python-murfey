from pathlib import Path
from threading import Thread
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from murfey.client.watchdir_multigrid import MultigridDirWatcher


def test_multigrid_watcher_initialises(tmp_path: Path):
    machine_config = {"dummy": "dummy"}
    watcher = MultigridDirWatcher(
        path=tmp_path,
        machine_config=machine_config,
    )
    assert watcher._basepath == tmp_path
    assert watcher._machine_config == machine_config
    assert watcher._seen_dirs == []
    assert isinstance(watcher.thread, Thread)
    assert watcher.thread.name == f"MultigridDirWatcher {watcher._basepath}"
    assert watcher.thread.daemon
    assert watcher._analyse
    assert not watcher._stopping


@pytest.mark.parametrize(
    "test_params",
    (  # Created directories | Created subdirectories
        (["images", "screenshots"], []),
        ([], ["images", "screenshots"]),
    ),
)
def test_process_analyse_created_dirs_and_subdirs(
    mocker: MockerFixture, tmp_path: Path, test_params: tuple[list[str], list[str]]
):
    # Unpack the test parameters
    analyse_dirs, analyse_subdirs = test_params
    sub_dirs = ["grid_1", "grid_2"]

    # Create parent directories and sub-directories
    for d in analyse_dirs:
        (tmp_path / d).mkdir(parents=True, exist_ok=True)
    for d in analyse_subdirs:
        for sd in sub_dirs:
            (tmp_path / d / sd).mkdir(parents=True, exist_ok=True)

    # Initialise the class
    machine_config = {
        "create_directories": [*analyse_dirs, *analyse_subdirs],
        "analyse_created_directories": analyse_dirs,
        "analyse_created_subdirectories": analyse_subdirs,
    }
    watcher = MultigridDirWatcher(
        path=tmp_path,
        machine_config=machine_config,
    )
    # Patch the 'process' call in the Observer parent class
    mock_notify = MagicMock()
    watcher.notify = mock_notify

    # Run 'process' and check that 'notify' was called correctly
    watcher._process()
    for d in analyse_dirs:
        watcher.notify.assert_any_call(
            tmp_path / d, use_suggested_path=False, analyse=True, tag=d
        )
        assert tmp_path / d in watcher._seen_dirs
    for d in analyse_subdirs:
        for sd in sub_dirs:
            watcher.notify.assert_any_call(
                tmp_path / d / sd,
                dir_depth=1,
                use_suggested_path=False,
                analyse=True,
                tag=d,
            )
            assert tmp_path / d / sd in watcher._seen_dirs
