from __future__ import annotations

import logging
from pathlib import Path

from murfey.client.instance_environment import (
    MurfeyInstanceEnvironment,
    global_env_lock,
)
from murfey.util import secure_path
from murfey.util.client import capture_get, capture_post

logger = logging.getLogger("murfey.client.destinations")


def find_longest_data_directory(
    match_path: Path, data_directories: list[str] | list[Path]
) -> tuple[Path | None, Path | None]:
    """
    Determine the longest path in the data_directories list
    which the match path is relative to
    """
    base_dir: Path | None = None
    mid_dir: Path | None = None
    for dd in data_directories:
        dd_base = Path(dd).absolute()
        if match_path.absolute().is_relative_to(dd_base) and len(dd_base.parts) > (
            len(base_dir.parts) if base_dir else 0
        ):
            base_dir = dd_base
            mid_dir = match_path.absolute().relative_to(Path(base_dir)).parent
    return base_dir, mid_dir


def determine_default_destination(
    visit: str,
    source: Path,
    destination: str,
    environment: MurfeyInstanceEnvironment,
    token: str,
    dir_depth: int = 0,  # 0: current directory, 1: include 1 parent, etc.
    extra_directory: str = "",
    use_suggested_path: bool = True,
    touch: bool = False,
) -> str:
    """
    Constructs the path relative to the Rsync module to transfer files to.

    Parameters
    ----------
    visit: str
        The visit name (e.g. "cm12345-6").
    source: Path
        The full directory path on the source to construct a destination folder for.
    destination: str
        The path relative to the Rsync module that all visits are transferred to. The
        rest of the relative destination path is constructed and appended to this.
    environment: MurfeyInstanceEnvironment
        The MurfeyInstanceEnvironment class that stores session information.
    token: str
        The bearer token to forward along with requests.
    dir_depth: int
        The number of directory levels from the source path to append to the default
        destination. The default value of 0 appends only the current directory, while 1
        includes 1 parent directory, and so on.
    extra_directory: str
        An additional directory level to append to the destination.
    use_suggessted_path: bool
        This enables the default logic used to construct the destination paths for the
        TEM, SXT, and cryo-SIM workflows. When enabled, files on the source side will
        be transferred to 'raw...' folders on the destination, while metadata folders
        will be renamed and nested under their corresponding 'raw...' folders.
    touch: bool
        Toggles whether to ensure the folder is created on the destination side. Used
        only when 'use_suggested_path' is True.
    """

    if not destination or not visit:
        raise ValueError(f"No destination ({destination}) or visit ({visit}) supplied")
    machine_data = capture_get(
        base_url=str(environment.url.geturl()),
        router_name="session_control.router",
        function_name="machine_info_by_instrument",
        token=token,
        instrument_name=environment.instrument_name,
    ).json()
    base_path, mid_path = find_longest_data_directory(
        source, machine_data.get("data_directories", [])
    )
    if not base_path:
        raise ValueError(f"No data directory found for {source}")
    if source.absolute() == base_path.absolute():
        raise ValueError(
            f"Source is the same as the base path {secure_path(source.absolute())}"
        )

    _default = f"{destination}/{visit}/{'/'.join(source.parts[-(dir_depth + 1) :])}"
    if use_suggested_path:
        with global_env_lock:
            if source.name == "Images-Disc1":
                source_name = source.parent.name
            elif source.name.startswith("Sample"):
                source_name = f"{source.parent.name}_{source.name}"
            else:
                source_name = source.name
            if environment.destination_registry.get(source_name):
                _default = environment.destination_registry[source_name]
            else:
                suggested_path_response = capture_post(
                    base_url=str(environment.url.geturl()),
                    router_name="file_io_instrument.router",
                    function_name="suggest_path",
                    token=token,
                    instrument_name=environment.instrument_name,
                    visit_name=visit,
                    session_id=environment.murfey_session,
                    data={
                        "base_path": f"{destination}/{visit}/raw",
                        "touch": touch,
                        "extra_directory": extra_directory,
                    },
                )
                if suggested_path_response is None:
                    raise RuntimeError("Murfey server is unreachable")
                _default = suggested_path_response.json().get("suggested_path")
                environment.destination_registry[source_name] = _default
    return (
        _default + f"/{extra_directory}"
        if not _default.endswith("/")
        else _default + f"{extra_directory}"
    )
