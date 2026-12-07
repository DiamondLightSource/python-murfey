from __future__ import annotations

import logging
import os
import threading
import time
from pathlib import Path
from typing import List

from murfey.util.client import Observer

log = logging.getLogger("murfey.client.watchdir_multigrid")


class MultigridDirWatcher(Observer):
    def __init__(
        self,
        path: str | os.PathLike,
        machine_config: dict,
    ):
        super().__init__()
        self._basepath = Path(path)
        self._machine_config = machine_config
        self._seen_dirs: List[Path] = []
        self.thread = threading.Thread(
            name=f"MultigridDirWatcher {self._basepath}",
            target=self._process_in_thread,
            daemon=True,
        )
        # Toggleable settings
        self._analyse = True
        self._stopping = False

    def start(self):
        if self.thread.is_alive():
            raise RuntimeError("DirWatcher already running")
        log.info(f"MultigridDirWatcher thread starting for {self}")
        self.thread.start()

    def request_stop(self):
        self._stopping = True
        self._halt_thread = True

    def stop(self):
        log.debug("MultigridDirWatcher thread stop requested")
        self._stopping = True
        self._halt_thread = True
        if self.thread.is_alive():
            self.thread.join()
        log.debug("MultigridDirWatcher thread stop completed")

    def _handle_metadata(self, directory: Path, extra_directory: str, limited=True):
        """
        Handles all unknown directories in the visit folder
        These are transferred into a raw folder as subdirectories
        named using "extra_directory"
        For SPA and Tomo this is metadata, for SXT this will be both metadata and data
        """
        self.notify(
            directory,
            extra_directory=extra_directory,
            analyse=self._analyse,
            limited=limited,
            tag="metadata",
        )
        self._seen_dirs.append(directory)

    def _handle_fractions(self, directory: Path):
        processing_started = False
        if directory.is_dir() and directory not in self._seen_dirs:
            # Check contents, and skip .gain files written by EPU
            directory_children = [d for d in directory.iterdir() if d.suffix != ".gain"]
            for d02 in directory_children:
                # Transfer each Images-Disc folder as a separate rsyncer
                if d02.name.startswith("Images-Disc") and d02 not in self._seen_dirs:
                    self.notify(
                        d02,
                        remove_files=True,
                        analyse=self._analyse,
                        tag="fractions",
                    )
                    self._seen_dirs.append(d02)
                processing_started = d02 in self._seen_dirs
            if not processing_started and directory_children:
                # Tomography case of full directory transfer if no Images-Disc1
                self.notify(
                    directory,
                    analyse=self._analyse,
                    tag="fractions",
                )
                self._seen_dirs.append(directory)

    def _process_in_thread(self):
        """
        Class function that will be called by executed by the '_thread' attribute.
        It will run '_process' continuously until '_stopping' is set to True, upon
        which it will inform its listeners that it is done.

        """
        while not self._stopping:
            self._process()
            time.sleep(15)
        self.notify(final=True)

    def _process(self):
        """
        Helper function that will watch the directory assigned to the class for the
        appearance of new folders. It will then notify its listeners to start file
        watcher, transfer and analysis threads based on how the following keys are
        configured in the machine config:
            - create_directories
            - analyse_created_directories
            - analyse_created_subdirectories
            - single_data_directory
        """
        for d in self._basepath.glob("*"):
            if d.name.startswith("New folder"):
                self._seen_dirs.append(d)
            elif d.name in self._machine_config["create_directories"]:
                if (
                    d.is_dir()
                    and d.name in self._machine_config["analyse_created_subdirectories"]
                ):
                    # Process sub-directories and mark as seen
                    for sd in d.glob("*"):
                        if sd.is_dir() and sd not in self._seen_dirs:
                            self.notify(
                                sd,
                                dir_depth=1,
                                use_suggested_path=False,
                                analyse=self._analyse,
                                tag=d.name,
                            )
                            self._seen_dirs.append(sd)
                elif d.is_dir() and d not in self._seen_dirs:
                    # Process directory and mark as seen
                    self.notify(
                        d,
                        use_suggested_path=False,
                        analyse=(
                            (
                                d.name
                                in self._machine_config["analyse_created_directories"]
                            )
                            if self._analyse
                            else False
                        ),
                        tag=d.name,
                    )
                    self._seen_dirs.append(d)
            else:
                # hack for tomo multigrid metadata structure
                sample_dirs = list(d.glob("Sample*"))
                if d.is_dir() and len(sample_dirs):
                    for sample in sample_dirs:
                        if (sample / "Session.dm").is_file():
                            # Transfer only folders where a tomo session exists
                            if sample not in self._seen_dirs:
                                self._handle_metadata(
                                    sample,
                                    extra_directory=f"metadata_{sample.parent.name}_{sample.name}",
                                )
                            self._handle_fractions(
                                sample.parent.parent.parent
                                / f"{sample.parent.name}_{sample.name}",
                            )

                elif self._machine_config["single_data_directory"]:
                    if d.is_dir() and d not in self._seen_dirs:
                        self._handle_metadata(
                            d, extra_directory=f"{d.name}", limited=False
                        )

                else:
                    if d.is_dir() and d not in self._seen_dirs:
                        self._handle_metadata(d, extra_directory=f"metadata_{d.name}")
                    self._handle_fractions(d.parent.parent / d.name)
