import logging
from pathlib import Path
from typing import Optional

import xmltodict

from murfey.client.context import Context, _atlas_destination, _get_source
from murfey.client.instance_environment import MurfeyInstanceEnvironment
from murfey.util.client import capture_post
from murfey.util.spa_metadata import (
    get_grid_square_atlas_positions,
    get_tile_atlas_positions,
)

logger = logging.getLogger("murfey.client.contexts.atlas")


class AtlasContext(Context):
    def __init__(
        self,
        acquisition_software: str,
        basepath: Path,
        machine_config: dict,
        token: str,
    ):
        super().__init__("AtlasContext", acquisition_software, token)
        self._basepath = basepath
        self._machine_config = machine_config

    def post_transfer(
        self,
        transferred_file: Path,
        environment: Optional[MurfeyInstanceEnvironment] = None,
        **kwargs,
    ):
        super().post_transfer(
            transferred_file=transferred_file,
            environment=environment,
            **kwargs,
        )
        if self._acquisition_software == "serialem":
            self.post_transfer_serialem(
                transferred_file, environment=environment, **kwargs
            )
        else:
            self.post_transfer_epu(transferred_file, environment=environment, **kwargs)

    def post_transfer_serialem(
        self,
        transferred_file: Path,
        environment: Optional[MurfeyInstanceEnvironment] = None,
        **kwargs,
    ):
        if environment and transferred_file.suffix == ".mrc":
            source = _get_source(transferred_file, environment)
            if source:
                sample = int(transferred_file.stem.split("slot-")[1])
                transferred_atlas_jpg = _atlas_destination(
                    environment,
                    source,
                    Path(self._machine_config.get("rsync_basepath", "")),
                ) / transferred_file.relative_to(source.parent).with_suffix(".jpg")
                dcg_data = {
                    "experiment_type_id": 44,  # Atlas
                    "tag": str(transferred_file.parent / transferred_file.stem),
                    "atlas_type": "ROI",
                    "atlas": str(transferred_atlas_jpg).replace("//", "/"),
                    "sample": sample,
                    "create_smartem_grid": False,
                    "acquisition_uuid": environment.acquisition_uuid,
                }
                capture_post(
                    base_url=str(environment.url.geturl()),
                    router_name="workflow.router",
                    function_name="register_dc_group",
                    token=self._token,
                    instrument_name=environment.instrument_name,
                    visit_name=environment.visit,
                    session_id=environment.murfey_session,
                    data=dcg_data,
                )
                capture_post(
                    base_url=str(environment.url.geturl()),
                    router_name="session_control.spa_router",
                    function_name="register_atlas",
                    token=self._token,
                    instrument_name=environment.instrument_name,
                    session_id=environment.murfey_session,
                    data={
                        "name": f"{environment.visit}-slot-{sample}",
                        "acquisition_uuid": environment.acquisition_uuid,
                        "register_grid": False,
                        "tag": str(transferred_file.parent / transferred_file.stem),
                        "storage_folder": str(
                            _atlas_destination(
                                environment,
                                source,
                                Path(self._machine_config.get("rsync_basepath", "")),
                            )
                            / "atlas"
                            if source
                            else ""
                        ),
                    },
                )
                logger.info(
                    f"Registered data collection group for atlas {str(transferred_file.stem)!r}"
                )

    def post_transfer_epu(
        self,
        transferred_file: Path,
        environment: Optional[MurfeyInstanceEnvironment] = None,
        **kwargs,
    ):
        if (
            environment
            and "Atlas_" in transferred_file.stem
            and transferred_file.suffix == ".mrc"
        ):
            source = _get_source(transferred_file, environment)
            if source:
                transferred_atlas_name = _atlas_destination(
                    environment,
                    source,
                    Path(self._machine_config.get("rsync_basepath", "")),
                ) / transferred_file.relative_to(source.parent)
                capture_post(
                    base_url=str(environment.url.geturl()),
                    router_name="session_control.spa_router",
                    function_name="make_atlas_jpg",
                    token=self._token,
                    instrument_name=environment.instrument_name,
                    session_id=environment.murfey_session,
                    data={"path": str(transferred_atlas_name).replace("//", "/")},
                )
                logger.info(
                    f"Submitted request to create JPG image of atlas {str(transferred_atlas_name)!r}"
                )
        elif (
            environment
            and "Atlas_" in transferred_file.stem
            and transferred_file.suffix == ".xml"
        ):
            source = _get_source(transferred_file, environment)
            if source:
                atlas_jpg = transferred_file.with_suffix(".jpg")
                transferred_atlas_jpg = _atlas_destination(
                    environment,
                    source,
                    Path(self._machine_config.get("rsync_basepath", "")),
                ) / atlas_jpg.relative_to(source.parent)

                with open(transferred_file, "rb") as atlas_xml:
                    atlas_xml_data = xmltodict.parse(atlas_xml)
                    atlas_original_pixel_size = float(
                        atlas_xml_data["MicroscopeImage"]["SpatialScale"]["pixelSize"][
                            "x"
                        ]["numericValue"]
                    )

                # need to calculate the pixel size of the downscaled image
                atlas_pixel_size = atlas_original_pixel_size * 7.8

                for p in transferred_file.parts:
                    if p.startswith("Sample"):
                        sample = int(p.replace("Sample", ""))
                        break
                else:
                    logger.warning(
                        f"Sample could not be identified for {transferred_file}"
                    )
                    return

                dcg_data = {
                    "experiment_type_id": 44,  # Atlas
                    "tag": str(transferred_file.parent),
                    "atlas_type": "ROI",
                    "atlas": str(transferred_atlas_jpg).replace("//", "/"),
                    "sample": sample,
                    "atlas_pixel_size": atlas_pixel_size,
                    "create_smartem_grid": False,
                }
                capture_post(
                    base_url=str(environment.url.geturl()),
                    router_name="workflow.router",
                    function_name="register_dc_group",
                    token=self._token,
                    instrument_name=environment.instrument_name,
                    visit_name=environment.visit,
                    session_id=environment.murfey_session,
                    data=dcg_data,
                )
                logger.info(
                    f"Registered data collection group for atlas {str(transferred_atlas_jpg)!r}"
                )

        elif environment and transferred_file.name == "Atlas.dm":
            for p in transferred_file.parts:
                if p.startswith("Sample"):
                    sample = int(p.replace("Sample", ""))
                    break
            else:
                logger.warning(f"Sample could not be identified for {transferred_file}")
                return

            # Register all grid squares on this atlas
            try:
                gs_pix_positions = get_grid_square_atlas_positions(transferred_file)
            except KeyError:
                logger.info("Unable to read grid square locations from Atlas.dm")
                return

            # Make sure a dcg is requested before doing grid squares
            source = _get_source(transferred_file, environment)
            atlas_jpg_glob = list(transferred_file.parent.glob("Atlas_*.jpg"))

            tile_pix_positions = {}
            if source:
                atlas_destination_folder = _atlas_destination(
                    environment,
                    source,
                    Path(self._machine_config.get("rsync_basepath", "")),
                )
                if atlas_jpg_glob:
                    atlas_jpg = atlas_jpg_glob[0]
                    transferred_atlas: str | Path = (
                        atlas_destination_folder / atlas_jpg.relative_to(source.parent)
                    )
                else:
                    transferred_atlas = ""

                try:
                    tile_destination = (
                        atlas_destination_folder
                        / transferred_file.parent.relative_to(source.parent)
                    )
                    tile_pix_positions = get_tile_atlas_positions(
                        transferred_file, sample, tile_destination
                    )
                except KeyError:
                    logger.info("Unable to read tile locations from Atlas.dm")
                    return

                for atlas_type in ["ROI", "Tilescan"]:
                    # Register atlas for both tiles and grid squares
                    capture_post(
                        base_url=str(environment.url.geturl()),
                        router_name="workflow.router",
                        function_name="register_dc_group",
                        token=self._token,
                        instrument_name=environment.instrument_name,
                        visit_name=environment.visit,
                        session_id=environment.murfey_session,
                        data={
                            "experiment_type_id": 44,  # Atlas
                            "tag": str(transferred_file.parent),
                            "atlas_type": atlas_type,
                            "atlas": str(transferred_atlas).replace("//", "/"),
                            "sample": sample,
                            "create_smartem_grid": bool(
                                environment.acquisition_uuid and atlas_type == "ROI"
                            ),
                            "acquisition_uuid": environment.acquisition_uuid,
                        },
                    )
            # Register all grid squares on this atlas
            for gs, pos_data in gs_pix_positions.items():
                if pos_data:
                    capture_post(
                        base_url=str(environment.url.geturl()),
                        router_name="session_control.spa_router",
                        function_name="register_grid_square",
                        token=self._token,
                        instrument_name=environment.instrument_name,
                        session_id=environment.murfey_session,
                        gsid=int(gs),
                        data={
                            "tag": str(transferred_file.parent),
                            "sample": sample,
                            "x_location": pos_data[0],
                            "y_location": pos_data[1],
                            "x_stage_position": pos_data[2],
                            "y_stage_position": pos_data[3],
                            "width": pos_data[4],
                            "height": pos_data[5],
                            "angle": pos_data[6],
                        },
                    )
            # Register all tiles on this atlas
            capture_post(
                base_url=str(environment.url.geturl()),
                router_name="session_control.spa_router",
                function_name="register_tiles",
                token=self._token,
                instrument_name=environment.instrument_name,
                session_id=environment.murfey_session,
                data=tile_pix_positions,
            )
            # Register atlas in smartem
            if gs_pix_positions:
                capture_post(
                    base_url=str(environment.url.geturl()),
                    router_name="session_control.spa_router",
                    function_name="register_atlas",
                    token=self._token,
                    instrument_name=environment.instrument_name,
                    session_id=environment.murfey_session,
                    data={
                        "name": f"{environment.visit}-slot-{sample}",
                        "acquisition_uuid": environment.acquisition_uuid,
                        "register_grid": True,
                        "tag": str(transferred_file.parent),
                        "storage_folder": str(
                            _atlas_destination(
                                environment,
                                source,
                                Path(self._machine_config.get("rsync_basepath", "")),
                            )
                            / "atlas"
                            if source
                            else ""
                        ),
                    },
                )
