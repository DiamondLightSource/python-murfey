from __future__ import annotations

import datetime
import logging
from typing import Callable, List, Literal

import ispyb
import workflows.transport
from ispyb.sqlalchemy import (
    Atlas,
    AutoProcProgram,
    BLSample,
    BLSampleGroup,
    BLSampleGroupHasBLSample,
    BLSampleImage,
    BLSession,
    BLSubSample,
    DataCollection,
    DataCollectionGroup,
    FoilHole,
    GridSquare,
    MillingStep,
    MillingStepName,
    ProcessingJob,
    ProcessingJobParameter,
    Proposal,
    url,
)
from pydantic import BaseModel
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

import murfey.server.expeye as expeye
from murfey.util import sanitise
from murfey.util.config import get_security_config
from murfey.util.db import colour_columns
from murfey.util.models import (
    AtlasParameters,
    FoilHoleParameters,
    GridSquareParameters,
    Sample,
    SearchMapParameters,
)

log = logging.getLogger("murfey.server.ispyb")
security_config = get_security_config()

if security_config.ispyb_credentials:
    try:
        ISPyBSession = sessionmaker(
            bind=create_engine(
                url(credentials=security_config.ispyb_credentials),
                connect_args={"use_pure": True},
                pool_recycle=250,
            )
        )
        log.info("Loaded ISPyB database session")
        ISPYB_ACTIVE = True
    # Catch all errors associated with loading ISPyB database
    except Exception:
        log.error("Error loading ISPyB session", exc_info=True)
        ISPyBSession = lambda: None
        ISPYB_ACTIVE = False
else:
    log.info("No ISPyB credentials set, using local database")
    ISPyBSession = lambda: None
    ISPYB_ACTIVE = False


class Visit(BaseModel):
    start: datetime.datetime
    end: datetime.datetime
    session_id: int
    name: str
    beamline: str
    proposal_title: str

    def __repr__(self) -> str:
        return (
            "Visit("
            f"start='{self.start:%Y-%m-%d %H:%M}', "
            f"end='{self.end:%Y-%m-%d %H:%M}', "
            f"session_id='{self.session_id!r}',"
            f"name={self.name!r}, "
            f"beamline={self.beamline!r}, "
            f"proposal_title={self.proposal_title!r}"
            ")"
        )


def _send_using_new_connection(transport_type: str, queue: str, message: dict) -> None:
    transport = workflows.transport.lookup(transport_type)()
    transport.connect()
    send_call = transport.send(queue, message)
    # send_call may be a concurrent.futures.Future object
    if send_call:
        send_call.result()
    transport.disconnect()
    return None


class TransportManager:
    def __init__(self, transport_type: Literal["PikaTransport"]):
        self._transport_type = transport_type
        self.transport = workflows.transport.lookup(transport_type)()
        self.transport.connect()
        self.feedback_queue = ""
        try:
            # Attempt to connect to ISPyB if credentials files provided
            self.ispyb = (
                ispyb.open(credentials=security_config.ispyb_credentials)
                if security_config.ispyb_credentials
                else None
            )
        except Exception:
            # Log error and return None if the connection fails
            log.error("Error encountered connecting to ISPyB server", exc_info=True)
            self.ispyb = None
        self._connection_callback: Callable | None = None

    def reconnect(self):
        try:
            self.transport.disconnect()
        except Exception:
            log.warning(
                "Disconnection of old transport failed when reconnecting",
                exc_info=True,
            )
        self.transport = workflows.transport.lookup(self._transport_type)()
        self.transport.connect()

    def do_insert_data_collection_group(
        self,
        record: DataCollectionGroup,
        message=None,
        **kwargs,
    ):
        try:
            with ISPyBSession() as db:
                db.add(record)
                db.commit()
                log.info(f"Created DataCollectionGroup {record.dataCollectionGroupId}")
                return {"success": True, "return_value": record.dataCollectionGroupId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting Data Collection Group entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_update_data_collection_group(
        self,
        record: DataCollectionGroup,
        message=None,
        **kwargs,
    ):
        try:
            with ISPyBSession() as db:
                dcg = (
                    db.query(DataCollectionGroup)
                    .filter(
                        DataCollectionGroup.dataCollectionGroupId
                        == record.dataCollectionGroupId
                    )
                    .one()
                )
                dcg.experimentTypeId = record.experimentTypeId
                db.add(dcg)
                db.commit()
                return {"success": True, "return_value": record.dataCollectionGroupId}
        except ispyb.ISPyBException as e:
            log.error(
                "Updating Data Collection Group entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_insert_atlas(self, dcg_id: int, atlas_parameters: AtlasParameters):
        if expeye.EXPEYE_TOKEN:
            expeye_response = expeye.insert_atlas(dcg_id, atlas_parameters)
            if expeye_response is None:
                return {"success": False, "return_value": None}
            return {"success": True, "return_value": expeye_response}
        elif ISPYB_ACTIVE:
            try:
                record = Atlas(
                    dataCollectionGroupId=dcg_id,
                    atlasImage=atlas_parameters.image,
                    pixelSize=atlas_parameters.pixel_size,
                    atlasType=atlas_parameters.atlas_type,
                    cassetteSlot=atlas_parameters.cassette_slot,
                    mode=atlas_parameters.mode,
                )
                for column_name in colour_columns:
                    setattr(record, column_name, getattr(atlas_parameters, column_name))
                with ISPyBSession() as db:
                    db.add(record)
                    db.commit()
                    log.info(f"Created Atlas {record.atlasId}")
                    return {"success": True, "return_value": record.atlasId}
            except ispyb.ISPyBException as e:
                log.error(
                    "Inserting Atlas entry caused exception '%s'.",
                    e,
                    exc_info=True,
                )
            return {"success": False, "return_value": None}
        else:
            log.error("No ispyb database connection")
            return {"success": False, "return_value": None}

    def do_update_atlas(
        self,
        atlas_id: int,
        atlas_type: str,
        atlas_image: str,
        pixel_size: float,
        slot: int | None,
        collection_mode: str | None = None,
        colour_flags: dict[str, str | int] | None = None,
    ):
        if expeye.EXPEYE_TOKEN:
            atlas_parameters = AtlasParameters(
                image=atlas_image,
                pixel_size=pixel_size,
                cassette_slot=slot,
                mode=collection_mode,
                atlas_type=atlas_type,
            )
            if colour_flags:
                for column_name, value in colour_flags.items():
                    if column_name in colour_columns:
                        setattr(atlas_parameters, column_name, value)
            expeye_response = expeye.update_atlas(atlas_id, atlas_parameters)
            if expeye_response is None:
                return {"success": False, "return_value": None}
            return {"success": True, "return_value": expeye_response}
        elif ISPYB_ACTIVE:
            try:
                with ISPyBSession() as db:
                    atlas = db.query(Atlas).filter(Atlas.atlasId == atlas_id).one()
                    atlas.atlasImage = atlas_image or atlas.atlasImage
                    atlas.pixelSize = pixel_size or atlas.pixelSize
                    atlas.cassetteSlot = slot or atlas.cassetteSlot
                    atlas.mode = collection_mode or atlas.mode
                    # Optionally insert colour flags if present
                    if colour_flags:
                        for column_name, value in colour_flags.items():
                            if column_name in colour_columns:
                                setattr(atlas, column_name, value)
                    db.add(atlas)
                    db.commit()
                    return {"success": True, "return_value": atlas.atlasId}
            except ispyb.ISPyBException as e:
                log.error(
                    "Updating Atlas entry caused exception '%s'.",
                    e,
                    exc_info=True,
                )
            return {"success": False, "return_value": None}
        else:
            log.error("No ispyb database connection")
            return {"success": False, "return_value": None}

    def do_insert_grid_square(
        self,
        atlas_id: int,
        grid_square_id: int,
        grid_square_parameters: GridSquareParameters,
        colour_flags: dict[str, int] | None = None,
    ):
        # most of this is for mypy
        pixel_size = grid_square_parameters.pixel_size
        if (
            pixel_size is not None
            and grid_square_parameters.thumbnail_size_x is not None
            and grid_square_parameters.readout_area_x is not None
        ):
            # currently hard coding the scale factor because of difficulties with
            # guaranteeing we have the atlas jpg and mrc sizes
            pixel_size *= (
                grid_square_parameters.readout_area_x
                / grid_square_parameters.thumbnail_size_x
            )
        record = GridSquare(
            atlasId=atlas_id,
            gridSquareLabel=grid_square_id,
            gridSquareImage=grid_square_parameters.image,
            pixelLocationX=grid_square_parameters.x_location_scaled,
            pixelLocationY=grid_square_parameters.y_location_scaled,
            height=grid_square_parameters.height_scaled,
            width=grid_square_parameters.width_scaled,
            angle=grid_square_parameters.angle,
            stageLocationX=grid_square_parameters.x_stage_position,
            stageLocationY=grid_square_parameters.y_stage_position,
            pixelSize=pixel_size,
            mode=grid_square_parameters.collection_mode,
        )
        # Optionally insert colour flags
        if colour_flags:
            for column_name, value in colour_flags.items():
                if column_name in colour_columns:
                    setattr(record, column_name, value)
        try:
            with ISPyBSession() as db:
                db.add(record)
                db.commit()
                log.info(f"Created GridSquare {record.gridSquareId}")
                return {"success": True, "return_value": record.gridSquareId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting GridSquare entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_insert_grid_squares(
        self,
        atlas_id: int,
        grid_square_group: dict[int, GridSquareParameters],
        colour_flags: dict | None = None,
    ) -> dict[str, dict | bool | None]:
        if expeye.EXPEYE_TOKEN:
            # Disabled for now
            expeye_response = expeye.insert_grid_squares(
                atlas_id, grid_square_group, colour_flags
            )
            if expeye_response is None:
                return {"success": False, "return_value": None}
            return {"success": True, "return_value": expeye_response}
        elif ISPYB_ACTIVE:
            result: dict[int, int | None] = {}
            successes = []
            for gs_name, gsp in grid_square_group.items():
                insert_response = self.do_insert_grid_square(
                    atlas_id,
                    gs_name,
                    gsp,
                    colour_flags.get(gs_name) if colour_flags else None,
                )
                result[gs_name] = insert_response["return_value"]
                successes.append(insert_response["success"])
            return {"success": all(successes), "return_value": result}
        else:
            log.error("No ispyb database connection")
            return {"success": False, "return_value": None}

    def do_update_grid_square(
        self,
        grid_square_id: int,
        grid_square_parameters: GridSquareParameters,
        colour_flags: dict[str, int] | None = None,
    ):
        try:
            with ISPyBSession() as db:
                grid_square: GridSquare = (
                    db.query(GridSquare)
                    .filter(GridSquare.gridSquareId == grid_square_id)
                    .one()
                )
                pixel_size = grid_square_parameters.pixel_size
                if (
                    pixel_size is not None
                    and grid_square_parameters.readout_area_x is not None
                    and grid_square_parameters.thumbnail_size_x is not None
                ):
                    pixel_size *= (
                        grid_square_parameters.readout_area_x
                        / grid_square_parameters.thumbnail_size_x
                    )
                if grid_square_parameters.image:
                    grid_square.gridSquareImage = grid_square_parameters.image
                if grid_square_parameters.x_location_scaled:
                    grid_square.pixelLocationX = (
                        grid_square_parameters.x_location_scaled
                    )
                if grid_square_parameters.y_location_scaled:
                    grid_square.pixelLocationY = (
                        grid_square_parameters.y_location_scaled
                    )
                if grid_square_parameters.height_scaled is not None:
                    grid_square.height = grid_square_parameters.height_scaled
                if grid_square_parameters.width_scaled is not None:
                    grid_square.width = grid_square_parameters.width_scaled
                if grid_square_parameters.angle:
                    grid_square.angle = grid_square_parameters.angle
                if grid_square_parameters.x_stage_position:
                    grid_square.stageLocationX = grid_square_parameters.x_stage_position
                if grid_square_parameters.y_stage_position:
                    grid_square.stageLocationY = grid_square_parameters.y_stage_position
                if pixel_size:
                    grid_square.pixelSize = pixel_size
                if grid_square_parameters.collection_mode:
                    grid_square.mode = grid_square_parameters.collection_mode
                # Optionally insert colour flags
                if colour_flags:
                    for column_name, value in colour_flags.items():
                        if column_name in colour_columns:
                            setattr(grid_square, column_name, value)
                db.add(grid_square)
                db.commit()
                return {"success": True, "return_value": grid_square.gridSquareId}
        except Exception as e:
            log.error(
                f"Failed to update GridSquare entry {grid_square_id}: {e}",
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_update_grid_squares(
        self,
        grid_square_ids: list[int],
        grid_square_group: dict[int, GridSquareParameters],
        colour_flags: dict | None = None,
    ) -> dict[str, dict | bool | None]:
        if False and expeye.EXPEYE_TOKEN:
            # Disabled for now
            expeye_response = expeye.update_grid_squares(
                grid_square_ids, grid_square_group, colour_flags
            )
            if expeye_response is None:
                return {"success": False, "return_value": None}
            return {"success": True, "return_value": expeye_response}
        elif ISPYB_ACTIVE:
            result: dict[int, int | None] = {}
            successes: list[bool] = []
            for gsid, gs_name in zip(grid_square_ids, grid_square_group):
                update_response = self.do_update_grid_square(
                    gsid,
                    grid_square_group[gs_name],
                    colour_flags.get(gs_name) if colour_flags else None,
                )
                result[gs_name] = update_response["return_value"]
                successes.append(update_response["success"])
            return {"success": all(successes), "return_value": result}
        else:
            log.error("No ispyb database connection")
            return {"success": False, "return_value": None}

    def do_insert_foil_hole(
        self,
        grid_square_id: int,
        scale_factor: float | None,
        foil_hole_parameters: FoilHoleParameters,
    ):
        pixel_size = foil_hole_parameters.pixel_size
        diameter = foil_hole_parameters.diameter
        x_location = foil_hole_parameters.x_location
        y_location = foil_hole_parameters.y_location
        if (
            foil_hole_parameters.thumbnail_size_x is not None
            and foil_hole_parameters.readout_area_x is not None
            and pixel_size is not None
        ):
            pixel_size *= (
                foil_hole_parameters.readout_area_x
                / foil_hole_parameters.thumbnail_size_x
            )
        if scale_factor:
            diameter = (
                int(foil_hole_parameters.diameter * scale_factor)
                if foil_hole_parameters.diameter
                else None
            )
            x_location = (
                int(foil_hole_parameters.x_location * scale_factor)
                if foil_hole_parameters.x_location
                else None
            )
            y_location = (
                int(foil_hole_parameters.y_location * scale_factor)
                if foil_hole_parameters.y_location
                else None
            )
        record = FoilHole(
            gridSquareId=grid_square_id,
            foilHoleLabel=foil_hole_parameters.name,
            foilHoleImage=foil_hole_parameters.image,
            pixelLocationX=x_location,
            pixelLocationY=y_location,
            diameter=diameter,
            stageLocationX=foil_hole_parameters.x_stage_position,
            stageLocationY=foil_hole_parameters.y_stage_position,
            pixelSize=pixel_size,
        )
        try:
            with ISPyBSession() as db:
                db.add(record)
                db.commit()
                log.info(f"Created FoilHole {record.foilHoleId}")
                return {"success": True, "return_value": record.foilHoleId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting FoilHole entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_insert_foil_holes(
        self,
        grid_square_id: int,
        scale_factor: float | None,
        foil_hole_parameters: list[FoilHoleParameters],
    ) -> dict[str, dict | bool | None]:
        if expeye.EXPEYE_TOKEN:
            expeye_response = expeye.insert_foil_holes(
                grid_square_id, scale_factor, foil_hole_parameters
            )
            if expeye_response is None:
                return {"success": False, "return_value": None}
            return {"success": True, "return_value": expeye_response}
        elif ISPYB_ACTIVE:
            result: dict[int, int | None] = {}
            successes = []
            for fhp in foil_hole_parameters:
                insert_response = self.do_insert_foil_hole(
                    grid_square_id, scale_factor, fhp
                )
                result[fhp.name] = insert_response["return_value"]
                successes.append(insert_response["success"])
            return {"success": all(successes), "return_value": result}
        else:
            log.error("No ispyb database connection")
            return {"success": False, "return_value": None}

    @staticmethod
    def do_update_foil_hole_entry(
        foil_hole_id: int,
        scale_factor: float,
        foil_hole_parameters: FoilHoleParameters,
        db: Session,
    ) -> FoilHole:
        foil_hole = db.query(FoilHole).filter(FoilHole.foilHoleId == foil_hole_id).one()
        if foil_hole_parameters.image:
            foil_hole.foilHoleImage = foil_hole_parameters.image
        if foil_hole_parameters.x_location:
            foil_hole.pixelLocationX = int(
                foil_hole_parameters.x_location * scale_factor
            )
        if foil_hole_parameters.y_location:
            foil_hole.pixelLocationY = int(
                foil_hole_parameters.y_location * scale_factor
            )
        if foil_hole_parameters.diameter is not None:
            foil_hole.diameter = foil_hole_parameters.diameter * scale_factor
        if foil_hole_parameters.x_stage_position:
            foil_hole.stageLocationX = foil_hole_parameters.x_stage_position
        if foil_hole_parameters.y_stage_position:
            foil_hole.stageLocationY = foil_hole_parameters.y_stage_position
        if (
            foil_hole_parameters.readout_area_x is not None
            and foil_hole_parameters.thumbnail_size_x is not None
            and foil_hole_parameters.pixel_size is not None
        ):
            foil_hole.pixelSize = foil_hole_parameters.pixel_size * (
                foil_hole_parameters.readout_area_x
                / foil_hole_parameters.thumbnail_size_x
            )
        return foil_hole

    def do_update_foil_holes(
        self,
        grid_square_id: int,
        scale_factor: float,
        foil_hole_ids: list[int],
        foil_hole_parameters: list[FoilHoleParameters],
    ) -> dict[str, dict | bool | None]:
        if False and expeye.EXPEYE_TOKEN:
            # Disabled until endpoint exists on expeye
            expeye_response = expeye.update_foil_holes(
                grid_square_id, scale_factor, foil_hole_ids, foil_hole_parameters
            )
            if expeye_response is None:
                return {"success": False, "return_value": None}
            return {"success": True, "return_value": expeye_response}
        elif ISPYB_ACTIVE:
            result: dict[int, int | None] = {}
            try:
                with ISPyBSession() as db:
                    for fhid, fhp in zip(foil_hole_ids, foil_hole_parameters):
                        update_response = self.do_update_foil_hole_entry(
                            fhid, scale_factor, fhp, db
                        )
                        result[fhp.name] = fhid
                        db.add(update_response)
                    db.commit()
                    return {"success": True, "return_value": result}
            except ispyb.ISPyBException as e:
                log.error(
                    "Updating FoilHole entry caused exception '%s'.",
                    e,
                    exc_info=True,
                )
                return {"success": False, "return_value": None}
        else:
            log.error("No ispyb database connection")
            return {"success": False, "return_value": None}

    def do_insert_search_map(
        self,
        atlas_id: int,
        search_map_parameters: SearchMapParameters,
    ):
        pixel_size = search_map_parameters.pixel_size
        if (
            pixel_size
            and search_map_parameters.height
            and search_map_parameters.height_on_atlas
        ):
            pixel_size *= (
                search_map_parameters.height / search_map_parameters.height_on_atlas
            )
        record = GridSquare(
            atlasId=atlas_id,
            gridSquareImage=search_map_parameters.image,
            pixelLocationX=int(search_map_parameters.x_location / 7.8)
            if search_map_parameters.x_location
            else None,
            pixelLocationY=int(search_map_parameters.y_location / 7.8)
            if search_map_parameters.y_location
            else None,
            height=int(search_map_parameters.height / 7.8)
            if search_map_parameters.height
            else None,
            width=int(search_map_parameters.width / 7.8)
            if search_map_parameters.width
            else None,
            angle=0,
            stageLocationX=search_map_parameters.x_stage_position,
            stageLocationY=search_map_parameters.y_stage_position,
            pixelSize=pixel_size,
        )
        try:
            with ISPyBSession() as db:
                db.add(record)
                db.commit()
                log.info(f"Created SearchMap (GridSquare) {record.gridSquareId}")
                return {"success": True, "return_value": record.gridSquareId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting SearchMap (GridSquare) entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_update_search_map(
        self, search_map_id, search_map_parameters: SearchMapParameters
    ):
        try:
            with ISPyBSession() as db:
                grid_square = (
                    db.query(GridSquare)
                    .filter(GridSquare.gridSquareId == search_map_id)
                    .one()
                )
                pixel_size = search_map_parameters.pixel_size
                if (
                    pixel_size
                    and search_map_parameters.height
                    and search_map_parameters.height_on_atlas
                ):
                    pixel_size *= (
                        search_map_parameters.height
                        / search_map_parameters.height_on_atlas
                    )
                if search_map_parameters.image:
                    grid_square.gridSquareImage = search_map_parameters.image
                if search_map_parameters.x_location:
                    grid_square.pixelLocationX = int(
                        search_map_parameters.x_location / 7.8
                    )
                if search_map_parameters.y_location:
                    grid_square.pixelLocationY = int(
                        search_map_parameters.y_location / 7.8
                    )
                if search_map_parameters.height_on_atlas:
                    grid_square.height = int(
                        search_map_parameters.height_on_atlas / 7.8
                    )
                if search_map_parameters.width_on_atlas:
                    grid_square.width = int(search_map_parameters.width_on_atlas / 7.8)
                if search_map_parameters.x_stage_position:
                    grid_square.stageLocationX = search_map_parameters.x_stage_position
                if search_map_parameters.y_stage_position:
                    grid_square.stageLocationY = search_map_parameters.y_stage_position
                if pixel_size:
                    grid_square.pixelSize = pixel_size
                db.add(grid_square)
                db.commit()
                return {"success": True, "return_value": grid_square.gridSquareId}
        except ispyb.ISPyBException as e:
            log.error(
                "Updating SearchMap (GridSquare) entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_insert_sxt_roi(
        self,
        atlas_id: int,
        roi_parameters: SearchMapParameters,
    ):
        pixel_size = roi_parameters.pixel_size
        if pixel_size and roi_parameters.height and roi_parameters.height_on_atlas:
            pixel_size *= roi_parameters.height / roi_parameters.height_on_atlas
        record = GridSquare(
            atlasId=atlas_id,
            gridSquareImage=roi_parameters.image,
            pixelLocationX=int(roi_parameters.x_location)
            if roi_parameters.x_location
            else None,
            pixelLocationY=int(roi_parameters.y_location)
            if roi_parameters.y_location
            else None,
            height=roi_parameters.height_on_atlas,
            width=roi_parameters.width_on_atlas,
            angle=0,
            stageLocationX=roi_parameters.x_stage_position,
            stageLocationY=roi_parameters.y_stage_position,
            pixelSize=pixel_size,
        )
        try:
            with ISPyBSession() as db:
                db.add(record)
                db.commit()
                log.info(f"Created SXT ROI (GridSquare) {record.gridSquareId}")
                return {"success": True, "return_value": record.gridSquareId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting SXT ROI (GridSquare) entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_update_sxt_roi(self, roi_id, roi_parameters: SearchMapParameters):
        try:
            with ISPyBSession() as db:
                grid_square = (
                    db.query(GridSquare).filter(GridSquare.gridSquareId == roi_id).one()
                )
                pixel_size = roi_parameters.pixel_size
                if (
                    pixel_size
                    and roi_parameters.height
                    and roi_parameters.height_on_atlas
                ):
                    pixel_size *= roi_parameters.height / roi_parameters.height_on_atlas
                grid_square.gridSquareImage = (
                    roi_parameters.image or grid_square.gridSquareImage
                )
                if roi_parameters.x_location:
                    grid_square.pixelLocationX = int(roi_parameters.x_location)
                if roi_parameters.y_location:
                    grid_square.pixelLocationY = int(roi_parameters.y_location)
                if roi_parameters.height_on_atlas:
                    grid_square.height = int(roi_parameters.height_on_atlas)
                if roi_parameters.width_on_atlas:
                    grid_square.width = int(roi_parameters.width_on_atlas)
                grid_square.stageLocationX = (
                    roi_parameters.x_stage_position or grid_square.stageLocationX
                )
                grid_square.stageLocationY = (
                    roi_parameters.y_stage_position or grid_square.stageLocationY
                )
                grid_square.pixelSize = pixel_size or grid_square.pixelSize
                db.add(grid_square)
                db.commit()
                return {"success": True, "return_value": grid_square.gridSquareId}
        except ispyb.ISPyBException as e:
            log.error(
                "Updating SXT ROI (GridSquare) entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def send(self, queue: str, message: dict, new_connection: bool = False):
        if self.transport:
            if not self.transport.is_connected():
                self.reconnect()
                if self._connection_callback:
                    self._connection_callback()
            if new_connection:
                _send_using_new_connection(self._transport_type, queue, message)
            else:
                self.transport.send(queue, message)

    def do_insert_data_collection(self, record: DataCollection, message=None, **kwargs):
        comment = (
            f"Tilt series: {kwargs['tag']}"
            if kwargs.get("tag")
            else "Created for Murfey"
        )
        try:
            with ISPyBSession() as db:
                record.comments = comment
                db.add(record)
                db.commit()
                log.info(f"Created DataCollection {record.dataCollectionId}")
                return {"success": True, "return_value": record.dataCollectionId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting Data Collection entry caused exception '%s'.",
                e,
                exc_info=True,
            )
            return {"success": False, "return_value": None}

    def do_get_samples(self, visit_name: str):
        with ISPyBSession() as db:
            proposal_id = get_proposal_id(
                visit_name[:2], visit_name.split("-")[0][2:], db
            )
            samples = (
                db.query(BLSampleGroup, BLSampleGroupHasBLSample, BLSample, BLSubSample)
                .join(
                    BLSample, BLSample.blSampleId == BLSampleGroupHasBLSample.blSampleId
                )
                .join(
                    BLSampleGroup,
                    BLSampleGroup.blSampleGroupId
                    == BLSampleGroupHasBLSample.blSampleGroupId,
                )
                .join(BLSubSample, BLSubSample.blSampleId == BLSample.blSampleId)
                .filter(BLSampleGroup.proposalId == proposal_id)
                .all()
            )
            res = [
                Sample(
                    sample_group_id=s[1].blSampleGroupId,
                    sample_id=s[2].blSampleId,
                    subsample_id=s[3].blSubSampleId,
                    image_path=s[3].imgFilePath,
                )
                for s in samples
            ]
        return res

    def do_insert_sample_group(self, visit_name: str) -> dict:
        try:
            with ISPyBSession() as db:
                proposal_id = get_proposal_id(
                    visit_name[:2],
                    visit_name.split("-")[0][2:],
                    db=db,
                )
                record = BLSampleGroup(proposalId=proposal_id)
                db.add(record)
                db.commit()
                log.info(f"Created BLSampleGroup {record.blSampleGroupId}")
                return {"success": True, "return_value": record.blSampleGroupId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting Sample Group entry caused exception '%s'.",
                e,
                exc_info=True,
            )
            return {"success": False, "return_value": None}

    def do_insert_sample(self, record: BLSample, sample_group_id: int) -> dict:
        try:
            with ISPyBSession() as db:
                db.add(record)
                db.commit()
                log.info(f"Created BLSample {record.blSampleId}")
                linking_record = BLSampleGroupHasBLSample(
                    blSampleId=record.blSampleId, blSampleGroupId=sample_group_id
                )
                db.add(linking_record)
                db.commit()
                log.info(
                    f"Linked BLSample {record.blSampleId} to BLSampleGroup {sample_group_id}"
                )
                return {"success": True, "return_value": record.blSampleId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting Sample entry caused exception '%s'.",
                e,
                exc_info=True,
            )
            return {"success": False, "return_value": None}

    def do_insert_subsample(self, record: BLSubSample) -> dict:
        try:
            with ISPyBSession() as db:
                db.add(record)
                db.commit()
                log.info(f"Created BLSubSample {record.blSubSampleId}")
                return {"success": True, "return_value": record.blSubSampleId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting SubSample entry caused exception '%s'.",
                e,
                exc_info=True,
            )
            return {"success": False, "return_value": None}

    def do_insert_sample_image(self, record: BLSampleImage) -> dict:
        try:
            with ISPyBSession() as db:
                db.add(record)
                db.commit()
                log.info(f"Created BLSampleImage {record.blSampleImageId}")
                return {"success": True, "return_value": record.blSampleImageId}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting Sample Image entry caused exception '%s'.",
                e,
                exc_info=True,
            )
            return {"success": False, "return_value": None}

    def do_create_ispyb_job(
        self,
        record: ProcessingJob,
        params: List[ProcessingJobParameter] | None = None,
        rw=None,
        **kwargs,
    ):
        if self.ispyb is None:
            log.error("No ISPyB connector object was configured")
            return {"success": False, "return_value": None}
        params = params or []
        dcid = record.dataCollectionId
        if not dcid:
            log.error("Can not create job: DCID not specified")
            return {"success": False, "return_value": None}

        jp = self.ispyb.mx_processing.get_job_params()
        jp["automatic"] = record.automatic
        jp["comments"] = record.comments
        jp["datacollectionid"] = dcid
        jp["display_name"] = record.displayName
        jp["recipe"] = record.recipe
        log.info("Creating database entries...")
        try:
            jobid = self.ispyb.mx_processing.upsert_job(list(jp.values()))
            for p in params:
                pp = self.ispyb.mx_processing.get_job_parameter_params()
                pp["job_id"] = jobid
                pp["parameter_key"] = p.parameterKey
                pp["parameter_value"] = p.parameterValue
                self.ispyb.mx_processing.upsert_job_parameter(list(pp.values()))
            log.info(f"All done. Processing job {jobid} created")
            return {"success": True, "return_value": jobid}
        except ispyb.ISPyBException as e:
            log.error(
                "Inserting Processing Job entry caused exception '%s'.",
                e,
                exc_info=True,
            )
            return {"success": False, "return_value": None}

    def do_update_processing_status(self, record: AutoProcProgram, **kwargs):
        if self.ispyb is None:
            log.error("No ISPyB connector object was configured")
            return {"success": False, "return_value": None}
        ppid = record.autoProcProgramId
        message = record.processingMessage
        status = (
            "success"
            if record.processingStatus
            else ("none" if record.processingStatus is None else "failure")
        )
        try:
            result = self.ispyb.mx_processing.upsert_program_ex(
                program_id=ppid,
                status={"success": 1, "failure": 0, "none": None}.get(status),
                time_start=record.processingStartTime,
                time_update=record.processingEndTime,
                message=message,
                job_id=record.processingJobId,
            )
            log.info(
                f"Updating program {result} with status {status!r}",
            )
            return {"success": True, "return_value": result}
        except ispyb.ISPyBException as e:
            log.error(
                "Updating program %s status: '%s' caused exception '%s'.",
                ppid,
                message,
                e,
                exc_info=True,
            )
            return {"success": False, "return_value": None}

    def do_insert_milling_step(
        self,
        # MillingStepName identifiers
        recipe_name: str,
        activity_name: str,
        grid_square_id: int,
        # Values
        is_enabled: bool | None = None,
        status: str | None = None,
        execution_time: float | None = None,
        stage_x: float | None = None,
        stage_y: float | None = None,
        stage_z: float | None = None,
        rotation: float | None = None,
        tilt_alpha: float | None = None,
        beam_type: str | None = None,
        beam_voltage: float | None = None,
        beam_current: float | None = None,
        milling_angle: float | None = None,
        depth_correction: float | None = None,
        lamella_offset: float | None = None,
        trench_height_front: float | None = None,
        trench_height_rear: float | None = None,
        width_overlap_front_left: float | None = None,
        width_overlap_front_right: float | None = None,
        width_overlap_rear_left: float | None = None,
        width_overlap_rear_right: float | None = None,
    ):
        try:
            with ISPyBSession() as db:
                # Find the ID of this MillingStep
                milling_step_name = (
                    db.query(MillingStepName)
                    .filter(
                        MillingStepName.recipe == recipe_name,
                        MillingStepName.step == activity_name,
                    )
                    .one()
                )
                record = MillingStep(
                    # IDs
                    millingStepNameId=milling_step_name.millingStepNameId,
                    gridSquareId=grid_square_id,
                    # Values
                    isEnabled=is_enabled,
                    status=status,
                    executionTime=execution_time,
                    stageX=stage_x,
                    stageY=stage_y,
                    stageZ=stage_z,
                    rotation=rotation,
                    alphaTilt=tilt_alpha,
                    beamType=beam_type,
                    beamVoltage=beam_voltage,
                    beamCurrent=beam_current,
                    millingAngle=milling_angle,
                    depthCorrection=depth_correction,
                    lamellaOffset=lamella_offset,
                    trenchHeightFront=trench_height_front,
                    trenchHeightRear=trench_height_rear,
                    widthOverlapFrontLeft=width_overlap_front_left,
                    widthOverlapFrontRight=width_overlap_front_right,
                    widthOverlapRearLeft=width_overlap_rear_left,
                    widthOverlapRearRight=width_overlap_rear_right,
                )
                db.add(record)
                db.commit()
                log.info(f"Created MillingStep {record.millingStepId}")
                return {"success": True, "return_value": record.millingStepId}
        except ispyb.ISPyBException as e:
            log.error(
                "Insert MillingStep entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}

    def do_update_milling_step(
        self,
        milling_step_id: int,
        is_enabled: bool | None = None,
        status: str | None = None,
        execution_time: float | None = None,
        stage_x: float | None = None,
        stage_y: float | None = None,
        stage_z: float | None = None,
        rotation: float | None = None,
        tilt_alpha: float | None = None,
        beam_type: str | None = None,
        beam_voltage: float | None = None,
        beam_current: float | None = None,
        milling_angle: float | None = None,
        depth_correction: float | None = None,
        lamella_offset: float | None = None,
        trench_height_front: float | None = None,
        trench_height_rear: float | None = None,
        width_overlap_front_left: float | None = None,
        width_overlap_front_right: float | None = None,
        width_overlap_rear_left: float | None = None,
        width_overlap_rear_right: float | None = None,
    ):
        try:
            with ISPyBSession() as db:
                milling_step = (
                    db.query(MillingStep)
                    .filter(MillingStep.millingStepId == milling_step_id)
                    .one()
                )
                milling_step.isEnabled = is_enabled or milling_step.isEnabled
                milling_step.status = status or milling_step.status
                milling_step.executionTime = (
                    execution_time or milling_step.executionTime
                )
                milling_step.stageX = stage_x or milling_step.stageX
                milling_step.stageY = stage_y or milling_step.stageY
                milling_step.stageZ = stage_z or milling_step.stageZ
                milling_step.rotation = rotation or milling_step.rotation
                milling_step.alphaTilt = tilt_alpha or milling_step.alphaTilt
                milling_step.beamType = beam_type or milling_step.beamType
                milling_step.beamVoltage = beam_voltage or milling_step.beamVoltage
                milling_step.beamCurrent = beam_current or milling_step.beamCurrent
                milling_step.millingAngle = milling_angle or milling_step.millingAngle
                milling_step.depthCorrection = (
                    depth_correction or milling_step.depthCorrection
                )
                milling_step.lamellaOffset = (
                    lamella_offset or milling_step.lamellaOffset
                )
                milling_step.trenchHeightFront = (
                    trench_height_front or milling_step.trenchHeightFront
                )
                milling_step.trenchHeightRear = (
                    trench_height_rear or milling_step.trenchHeightRear
                )
                milling_step.widthOverlapFrontLeft = (
                    width_overlap_front_left or milling_step.widthOverlapFrontLeft
                )
                milling_step.widthOverlapFrontRight = (
                    width_overlap_front_right or milling_step.widthOverlapFrontRight
                )
                milling_step.widthOverlapRearLeft = (
                    width_overlap_rear_left or milling_step.widthOverlapRearLeft
                )
                milling_step.widthOverlapRearRight = (
                    width_overlap_rear_right or milling_step.widthOverlapRearRight
                )

                db.add(milling_step)
                db.commit()
                return {"success": True, "return_value": milling_step.millingStepId}
        except ispyb.ISPyBException as e:
            log.error(
                "Updating MillingStep entry caused exception '%s'.",
                e,
                exc_info=True,
            )
        return {"success": False, "return_value": None}


def get_session_id(
    microscope: str,
    proposal_code: str,
    proposal_number: str,
    visit_number: str,
    db: Session | None,
) -> int | None:
    # Log received lookup parameters
    log.debug(
        "Looking up ISPyB BLSession ID using the following values:\n"
        f"microscope: {sanitise(microscope)}\n"
        f"proposal_code: {sanitise(proposal_code)}\n"
        f"proposal_number: {sanitise(str(proposal_number))}\n"
        f"visit_number: {sanitise(str(visit_number))}\n"
    )

    # Lookup BLSession ID
    if db is None:
        return None
    query = (
        db.query(BLSession)
        .join(Proposal)
        .filter(
            BLSession.proposalId == Proposal.proposalId,
            BLSession.beamLineName == microscope,
            Proposal.proposalCode == proposal_code,
            Proposal.proposalNumber == proposal_number,
            BLSession.visit_number == visit_number,
        )
        .add_columns(BLSession.sessionId)
        .all()
    )
    res = query[0][1]
    db.close()
    return res


def get_proposal_id(proposal_code: str, proposal_number: str, db: Session) -> int:
    query = (
        db.query(Proposal)
        .filter(
            Proposal.proposalCode == proposal_code,
            Proposal.proposalNumber == proposal_number,
        )
        .all()
    )
    return query[0].proposalId


def get_all_ongoing_visits(microscope: str) -> list[Visit]:
    with ISPyBSession() as db:
        query = (
            db.query(BLSession)
            .join(Proposal)
            .filter(
                BLSession.proposalId == Proposal.proposalId,
                BLSession.beamLineName == microscope,
                BLSession.endDate > datetime.datetime.now(),
                BLSession.startDate < datetime.datetime.now(),
            )
            .add_columns(
                BLSession.startDate,
                BLSession.endDate,
                BLSession.sessionId,
                Proposal.proposalCode,
                Proposal.proposalNumber,
                BLSession.visit_number,
                Proposal.title,
            )
            .all()
        )
    return [
        Visit(
            start=row.startDate,
            end=row.endDate,
            session_id=row.sessionId,
            name=f"{row.proposalCode}{row.proposalNumber}-{row.visit_number}",
            proposal_title=row.title,
            beamline=microscope,
        )
        for row in query
    ]
