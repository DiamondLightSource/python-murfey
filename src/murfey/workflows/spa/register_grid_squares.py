import logging
from pathlib import Path

from PIL import Image
from pydantic import BaseModel
from sqlalchemy import desc
from sqlmodel import Session as SQLModelSession, select

try:
    from smartem_backend.api_client import SmartEMAPIClient
    from smartem_common.schemas import (
        GridSquareData as SmartEMGridSquareData,
        GridSquareMetadata as SmartEMGridSquareMetadata,
    )

    from murfey.util.config import get_smartem_keycloak_client

    if keycloak_client := get_smartem_keycloak_client():
        SMARTEM_ACTIVE = True
    else:
        SMARTEM_ACTIVE = False
except ImportError:
    keycloak_client = None
    SMARTEM_ACTIVE = False

import murfey.server
from murfey.util import secure_path
from murfey.util.config import get_machine_config
from murfey.util.db import (
    Atlas,
    DataCollectionGroup,
    GridSquare,
    Session as MurfeySession,
)
from murfey.util.models import GridSquareParameters

logger = logging.getLogger("murfey.workflows.spa.register_grid_square")


def handle_smartem_inserts(
    session_id: int,
    smartem_grid_uuid: str,
    grid_square_rows: list[GridSquare],
    grid_square_group: dict[int, GridSquareParameters],
    murfey_db: SQLModelSession,
):
    if SMARTEM_ACTIVE:
        try:
            murfey_session = murfey_db.exec(
                select(MurfeySession).where(MurfeySession.id == session_id)
            ).one()
            machine_config = get_machine_config(
                instrument_name=murfey_session.instrument_name
            )[murfey_session.instrument_name]
            if machine_config.smartem_api_url:
                if smartem_grid_uuid:
                    smartem_client = SmartEMAPIClient(
                        base_url=machine_config.smartem_api_url,
                        logger=logger,
                        keycloak_client=keycloak_client,
                    )

                    for gs_name, gsp in grid_square_group.items():
                        grid_square = [
                            gs for gs in grid_square_rows if gs.name == gs_name
                        ][0]

                        secured_grid_square_image_path_full_res: Path | None = None
                        if gsp.image:
                            secured_grid_square_image_path_full_res = secure_path(
                                Path(gsp.image)
                            )
                            if secured_grid_square_image_path_full_res.with_suffix(
                                ".tiff"
                            ).is_file():
                                secured_grid_square_image_path_full_res = (
                                    secured_grid_square_image_path_full_res.with_suffix(
                                        ".tiff"
                                    )
                                )
                            else:
                                secured_grid_square_image_path_full_res = (
                                    secured_grid_square_image_path_full_res.with_suffix(
                                        ".mrc"
                                    )
                                )

                        gs_data = SmartEMGridSquareData(
                            gridsquare_id=str(gs_name),
                            grid_uuid=smartem_grid_uuid,
                            center_x=(
                                int(gsp.x_location)
                                if gsp.x_location is not None
                                else None
                            ),
                            center_y=(
                                int(gsp.y_location)
                                if gsp.y_location is not None
                                else None
                            ),
                            size_width=gsp.width,
                            size_height=gsp.height,
                            **(
                                {"uuid": grid_square.smartem_uuid}
                                if grid_square.smartem_uuid
                                else {}
                            ),
                            metadata=SmartEMGridSquareMetadata(
                                atlas_node_id=0,
                                stage_position=None,
                                state=None,
                                rotation=None,
                                image_path=secured_grid_square_image_path_full_res,
                                selected=False,
                                unusable=False,
                            ),
                        )
                        if grid_square.smartem_uuid:
                            smartem_client.update_gridsquare(gs_data)
                        else:
                            response = smartem_client.create_grid_gridsquare(gs_data)
                            grid_square.smartem_uuid = response.uuid
                            murfey_db.add(grid_square)

        except Exception:
            logger.warning("Failed to register grid square with smartem", exc_info=True)
        murfey_db.commit()


def handle_existing_squares(
    grid_square_rows: list[GridSquare],
    grid_square_group: dict[int, GridSquareParameters],
    murfey_db: SQLModelSession,
):
    grid_squares: list[GridSquare] = []
    grid_square_ids: list[int | None] = []
    grid_square_rows_by_name: dict[int, GridSquare] = {}
    for gs in grid_square_rows:
        grid_square_rows_by_name[gs.name] = gs
    for gs_name, gsp in grid_square_group.items():
        # Grid square already exists in the murfey database
        grid_square = grid_square_rows_by_name[gs_name]
        grid_square_ids.append(grid_square.id)
        grid_square.x_location = gsp.x_location or grid_square.x_location
        grid_square.y_location = gsp.y_location or grid_square.y_location
        grid_square.x_stage_position = (
            gsp.x_stage_position or grid_square.x_stage_position
        )
        grid_square.y_stage_position = (
            gsp.y_stage_position or grid_square.y_stage_position
        )
        grid_square.readout_area_x = gsp.readout_area_x or grid_square.readout_area_x
        grid_square.readout_area_y = gsp.readout_area_y or grid_square.readout_area_y
        grid_square.thumbnail_size_x = (
            gsp.thumbnail_size_x or grid_square.thumbnail_size_x
        )
        grid_square.thumbnail_size_y = (
            gsp.thumbnail_size_y or grid_square.thumbnail_size_y
        )
        grid_square.pixel_size = gsp.pixel_size or grid_square.pixel_size
        grid_square.image = gsp.image or grid_square.image
        grid_squares.append(grid_square)

    if murfey.server._transport_object:
        int_grid_square_ids: list[int] = [
            gsid for gsid in grid_square_ids if gsid is not None
        ]
        murfey.server._transport_object.do_update_grid_squares(
            int_grid_square_ids, grid_square_group
        )
    # Complete murfey database registration
    for gs in grid_squares:
        murfey_db.add(gs)
    murfey_db.commit()
    return [gs.id for gs in grid_squares]


def handle_new_squares(
    session_id: int,
    is_tile: bool,
    grid_square_group: dict[int, GridSquareParameters],
    murfey_db: SQLModelSession,
):
    secured_grid_square_image_path = secure_path(
        Path(list(grid_square_group.values())[0].image)
    )
    if secured_grid_square_image_path and secured_grid_square_image_path.is_file():
        jpeg_size = Image.open(secured_grid_square_image_path).size
    else:
        jpeg_size = (0, 0)

    grid_squares: list[GridSquare] = []
    if murfey.server._transport_object:
        tag = list(grid_square_group.values())[0].tag
        atlas = murfey_db.exec(
            select(Atlas)
            .join(
                DataCollectionGroup,
                DataCollectionGroup.id == Atlas.dcg_id,
            )
            .where(DataCollectionGroup.session_id == session_id)
            .where(DataCollectionGroup.tag == tag)
            .where(Atlas.atlas_type == ("Tilescan" if is_tile else "ROI"))
        ).one()
        gs_ispyb_response = murfey.server._transport_object.do_insert_grid_squares(
            atlas.id, grid_square_group
        )
    else:
        # mock up response so that below still works
        gs_ispyb_response = {"success": False, "return_value": None}

    for gs_name, gsp in grid_square_group.items():
        grid_squares.append(
            GridSquare(
                id=(
                    gs_ispyb_response["return_value"][gs_name]
                    if gs_ispyb_response["success"]
                    and type(gs_ispyb_response["return_value"]) is dict
                    else None
                ),
                name=gs_name,
                session_id=session_id,
                tag=gsp.tag,
                x_location=gsp.x_location,
                y_location=gsp.y_location,
                x_stage_position=gsp.x_stage_position,
                y_stage_position=gsp.y_stage_position,
                readout_area_x=gsp.readout_area_x,
                readout_area_y=gsp.readout_area_y,
                thumbnail_size_x=gsp.thumbnail_size_x or jpeg_size[0],
                thumbnail_size_y=gsp.thumbnail_size_y or jpeg_size[1],
                pixel_size=gsp.pixel_size,
                image=str(secured_grid_square_image_path),
            )
        )

    # Complete murfey database registration
    for gs in grid_squares:
        murfey_db.add(gs)
    murfey_db.commit()
    return [gs.id for gs in grid_squares]


def register_grid_squares(
    session_id: int,
    grid_square_group: dict[int, GridSquareParameters],
    murfey_db: SQLModelSession,
    is_tile: bool = False,
):
    if not grid_square_group:
        return None

    for gsid, gsp in grid_square_group.items():
        # Calculate scaled down version of the image for registration to ISPyB first
        grid_square_group[gsid].collection_mode = "Single Particle"
        if gsp.x_location is not None:
            grid_square_group[gsid].x_location_scaled = int(gsp.x_location / 7.8)
        if gsp.y_location is not None:
            grid_square_group[gsid].y_location_scaled = int(gsp.y_location / 7.8)
        if gsp.height is not None:
            grid_square_group[gsid].height_scaled = int(gsp.height / 7.8)
        if gsp.width is not None:
            grid_square_group[gsid].width_scaled = int(gsp.width / 7.8)

    # Check which squares already exist
    sample = list(grid_square_group.values())[0].sample
    tag = list(grid_square_group.values())[0].tag
    if sample is not None:
        dcg = murfey_db.exec(
            select(DataCollectionGroup)
            .where(DataCollectionGroup.session_id == session_id)
            .where(DataCollectionGroup.sample == sample)
            .order_by(desc(DataCollectionGroup.id))
        ).first()
    else:
        dcg = murfey_db.exec(
            select(DataCollectionGroup)
            .where(DataCollectionGroup.session_id == session_id)
            .where(DataCollectionGroup.tag == tag)
            .order_by(desc(DataCollectionGroup.id))
        ).first()
    grid_square_query = murfey_db.exec(
        select(GridSquare)
        .where(GridSquare.tag == dcg.tag)
        .where(GridSquare.session_id == session_id)
    ).all()
    existing_square_names = [gs.name for gs in grid_square_query]

    square_ids = []
    existing_squares = {}
    new_squares = {}
    for gs_name, gsp in grid_square_group.items():
        if gs_name in existing_square_names:
            existing_squares[gs_name] = gsp
        else:
            new_squares[gs_name] = gsp
    # Existing squares can be updated in all databases
    if existing_squares:
        square_ids.extend(
            handle_existing_squares(grid_square_query, existing_squares, murfey_db)
        )
    # New squares need to be inserted
    if new_squares:
        square_ids.extend(
            handle_new_squares(session_id, is_tile, new_squares, murfey_db)
        )

    if not is_tile:
        handle_smartem_inserts(
            session_id,
            dcg.smartem_grid_uuid,
            grid_square_query,
            grid_square_group,
            murfey_db,
        )
    return square_ids


def register_tiles(
    session_id: int,
    tile_group: dict[int, GridSquareParameters],
    murfey_db: SQLModelSession,
):
    # Tiles get registered in murfey and ispyb as grid squares
    # Attached to Atlas with type "Tilescan"
    register_grid_squares(session_id, tile_group, murfey_db, is_tile=True)
    return {"success": True}


class RegisterGridSquareParameters(BaseModel):
    session_id: int
    grid_square_group: dict[int, GridSquareParameters]


def run_register_grid_squares(
    message: dict, murfey_db: SQLModelSession
) -> dict[str, bool]:
    # Validate incoming message using model
    register_grid_square_params = RegisterGridSquareParameters(**message)
    register_grid_squares(
        register_grid_square_params.session_id,
        register_grid_square_params.grid_square_group,
        murfey_db,
    )
    return {"success": True}


class RegisterTilesParameters(BaseModel):
    session_id: int
    tile_group: dict[int, GridSquareParameters]


def run_register_tiles(message: dict, murfey_db: SQLModelSession) -> dict[str, bool]:
    # Validate incoming message against Pydantic dictionary
    register_tiles_params = RegisterTilesParameters(**message)
    return register_tiles(
        register_tiles_params.session_id,
        register_tiles_params.tile_group,
        murfey_db,
    )
