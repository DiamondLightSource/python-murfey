import json
import logging

import requests

from murfey.util.config import get_security_config
from murfey.util.db import colour_columns
from murfey.util.models import AtlasParameters, FoilHoleParameters, GridSquareParameters

EXPEYE_TOKEN = get_security_config().expeye_token
EXPEYE_URL = get_security_config().expeye_url

logger = logging.getLogger(__name__)


def get(url: str) -> requests.Response:
    return requests.get(
        f"{EXPEYE_URL}/{url}", headers={"Authorization": f"access_token {EXPEYE_TOKEN}"}
    )


def post(url: str, json: dict | list | None = None) -> requests.Response:
    return requests.post(
        f"{EXPEYE_URL}/{url}",
        json=json or {},
        headers={"Authorization": f"Bearer {EXPEYE_TOKEN}"},
    )


def patch(url: str, json: dict | list | None = None) -> requests.Response:
    return requests.patch(
        f"{EXPEYE_URL}/{url}",
        json=json or {},
        headers={"Authorization": f"Bearer {EXPEYE_TOKEN}"},
    )


def insert_atlas(dcgid: int, atlas_parameters: AtlasParameters):
    atlas_json = {
        "atlasImage": atlas_parameters.image,
        "pixelSize": atlas_parameters.pixel_size,
        "cassetteSlot": atlas_parameters.cassette_slot,
        "mode": atlas_parameters.mode,
        "atlasType": atlas_parameters.atlas_type,
    }
    for column_name in colour_columns:
        if colour_present := getattr(atlas_parameters, column_name):
            atlas_json[column_name] = colour_present
    response = post(f"data-groups/{dcgid}/atlas", json=atlas_json)
    try:
        result = response.json()
    except json.JSONDecodeError:
        logger.error("Expeye json decode failed")
        return None
    if result.get("atlasId") is None:
        logger.error(f"Expeye atlas insert failed with {result}")
    return result.get("atlasId")


def update_atlas(atlas_id: int, atlas_parameters: AtlasParameters):
    atlas_json = {
        "atlasImage": atlas_parameters.image,
        "pixelSize": atlas_parameters.pixel_size,
        "cassetteSlot": atlas_parameters.cassette_slot,
        "mode": atlas_parameters.mode,
        "atlasType": atlas_parameters.atlas_type,
    }
    for column_name in colour_columns:
        if colour_present := getattr(atlas_parameters, column_name):
            atlas_json[column_name] = colour_present
    response = patch(f"atlas/{atlas_id}", json=atlas_json)
    try:
        result = response.json()
    except json.JSONDecodeError:
        logger.error("Expeye json decode failed")
        return None
    if result.get("atlasId") is None:
        logger.error(f"Expeye atlas update failed with {result}")
    return result.get("atlasId")


def insert_grid_squares(
    atlas_id: int,
    grid_square_group: dict[int, GridSquareParameters],
    colour_flags: dict | None = None,
):
    grid_squares = []
    for gs_name, gsp in grid_square_group.items():
        pixel_size = gsp.pixel_size
        if (
            pixel_size is not None
            and gsp.thumbnail_size_x is not None
            and gsp.readout_area_x is not None
        ):
            # currently hard coding the scale factor because of difficulties with
            # guaranteeing we have the atlas jpg and mrc sizes
            pixel_size *= gsp.readout_area_x / gsp.thumbnail_size_x
        new_grid_square = {
            "gridSquareLabel": gs_name,
            "gridSquareImage": gsp.image,
            "pixelLocationX": gsp.x_location_scaled,
            "pixelLocationY": gsp.y_location_scaled,
            "height": gsp.height_scaled,
            "width": gsp.width_scaled,
            "angle": gsp.angle,
            "stageLocationX": gsp.x_stage_position,
            "stageLocationY": gsp.y_stage_position,
            "pixelSize": pixel_size,
            "mode": gsp.collection_mode,
        }
        if colour_flags and colour_flags.get(gs_name):
            for column_name, value in colour_flags.items():
                if column_name in colour_columns:
                    new_grid_square[column_name] = value
        grid_squares.append(new_grid_square)
    response = post(f"atlas/{atlas_id}/grid-squares", json=grid_squares)
    try:
        result = response.json()
    except json.JSONDecodeError:
        logger.error("Expeye json decode failed")
        return None
    try:
        return {int(gs["gridSquareLabel"]): gs["gridSquareId"] for gs in result}
    except Exception:
        logger.error(f"Expeye grid square insert failed with {result}")
        return None


def update_grid_squares(
    grid_square_ids: list[int],
    grid_square_group: dict[int, GridSquareParameters],
    colour_flags: dict | None = None,
):
    pass


def insert_foil_holes(
    grid_square_id: int,
    scale_factor: float | None,
    foil_hole_parameters: list[FoilHoleParameters],
) -> dict | None:
    foil_holes = []
    for fhp in foil_hole_parameters:
        pixel_size = fhp.pixel_size
        diameter = int(fhp.diameter) if fhp.diameter else None
        x_location = int(fhp.x_location) if fhp.x_location else None
        y_location = int(fhp.y_location) if fhp.y_location else None
        if (
            fhp.thumbnail_size_x is not None
            and fhp.readout_area_x is not None
            and pixel_size is not None
        ):
            pixel_size *= fhp.readout_area_x / fhp.thumbnail_size_x
        if scale_factor:
            diameter = int(fhp.diameter * scale_factor) if fhp.diameter else None
            x_location = int(fhp.x_location * scale_factor) if fhp.x_location else None
            y_location = int(fhp.y_location * scale_factor) if fhp.y_location else None
        foil_holes.append(
            {
                "foilHoleLabel": str(fhp.name),
                "foilHoleImage": fhp.image,
                "pixelLocationX": x_location,
                "pixelLocationY": y_location,
                "diameter": diameter,
                "stageLocationX": fhp.x_stage_position,
                "stageLocationY": fhp.y_stage_position,
                "qualityIndicator": fhp.quality_indicator,
                "pixelSize": pixel_size,
            }
        )
    response = post(f"grid-squares/{grid_square_id}/foil-holes", json=foil_holes)
    try:
        result = response.json()
    except json.JSONDecodeError:
        logger.error("Expeye json decode failed")
        return None
    try:
        return {int(fh["foilHoleLabel"]): fh["foilHoleId"] for fh in result}
    except Exception:
        logger.error(f"Expeye foil hole insert failed with {result}")
        return None


def update_foil_holes(
    grid_square_id: int,
    scale_factor: float,
    foil_hole_ids: list[int],
    foil_hole_parameters: list[FoilHoleParameters],
) -> dict | None:
    foil_holes = []
    for fhid, fhp in zip(foil_hole_ids, foil_hole_parameters):
        foil_hole_dict: dict = {"foilHoleId": fhid}
        if fhp.image:
            foil_hole_dict["foilHoleImage"] = fhp.image
        if fhp.x_location:
            foil_hole_dict["pixelLocationX"] = int(fhp.x_location * scale_factor)
        if fhp.y_location:
            foil_hole_dict["pixelLocationY"] = int(fhp.y_location * scale_factor)
        if fhp.diameter is not None:
            foil_hole_dict["diameter"] = int(fhp.diameter * scale_factor)
        if fhp.x_stage_position:
            foil_hole_dict["stageLocationX"] = fhp.x_stage_position
        if fhp.y_stage_position:
            foil_hole_dict["stageLocationY"] = fhp.y_stage_position
        if fhp.quality_indicator:
            foil_hole_dict["qualityIndicator"] = fhp.quality_indicator
        if (
            fhp.readout_area_x is not None
            and fhp.thumbnail_size_x is not None
            and fhp.pixel_size is not None
        ):
            foil_hole_dict["pixelSize"] = fhp.pixel_size * (
                fhp.readout_area_x / fhp.thumbnail_size_x
            )
        foil_holes.append(foil_hole_dict)
    response = patch(f"grid-squares/{grid_square_id}/foil-holes", json=foil_holes)
    try:
        result = response.json()
    except json.JSONDecodeError:
        return None
    try:
        return {int(fh["foilHoleLabel"]): fh["foilHoleId"] for fh in result}
    except Exception:
        logger.error(f"Expeye foil hole update failed with {result}")
        return None
