from datetime import datetime
from logging import getLogger
from pathlib import Path

import sqlalchemy
from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlmodel import Session, select

from murfey.server.api.auth import (
    MurfeySessionIDFrontend as MurfeySessionID,
    validate_token,
)
from murfey.server.murfey_db import murfey_db
from murfey.util.db import SessionProcessingParameters

logger = getLogger("murfey.server.api.processing_parameters")

router = APIRouter(
    prefix="/session_parameters",
    dependencies=[Depends(validate_token)],
    tags=["Processing Parameters"],
)


class EditableSessionProcessingParameters(BaseModel):
    gain_ref: str = ""
    dose_per_frame: float | None = None
    eer_fractionation: int | None = None
    symmetry: str = ""
    run_class3d: bool | None = None


@router.get("/sessions/{session_id}/session_processing_parameters")
def get_session_processing_parameters(
    session_id: MurfeySessionID, db: Session = murfey_db
) -> EditableSessionProcessingParameters | None:
    try:
        proc_params = db.exec(
            select(SessionProcessingParameters).where(
                SessionProcessingParameters.session_id == session_id
            )
        ).one()
    except sqlalchemy.exc.NoResultFound:
        return None
    return EditableSessionProcessingParameters(
        gain_ref=proc_params.gain_ref,
        dose_per_frame=proc_params.dose_per_frame,
        eer_fractionation=proc_params.eer_fractionation,
        symmetry=proc_params.symmetry,
        run_class3d=proc_params.run_class3d,
    )


@router.post("/sessions/{session_id}/session_processing_parameters")
def set_session_processing_parameters(
    session_id: MurfeySessionID,
    edited_parameters: EditableSessionProcessingParameters,
    db: Session = murfey_db,
) -> EditableSessionProcessingParameters:
    proc_params = db.exec(
        select(SessionProcessingParameters).where(
            SessionProcessingParameters.session_id == session_id
        )
    ).one()
    proc_params.gain_ref = edited_parameters.gain_ref or proc_params.gain_ref
    proc_params.dose_per_frame = (
        edited_parameters.dose_per_frame or proc_params.dose_per_frame
    )
    proc_params.eer_fractionation = (
        edited_parameters.eer_fractionation or proc_params.eer_fractionation
    )

    if (
        proc_params.eer_fractionation_file
        and Path(proc_params.eer_fractionation_file).is_file()
        and proc_params.eer_fractionation
    ):
        # If we already have an eer fractionation file, make an updated one
        old_eer_path = Path(proc_params.eer_fractionation_file)
        with open(old_eer_path, "r") as old_frac_file:
            frac_data = old_frac_file.read()
        num_eer_frames = frac_data.split()[0]
        new_eer_path = (
            old_eer_path.parent
            / f"{old_eer_path.stem}_{datetime.now().isoformat()}.txt"
        )
        with open(new_eer_path, "w") as new_frac_file:
            new_frac_file.write(
                f"{num_eer_frames} {proc_params.eer_fractionation} {proc_params.dose_per_frame / proc_params.eer_fractionation}"
            )
        proc_params.eer_fractionation_file = str(new_eer_path)

    proc_params.symmetry = edited_parameters.symmetry or proc_params.symmetry
    if edited_parameters.run_class3d is not None:
        proc_params.run_class3d = edited_parameters.run_class3d
    db.add(proc_params)
    db.commit()
    db.close()
    return edited_parameters
