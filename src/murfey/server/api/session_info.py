import re
from datetime import datetime
from logging import getLogger
from pathlib import Path

import requests
from fastapi import APIRouter, Depends, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel
from sqlalchemy import func
from sqlmodel import Session as SQLModelSession, select

import murfey.server
import murfey.server.api.websocket as ws
import murfey.server.prometheus as prom
import murfey.util.db as MurfeyDB
from murfey.server.api import templates
from murfey.server.api.auth import (
    MurfeyInstrumentNameFrontend as MurfeyInstrumentName,
    MurfeySessionIDFrontend as MurfeySessionID,
    validate_token,
)
from murfey.server.api.session_shared import (
    find_upstream_visits as _find_upstream_visits,
    gather_upstream_files as _gather_upstream_files,
    gather_upstream_tiffs as _gather_upstream_tiffs,
    get_foil_hole as _get_foil_hole,
    get_foil_holes_from_grid_square as _get_foil_holes_from_grid_square,
    get_grid_squares as _get_grid_squares,
    get_grid_squares_from_dcg as _get_grid_squares_from_dcg,
    get_tiff_file as _get_tiff_file,
    get_upstream_file as _get_upstream_file,
    remove_session_by_id,
)
from murfey.server.ispyb import get_all_ongoing_visits
from murfey.server.murfey_db import murfey_db
from murfey.util import sanitise
from murfey.util.config import get_machine_config
from murfey.util.models import UpstreamFileRequestInfo, Visit

logger = getLogger("murfey.server.api.session_info")

router = APIRouter(
    prefix="/session_info",
    dependencies=[Depends(validate_token)],
    tags=["Session Info: General"],
)


@router.get("/instruments/{instrument_name}/health/")
def health_check(instrument_name: MurfeyInstrumentName):
    try:
        get_all_ongoing_visits(instrument_name)
        ispyb_connection = True
    except Exception:
        ispyb_connection = False
    if murfey.server._transport_object:
        rabbitmq_connection = murfey.server._transport_object.transport.is_connected()
    else:
        rabbitmq_connection = False
    return {
        "ispyb_connection": ispyb_connection,
        "rabbitmq_connection": rabbitmq_connection,
    }


@router.get("/connections/")
def connections_check():
    return {"connections": list(ws.manager.active_connections.keys())}


@router.get("/instruments/{instrument_name}/machine")
def machine_info_by_instrument(
    instrument_name: MurfeyInstrumentName,
):
    return get_machine_config(instrument_name)[instrument_name]


@router.get("/instruments/{instrument_name}/smartem")
def check_smartem_availability(instrument_name: str):
    machine_config = get_machine_config(instrument_name)[instrument_name]
    return {"available": bool(machine_config.smartem_api_url)}


@router.get("/instruments/{instrument_name}/visits_raw", response_model=list[Visit])
def get_current_visits(instrument_name: MurfeyInstrumentName):
    logger.debug(
        f"Received request to look up ongoing visits for {sanitise(instrument_name)}"
    )
    return get_all_ongoing_visits(instrument_name)


@router.get("/instruments/{instrument_name}/visits/")
def all_visit_info(instrument_name: MurfeyInstrumentName, request: Request):
    visits = get_all_ongoing_visits(instrument_name)

    if visits:
        return_query = [
            {
                "Start date": visit.start,
                "End date": visit.end,
                "Visit name": visit.name,
                "Time remaining": str(visit.end - datetime.now()),
            }
            for visit in visits
        ]  # "Proposal title": visit.proposal_title
        logger.debug(
            f"{len(visits)} visits active for {sanitise(instrument_name)=}: {', '.join(v.name for v in visits)}"
        )
        return templates.TemplateResponse(
            request=request,
            name="activevisits.html",
            context={"info": return_query, "microscope": instrument_name},
        )
    else:
        logger.debug(f"No visits identified for {sanitise(instrument_name)=}")
        return templates.TemplateResponse(
            request=request,
            name="activevisits.html",
            context={"info": [], "microscope": instrument_name},
        )


@router.get(
    "/sessions/{session_id}/rsyncers", response_model=list[MurfeyDB.RsyncInstance]
)
def get_rsyncers_for_client(
    session_id: MurfeySessionID, db: SQLModelSession = murfey_db
):
    rsync_instances = db.exec(
        select(MurfeyDB.RsyncInstance).where(
            MurfeyDB.RsyncInstance.session_id == session_id
        )
    )
    return rsync_instances.all()


class SessionClients(BaseModel):
    session: MurfeyDB.Session
    clients: list[MurfeyDB.ClientEnvironment]


@router.get("/sessions/{session_id}")
async def get_session(
    session_id: MurfeySessionID, db: SQLModelSession = murfey_db
) -> SessionClients:
    session = db.exec(
        select(MurfeyDB.Session).where(MurfeyDB.Session.id == session_id)
    ).one()
    clients = db.exec(
        select(MurfeyDB.ClientEnvironment).where(
            MurfeyDB.ClientEnvironment.session_id == session_id
        )
    ).all()
    return SessionClients(session=session, clients=clients)


@router.get("/sessions")
async def get_sessions(db: SQLModelSession = murfey_db):
    sessions = db.exec(select(MurfeyDB.Session)).all()
    clients = db.exec(select(MurfeyDB.ClientEnvironment)).all()
    res = []
    for sess in sessions:
        r = {"session": sess, "clients": []}
        for cl in clients:
            if cl.session_id == sess.id:
                r["clients"].append(cl)
        res.append(r)
    return res


class NewSessionInfo(BaseModel):
    visit: str  # Alphanumeric hyphenated code
    name: str  # Human-readable description
    end_time: datetime | None = None


@router.post("/instruments/{instrument_name}/sessions/new")
def create_session(
    instrument_name: MurfeyInstrumentName,
    session_info: NewSessionInfo,
    db: SQLModelSession = murfey_db,
) -> int:
    # For 'visit', keep only alphanumerics, hyphens, and underscores
    visit_cleaned = re.sub(r"[^A-Za-z0-9_-]", "", sanitise(session_info.visit))

    # For 'name' (human-readable description), keep:
    # - alphanumerics
    # - spaces
    # - hyphens
    # - underscores
    # - forward slashes
    # - round and square brackets
    # - periods
    # - commas
    # - ampersands
    # - pluses
    # - single/double quotes
    name_cleaned = re.sub(
        r'[^\w\s\-/()\[\].,&+\'"]',
        "",
        sanitise(session_info.name),
    )

    # Add to database
    session = MurfeyDB.Session(
        name=name_cleaned,
        visit=visit_cleaned,
        instrument_name=instrument_name,
        visit_end_time=session_info.end_time,
    )
    db.add(session)
    db.commit()
    session_id = session.id

    # Add a Prometheus label for the session if an end time is set
    if session_info.end_time:
        prom.alert_end_time.labels(
            microscope=instrument_name, visit=session_info.visit
        ).set(session_info.end_time.timestamp())

    return session_id


@router.post("/sessions/{session_id}")
def update_session(
    session_id: MurfeySessionID,
    process: bool = True,
    smartem_acquisition_uuid: str | None = None,
    db: SQLModelSession = murfey_db,
) -> None:
    session = db.exec(
        select(MurfeyDB.Session).where(MurfeyDB.Session.id == session_id)
    ).one()
    session.process = process
    session.smartem_acquisition_uuid = smartem_acquisition_uuid
    db.add(session)
    db.commit()
    return None


@router.delete("/sessions/{session_id}")
def remove_session(session_id: MurfeySessionID, db: SQLModelSession = murfey_db):
    remove_session_by_id(session_id, db)


@router.get("/instruments/{instrument_name}/visits/{visit_name}/sessions")
def get_sessions_with_visit(
    instrument_name: MurfeyInstrumentName,
    visit_name: str,
    db: SQLModelSession = murfey_db,
) -> list[MurfeyDB.Session]:
    sessions = db.exec(
        select(MurfeyDB.Session)
        .where(MurfeyDB.Session.instrument_name == instrument_name)
        .where(MurfeyDB.Session.visit == visit_name)
    ).all()
    return sessions


@router.get("/instruments/{instrument_name}/sessions")
async def get_sessions_by_instrument_name(
    instrument_name: MurfeyInstrumentName, db: SQLModelSession = murfey_db
) -> list[MurfeyDB.Session]:
    sessions = db.exec(
        select(MurfeyDB.Session).where(
            MurfeyDB.Session.instrument_name == instrument_name
        )
    ).all()
    return sessions


@router.get("/sessions/{session_id}/data_collection_groups")
def get_dc_groups(
    session_id: MurfeySessionID, db: SQLModelSession = murfey_db
) -> dict[str, MurfeyDB.DataCollectionGroup]:
    data_collection_groups = db.exec(
        select(MurfeyDB.DataCollectionGroup).where(
            MurfeyDB.DataCollectionGroup.session_id == session_id
        )
    ).all()
    return {dcg.tag: dcg for dcg in data_collection_groups}


@router.get("/sessions/{session_id}/data_collection_groups/{dcgid}/data_collections")
def get_data_collections(
    session_id: MurfeySessionID, dcgid: int, db: SQLModelSession = murfey_db
) -> list[MurfeyDB.DataCollection]:
    data_collections = db.exec(
        select(MurfeyDB.DataCollection).where(MurfeyDB.DataCollection.dcg_id == dcgid)
    ).all()
    return data_collections


@router.get("/sessions/{session_id}/movies/preprocessed")
async def get_preprocessed_movie_count(
    session_id: MurfeySessionID,
    db: SQLModelSession = murfey_db,
):
    """
    Helper function that counts the number of movies for the current session that have
    been preprocessed or not, and returns the result as a dictionary.
    """
    grouped_movies = db.exec(
        select(MurfeyDB.Movie.preprocessed, func.count().label("number"))
        .join(
            MurfeyDB.DataCollection,
            MurfeyDB.Movie.data_collection_id == MurfeyDB.DataCollection.id,
        )
        .join(
            MurfeyDB.DataCollectionGroup,
            MurfeyDB.DataCollection.dcg_id == MurfeyDB.DataCollectionGroup.id,
        )
        .join(
            MurfeyDB.Session,
            MurfeyDB.DataCollectionGroup.session_id == MurfeyDB.Session.id,
        )
        .where(MurfeyDB.Session.id == session_id)
        .group_by(MurfeyDB.Movie.preprocessed)
    ).all()
    preprocessed_movies = {
        "complete": 0,
        "incomplete": 0,
    }
    for preprocessed, number in grouped_movies:
        if preprocessed:
            preprocessed_movies["complete"] = number
        else:
            preprocessed_movies["incomplete"] = number
    return preprocessed_movies


@router.get("/clients")
async def get_clients(db: SQLModelSession = murfey_db):
    clients = db.exec(select(MurfeyDB.ClientEnvironment)).all()
    return clients


class CurrentGainRef(BaseModel):
    path: str


@router.put("/sessions/{session_id}/current_gain_ref")
def update_current_gain_ref(
    session_id: MurfeySessionID,
    new_gain_ref: CurrentGainRef,
    db: SQLModelSession = murfey_db,
):
    session = db.exec(
        select(MurfeyDB.Session).where(MurfeyDB.Session.id == session_id)
    ).one()
    session.current_gain_ref = new_gain_ref.path
    db.add(session)

    session_processing_parameters = db.exec(
        select(MurfeyDB.SessionProcessingParameters).where(
            MurfeyDB.SessionProcessingParameters.session_id == session_id
        )
    ).all()
    if session_processing_parameters:
        session_processing_parameters[0].gain_ref = new_gain_ref.path
        db.add(session_processing_parameters[0])

    db.commit()


# Endpoints for turning alerts on and off


@router.get("/silences/{instrument_name}")
def get_silences(instrument_name: MurfeyInstrumentName):
    all_configs = get_machine_config()
    valid_instrument_names = list(all_configs.keys())
    if instrument_name in valid_instrument_names:
        index = valid_instrument_names.index(instrument_name)
        query_params = f"filter=microscope={sanitise(valid_instrument_names[index])}"
    else:
        logger.warning(
            f"invalid query parameters for get alerts on {sanitise(instrument_name)}"
        )
        return []
    machine_config = all_configs[instrument_name]
    alertmanager_url = machine_config.alertmanager_url
    if not alertmanager_url:
        logger.warning(f"alertmanager_url not set for {sanitise(instrument_name)}")
        return []
    response = requests.get(f"{alertmanager_url}/api/v2/silences?{query_params}")
    if response.status_code != 200:
        logger.warning(
            f"Get silences for {sanitise(instrument_name)} received status {response.status_code} from alertmanager API"
        )
    active_silences = []
    for silence in response.json():
        if silence["status"]["state"] == "active":
            active_silences.append(silence)
    return active_silences


@router.post("/silences/{instrument_name}")
def create_silence(
    instrument_name: MurfeyInstrumentName, end_time: datetime
) -> JSONResponse:
    machine_config = machine_info_by_instrument(instrument_name)
    alertmanager_url = machine_config.alertmanager_url
    if not alertmanager_url:
        logger.warning(f"alertmanager_url not set for {sanitise(instrument_name)}")
        return JSONResponse(
            status_code=500, content="URL not set. Could not turn off alerts"
        )
    start_time = datetime.now().astimezone().isoformat()
    end_time_str = end_time.astimezone().isoformat()
    silence_json = {
        "matchers": [
            {"name": "microscope", "value": instrument_name, "isRegex": False}
        ],
        "createdBy": "murfey",
        "annotations": {"description": f"Silence for alerts on {instrument_name}"},
        "comment": "silence created from murfey",
        "status": {"state": "active"},
        "startsAt": str(start_time),
        "endsAt": str(end_time_str),
    }
    response = requests.post(f"{alertmanager_url}/api/v2/silences", json=silence_json)
    if response.status_code != 200:
        logger.warning(
            f"Create silence for {sanitise(instrument_name)} received status {response.status_code} from alertmanager API"
        )
    return JSONResponse(
        status_code=response.status_code, content=response.json()
    )  # return a response with same data and code as from alertmanager


@router.delete(
    "/silences/{instrument_name}"
)  # delete all silences for given microscope
def delete_silences(instrument_name: MurfeyInstrumentName):
    machine_config = machine_info_by_instrument(instrument_name)
    alertmanager_url = machine_config.alertmanager_url
    if not alertmanager_url:
        logger.warning(f"alertmanager_url not set for {sanitise(instrument_name)}")
        return JSONResponse(status_code=500, content="URL not set")
    silences = get_silences(instrument_name)
    if not silences:
        return {"success": False}
    for silence in silences:
        id = silence["id"]
        response = requests.delete(f"{alertmanager_url}/api/v2/silence/{id}")
        if response.status_code != 200:
            logger.warning(
                f"Delete silence {id} for {sanitise(instrument_name)} received status {response.status_code} from alertmanager API"
            )
    return response  # returns final response in loop


spa_router = APIRouter(
    prefix="/session_info/spa",
    dependencies=[Depends(validate_token)],
    tags=["Session Info: SPA"],
)


class ProcessingDetails(BaseModel):
    data_collection_group: MurfeyDB.DataCollectionGroup
    data_collections: list[MurfeyDB.DataCollection]
    processing_jobs: list[MurfeyDB.ProcessingJob]
    relion_params: MurfeyDB.SPARelionParameters
    feedback_params: MurfeyDB.ClassificationFeedbackParameters


@spa_router.get("/sessions/{session_id}/spa_processing_parameters")
def get_spa_proc_param_details(
    session_id: MurfeySessionID, db: SQLModelSession = murfey_db
) -> list[ProcessingDetails] | None:
    params = db.exec(
        select(
            MurfeyDB.DataCollectionGroup,
            MurfeyDB.DataCollection,
            MurfeyDB.ProcessingJob,
            MurfeyDB.SPARelionParameters,
            MurfeyDB.ClassificationFeedbackParameters,
        )
        .where(MurfeyDB.DataCollectionGroup.session_id == session_id)
        .where(MurfeyDB.DataCollectionGroup.id == MurfeyDB.DataCollection.dcg_id)
        .where(MurfeyDB.DataCollection.id == MurfeyDB.ProcessingJob.dc_id)
        .where(MurfeyDB.SPARelionParameters.pj_id == MurfeyDB.ProcessingJob.id)
        .where(
            MurfeyDB.ClassificationFeedbackParameters.pj_id == MurfeyDB.ProcessingJob.id
        )
    ).all()
    if not params:
        return None
    unique_dcg_indices = []
    dcg_ids = []
    for i, p in enumerate(params):
        if p[0].id not in dcg_ids:
            dcg_ids.append(p[0].id)
            unique_dcg_indices.append(i)

    def _parse(ps, i, dcg_id):
        res = []
        for p in ps:
            if p[0].id == dcg_id:
                if p[i] not in res:
                    res.append(p[i])
        return res

    return [
        ProcessingDetails(
            data_collection_group=params[i][0],
            data_collections=_parse(params, 1, d),
            processing_jobs=_parse(params, 2, d),
            relion_params=_parse(params, 3, d)[0],
            feedback_params=_parse(params, 4, d)[0],
        )
        for i, d in zip(unique_dcg_indices, dcg_ids)
    ]


@spa_router.get(
    "/sessions/{session_id}/data_collection_groups/{dcgid}/grid_squares/{gsid}/foil_holes/{fhid}/num_movies"
)
def get_number_of_movies_from_foil_hole(
    session_id: int, dcgid: int, gsid: int, fhid: int, db: SQLModelSession = murfey_db
) -> int:
    movies = db.exec(
        select(
            MurfeyDB.Movie,
            MurfeyDB.FoilHole,
            MurfeyDB.GridSquare,
            MurfeyDB.DataCollectionGroup,
        )
        .where(MurfeyDB.Movie.foil_hole_id == MurfeyDB.FoilHole.id)
        .where(MurfeyDB.FoilHole.name == fhid)
        .where(MurfeyDB.FoilHole.grid_square_id == MurfeyDB.GridSquare.id)
        .where(MurfeyDB.GridSquare.name == gsid)
        .where(MurfeyDB.GridSquare.session_id == session_id)
        .where(MurfeyDB.GridSquare.tag == MurfeyDB.DataCollectionGroup.tag)
        .where(MurfeyDB.DataCollectionGroup.id == dcgid)
    ).all()
    return len(movies)


@spa_router.get("/sessions/{session_id}/grid_squares")
def get_grid_squares(session_id: MurfeySessionID, db: SQLModelSession = murfey_db):
    return _get_grid_squares(session_id, db)


@spa_router.get("/sessions/{session_id}/data_collection_groups/{dcgid}/grid_squares")
def get_grid_squares_from_dcg(
    session_id: MurfeySessionID, dcgid: int, db: SQLModelSession = murfey_db
) -> list[MurfeyDB.GridSquare]:
    return _get_grid_squares_from_dcg(session_id, dcgid, db)


@spa_router.get(
    "/sessions/{session_id}/data_collection_groups/{dcgid}/grid_squares/{gsid}/foil_holes"
)
def get_foil_holes_from_grid_square(
    session_id: MurfeySessionID, dcgid: int, gsid: int, db: SQLModelSession = murfey_db
) -> list[MurfeyDB.FoilHole]:
    return _get_foil_holes_from_grid_square(session_id, dcgid, gsid, db)


@spa_router.get("/sessions/{session_id}/foil_hole/{fh_name}")
def get_foil_hole(
    session_id: MurfeySessionID, fh_name: int, db: SQLModelSession = murfey_db
) -> dict[str, int]:
    return _get_foil_hole(session_id, fh_name, db)


tomo_router = APIRouter(
    prefix="/session_info/tomo",
    dependencies=[Depends(validate_token)],
    tags=["Session Info: CryoET"],
)


@tomo_router.get("/sessions/{session_id}/tilt_series/{tilt_series_tag}/tilts")
def get_tilts(
    session_id: MurfeySessionID, tilt_series_tag: str, db: SQLModelSession = murfey_db
) -> dict[str, list[str]]:
    res = db.exec(
        select(MurfeyDB.TiltSeries, MurfeyDB.Tilt)
        .where(MurfeyDB.TiltSeries.tag == tilt_series_tag)
        .where(MurfeyDB.TiltSeries.session_id == session_id)
        .where(MurfeyDB.Tilt.tilt_series_id == MurfeyDB.TiltSeries.id)
    ).all()
    tilts: dict[str, list[str]] = {}
    for el in res:
        if tilts.get(el[1].rsync_source):
            tilts[el[1].rsync_source].append(el[2].movie_path)
        else:
            tilts[el[1].rsync_source] = [el[2].movie_path]
    return tilts


correlative_router = APIRouter(
    prefix="/session_info/correlative",
    dependencies=[Depends(validate_token)],
    tags=["Session Info: Correlative Imaging"],
)


@correlative_router.get("/sessions/{session_id}/upstream_visits")
async def find_upstream_visits(
    session_id: MurfeySessionID, db: SQLModelSession = murfey_db
):
    return _find_upstream_visits(session_id=session_id, db=db)


@correlative_router.get(
    "/visits/{visit_name}/sessions/{session_id}/upstream_file_paths"
)
async def gather_upstream_files(
    visit_name: str,
    session_id: MurfeySessionID,
    upstream_file_request: UpstreamFileRequestInfo,
    db: SQLModelSession = murfey_db,
):
    return _gather_upstream_files(
        session_id=session_id,
        upstream_instrument=upstream_file_request.upstream_instrument,
        upstream_visit_path=upstream_file_request.upstream_visit_path,
        search_strings=upstream_file_request.search_strings,
        db=db,
    )


@correlative_router.get(
    "/visits/{visit_name}/sessions/{session_id}/upstream_file/{upstream_file_path:path}"
)
async def get_upstream_file(
    visit_name: str,
    session_id: MurfeySessionID,
    upstream_file_path: Path,
    db: SQLModelSession = murfey_db,
):
    upstream_file = _get_upstream_file(upstream_file_path)
    return (
        FileResponse(path=upstream_file) if upstream_file is not None else upstream_file
    )


@correlative_router.get(
    "/visits/{visit_name}/sessions/{session_id}/upstream_tiff_paths"
)
async def gather_upstream_tiffs(
    visit_name: str, session_id: int, db: SQLModelSession = murfey_db
):
    return _gather_upstream_tiffs(visit_name=visit_name, session_id=session_id, db=db)


@correlative_router.get(
    "/visits/{visit_name}/sessions/{session_id}/upstream_tiff/{tiff_path:path}"
)
async def get_tiff_file(
    visit_name: str, session_id: int, tiff_path: str, db: SQLModelSession = murfey_db
):
    tiff_file = _get_tiff_file(
        visit_name=visit_name, session_id=session_id, tiff_path=tiff_path, db=db
    )
    return FileResponse(path=tiff_file) if isinstance(tiff_file, Path) else tiff_file
