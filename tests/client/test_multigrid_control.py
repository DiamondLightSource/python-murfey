from datetime import datetime
from unittest.mock import MagicMock

from pytest_mock import MockerFixture

from murfey.client.multigrid_control import MultigridController
from tests.conftest import ExampleVisit

visit_name = f"{ExampleVisit.proposal_code}{ExampleVisit.proposal_number}-{ExampleVisit.visit_number}"
instrument_name = ExampleVisit.instrument_name
session_id = ExampleVisit.murfey_session_id


def test_multigrid_controller_initialises(
    mocker: MockerFixture,
):
    # Set up mock values
    murfey_url = "https://murfey.com"

    # Mock the timestamp returned by 'datetime'
    server_time = 123456789
    current_time = datetime.fromtimestamp(234567890)
    mock_datetime = mocker.patch("murfey.client.multigrid_control.datetime")
    mock_datetime.now.return_value = current_time
    mock_datetime.fromtimestamp.return_value = datetime.fromtimestamp(server_time)

    # Mock the machine config
    rsync_url = "123.456.789.0"
    rsync_module = "data"
    software_versions: dict[str, str] = {}
    data_required_substrings: dict[str, dict[str, list[str]]] = {}
    machine_config_json = {
        "rsync_url": rsync_url,
        "rsync_module": rsync_module,
        "software_versions": software_versions,
        "data_required_substrings": data_required_substrings,
    }
    mocker.patch(
        "murfey.client.multigrid_control.get_machine_config_client",
        return_value=machine_config_json,
    )

    mock_get_timestamp_response = MagicMock()
    mock_get_timestamp_response.json.return_value = {
        "timestamp": server_time,
    }
    mock_capture_get = mocker.patch(
        "murfey.client.multigrid_control.capture_get",
        return_value=mock_get_timestamp_response,
    )

    # Initialise the controller and check that its attributes are as expected
    controller = MultigridController(
        sources=[],
        visit=visit_name,
        instrument_name=instrument_name,
        session_id=session_id,
        murfey_url=murfey_url,
    )
    assert controller.murfey_url == murfey_url
    assert controller.rsync_url == rsync_url
    assert controller.rsync_module == rsync_module
    assert not controller.finalising
    assert not controller.dormant
    assert controller.multigrid_watcher_active
    assert controller.do_transfer
    assert not controller.dummy_dc
    assert controller.force_mdoc_metadata
    assert controller.rsync_restarts == []
    assert controller.rsync_processes == {}
    assert controller.analysers == {}
    assert controller.data_collection_parameters == {}
    assert controller.token == ""
    assert not controller.serialem
    assert controller.acquisition_uuid is None
    assert controller._machine_config == machine_config_json
    assert controller.visit_end_time is None
    assert controller.server_time_offset == current_time - datetime.fromtimestamp(
        server_time
    )

    mock_capture_get.assert_called_once_with(
        base_url=controller.murfey_url,
        router_name="session_control.router",
        function_name="get_current_timestamp",
        token="",
    )
