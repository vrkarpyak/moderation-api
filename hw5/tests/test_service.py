from unittest.mock import Mock

import pytest

import services
from schemas import item_request


@pytest.mark.parametrize(
    "is_verified_seller, images_qty, expected",
    [
        (True, 0, False),
        (True, 1, False),
        (True, 3, False),
        (False, 0, True),
        (False, 1, False),
        (False, 3, False),
    ],
)
def test_predict(item_data, is_verified_seller, images_qty, expected):
    item_data["is_verified_seller"] = is_verified_seller
    item_data["images_qty"] = images_qty
    item = item_request(**item_data)

    result = services.predict(item)

    assert result is expected


def test_model_delay(item_data, model_sleep, monkeypatch):
    random_delay = Mock(return_value=1.5)
    monkeypatch.setattr(services, "uniform", random_delay)

    services.predict(item_request(**item_data))

    random_delay.assert_called_once_with(0.1, 6.0)
    model_sleep.assert_called_once_with(1.5)
