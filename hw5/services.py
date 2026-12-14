from random import uniform
from time import sleep

from schemas import item_request


def predict(item: item_request) -> bool:
    sleep(uniform(0.1, 6.0))
    return not item.is_verified_seller and item.images_qty == 0
