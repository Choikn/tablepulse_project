"""Restaurant Event Contract v1 shared by Generator and Backend."""

from restaurant_contract.event import EventEnvelope
from restaurant_contract.validator import RestaurantEventContract, restaurant_contract

__all__ = ["EventEnvelope", "RestaurantEventContract", "restaurant_contract"]
