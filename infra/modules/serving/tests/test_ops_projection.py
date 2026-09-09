from datetime import UTC, datetime

from serving.ops_projection import load_serving_state


class _Ddb:
    def __init__(self) -> None:
        self.request = None
        self.query_request = None

    def query(self, **kwargs):  # noqa: ANN003
        self.query_request = kwargs
        return {
            "Items": [
                {
                    "SK": {"S": "INGREDIENT#ING-002"},
                    "ingredient_id": {"S": "ING-002"},
                    "current_quantity_projection": {"N": "31840"},
                    "unit": {"S": "g"},
                },
                {
                    "SK": {"S": "INGREDIENT#ING-001"},
                    "ingredient_id": {"S": "ING-001"},
                    "current_quantity_projection": {"N": "48200"},
                    "last_applied_sequence": {"N": "1133"},
                    "settled_sequence": {"N": "1011"},
                    "settled_quantity": {"N": "24800"},
                    "settlement_version": {"N": "1"},
                    "quantity_basis": {"S": "settled"},
                    "last_receipt_at": {"S": "2026-09-09T01:38:43+09:00"},
                },
            ]
        }

    def batch_get_item(self, **kwargs):  # noqa: ANN003
        self.request = kwargs
        return {
            "Responses": {
                "tablepulse-realtime": [
                    {
                        "SK": {"S": "SALES"},
                        "today_order_count": {"N": "1"},
                        "today_sales_amount": {"N": "9300"},
                        "recent_order_count_5m": {"N": "1"},
                        "provisional_updated_at": {
                            "S": "2026-09-08T16:00:00+00:00"
                        },
                    },
                    {
                        "SK": {"S": "MENU#MENU-001"},
                        "menu_id": {"S": "MENU-001"},
                        "business_day": {"S": "2026-09-08"},
                        "today_quantity_sold": {"N": "144"},
                        "today_order_count": {"N": "116"},
                        "today_sales_amount": {"N": "1339200"},
                    },
                ]
            }
        }


def test_load_serving_state_queries_inventory_and_maps_reference_names() -> None:
    ddb = _Ddb()
    state = load_serving_state(
        ddb,
        "tablepulse-realtime",
        "STORE-001",
        reference={
            "ingredients": {
                "ING-001": {"name": "쌀", "unit": "g"},
                "ING-002": {"name": "김치", "unit": "g"},
            }
        },
        now=datetime(2026, 9, 8, 16, 45, tzinfo=UTC),
    )

    request = ddb.request["RequestItems"]["tablepulse-realtime"]
    assert request["ConsistentRead"] is True
    assert [key["SK"]["S"] for key in request["Keys"]] == [
        "SALES",
        "MENU#MENU-001",
    ]
    assert ddb.query_request["KeyConditionExpression"].endswith(
        "begins_with(SK, :prefix)"
    )
    assert ddb.query_request["ConsistentRead"] is True
    assert state["inventory_count"] == 2
    assert state["inventory"][0]["ingredient_name"] == "쌀"
    assert state["inventory"][0]["current_quantity_projection"] == 48200
    assert state["inventory"][0]["settled_sequence"] == 1011
    assert state["inventory"][1]["ingredient_name"] == "김치"
    assert state["sales"]["is_current_business_day"] is True
    assert state["sales"]["business_day"] == "2026-09-09"
    assert state["menu"]["is_current_business_day"] is False


class _PagedDdb(_Ddb):
    def __init__(self) -> None:
        super().__init__()
        self.query_count = 0

    def query(self, **kwargs):  # noqa: ANN003
        self.query_count += 1
        if self.query_count == 1:
            return {
                "Items": [
                    {
                        "ingredient_id": {"S": "ING-002"},
                        "current_quantity_projection": {"N": "2"},
                    }
                ],
                "LastEvaluatedKey": {
                    "PK": {"S": "STORE#STORE-001"},
                    "SK": {"S": "INGREDIENT#ING-002"},
                },
            }
        self.query_request = kwargs
        return {
            "Items": [
                {
                    "ingredient_id": {"S": "ING-001"},
                    "current_quantity_projection": {"N": "1"},
                }
            ]
        }


def test_load_serving_state_follows_inventory_query_pagination() -> None:
    ddb = _PagedDdb()

    state = load_serving_state(ddb, "tablepulse-realtime", "STORE-001")

    assert ddb.query_count == 2
    assert ddb.query_request["ExclusiveStartKey"]["SK"]["S"] == (
        "INGREDIENT#ING-002"
    )
    assert [item["ingredient_id"] for item in state["inventory"]] == [
        "ING-001",
        "ING-002",
    ]
