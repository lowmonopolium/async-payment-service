from payment_service.api.routes.health import health_router
from payment_service.api.routes.payments import payments_router

__all__ = [
    "health_router",
    "payments_router",
]
