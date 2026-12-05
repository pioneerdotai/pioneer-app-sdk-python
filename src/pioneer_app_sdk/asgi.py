"""Helpers for raw ASGI scopes, including Starlette, FastAPI and Reflex."""

from collections.abc import Mapping

from ._context import AppServerContext, UserContext


def authenticate_request(context: AppServerContext, scope: Mapping) -> UserContext:
    """Authenticate HTTP or WebSocket headers before trusting the user ID."""
    return context.authenticate_request(scope.get("headers", ()))


def authenticate_service_request(context: AppServerContext, scope: Mapping) -> None:
    """Authenticate a service request such as Gateway readiness."""
    context.authenticate_service_request(scope.get("headers", ()))
