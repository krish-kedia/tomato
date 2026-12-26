"""Restaurant discovery and server-authoritative menu endpoints."""

from fastapi import APIRouter, Depends, status
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import MenuItem, Restaurant
from app.db.session import get_db

router = APIRouter(prefix="/api/restaurants", tags=["Restaurants"])


class MenuItemOut(BaseModel):
    id: str
    restaurant_id: str
    name: str
    unit_price: float
    is_available: bool


class RestaurantOut(BaseModel):
    id: str
    name: str
    lat: float
    lng: float
    prep_time_minutes: int


@router.get("", response_model=list[RestaurantOut])
async def list_restaurants(db: AsyncSession = Depends(get_db)) -> list[RestaurantOut]:
    """List registered restaurants."""
    rows = (await db.scalars(select(Restaurant).order_by(Restaurant.created_at.desc()).limit(100))).all()
    return [
        RestaurantOut(
            id=r.id,
            name=r.name,
            lat=r.lat,
            lng=r.lng,
            prep_time_minutes=r.prep_time_minutes,
        )
        for r in rows
    ]


@router.get("/{restaurant_id}/menu", response_model=list[MenuItemOut])
async def get_restaurant_menu(
    restaurant_id: str,
    db: AsyncSession = Depends(get_db),
) -> list[MenuItemOut]:
    """Return available menu items and server-side prices for a restaurant."""
    restaurant = await db.get(Restaurant, restaurant_id)
    if restaurant is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="RESTAURANT_NOT_FOUND",
            message=f"Restaurant '{restaurant_id}' was not found",
        )
    items = (
        await db.scalars(
            select(MenuItem)
            .where(MenuItem.restaurant_id == restaurant_id, MenuItem.is_available.is_(True))
            .order_by(MenuItem.name.asc())
        )
    ).all()
    return [
        MenuItemOut(
            id=item.id,
            restaurant_id=item.restaurant_id,
            name=item.name,
            unit_price=float(item.unit_price),
            is_available=item.is_available,
        )
        for item in items
    ]
