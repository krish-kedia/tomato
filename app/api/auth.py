"""Authentication and role registration endpoints (M1)."""

from decimal import Decimal
from typing import Literal

from fastapi import APIRouter, Depends, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.security import (
    Actor,
    create_access_token,
    get_current_actor,
    hash_password,
    verify_password,
)
from app.db.models import MenuItem, Restaurant, Rider, User, new_id
from app.db.session import get_db

router = APIRouter(prefix="/api/auth", tags=["Auth"])

DEFAULT_MENU_CATALOG: tuple[tuple[str, Decimal], ...] = (
    ("Margherita Pizza", Decimal("299.00")),
    ("Classic Veg Burger", Decimal("179.00")),
    ("Paneer Tikka Bowl", Decimal("249.00")),
    ("Paneer Roll", Decimal("249.00")),
    ("Cold Brew Coffee", Decimal("119.00")),
)


class LocationInput(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


class RegisterRequest(BaseModel):
    email: EmailStr
    password: str = Field(..., min_length=6, max_length=128)
    name: str = Field(..., min_length=1, max_length=120)
    role: Literal["customer", "restaurant", "rider", "admin"] = "customer"
    location: LocationInput | None = None
    rider_capacity: int = Field(default=2, ge=1, le=10)


class LoginRequest(BaseModel):
    email: EmailStr
    password: str = Field(..., min_length=1, max_length=128)


class AuthResponse(BaseModel):
    id: str
    email: str
    name: str
    role: str
    token: str
    capacity: int | None = None


class MeResponse(BaseModel):
    id: str
    role: str
    entity_id: str | None = None


async def seed_default_menu(db: AsyncSession, restaurant_id: str) -> list[MenuItem]:
    """Attach standard menu items to a newly created restaurant."""
    items: list[MenuItem] = []
    for item_name, price in DEFAULT_MENU_CATALOG:
        item = MenuItem(
            id=new_id(),
            restaurant_id=restaurant_id,
            name=item_name,
            unit_price=price,
            is_available=True,
        )
        db.add(item)
        items.append(item)
    return items


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(payload: RegisterRequest, db: AsyncSession = Depends(get_db)) -> AuthResponse:
    """Register a user and create role-specific profile when applicable."""
    existing = await db.scalar(select(User).where(User.email == payload.email.lower()))
    if existing is not None:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="EMAIL_ALREADY_EXISTS",
            message="An account with this email already exists",
        )

    user_id = new_id()
    user = User(
        id=user_id,
        email=payload.email.lower(),
        password_hash=hash_password(payload.password),
        name=payload.name,
        role=payload.role,
    )
    db.add(user)
    await db.flush()

    entity_id: str | None = user_id
    capacity: int | None = None
    if payload.role == "restaurant":
        loc = payload.location or LocationInput(lat=12.9716, lng=77.5946)
        restaurant = Restaurant(
            id=user_id,
            owner_user_id=user_id,
            name=payload.name,
            lat=loc.lat,
            lng=loc.lng,
        )
        db.add(restaurant)
        await db.flush()
        await seed_default_menu(db, restaurant.id)
    elif payload.role == "rider":
        capacity = payload.rider_capacity
        rider = Rider(
            id=user_id,
            user_id=user_id,
            name=payload.name,
            capacity=capacity,
        )
        db.add(rider)

    await db.commit()
    token = create_access_token(actor_id=user_id, role=payload.role, entity_id=entity_id)
    return AuthResponse(
        id=user_id,
        email=user.email,
        name=user.name,
        role=user.role,
        token=token,
        capacity=capacity,
    )


@router.post("/login", response_model=AuthResponse)
async def login(payload: LoginRequest, db: AsyncSession = Depends(get_db)) -> AuthResponse:
    """Authenticate an existing user and issue a role-scoped JWT."""
    user = await db.scalar(select(User).where(User.email == payload.email.lower()))
    if user is None or not verify_password(payload.password, user.password_hash):
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_CREDENTIALS",
            message="Invalid email or password",
        )

    capacity: int | None = None
    if user.role == "rider":
        rider = await db.scalar(select(Rider).where(Rider.user_id == user.id))
        capacity = rider.capacity if rider else None

    token = create_access_token(actor_id=user.id, role=user.role, entity_id=user.id)
    return AuthResponse(
        id=user.id,
        email=user.email,
        name=user.name,
        role=user.role,
        token=token,
        capacity=capacity,
    )


@router.get("/me", response_model=MeResponse)
async def me(actor: Actor = Depends(get_current_actor)) -> MeResponse:
    """Return authenticated caller claims."""
    return MeResponse(id=actor.id, role=actor.role, entity_id=actor.entity_id)
