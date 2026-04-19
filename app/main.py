import csv
import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Integer, String, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship, sessionmaker

from app.observability import get_trace_id, setup_telemetry

SERVICE_NAME = os.getenv("SERVICE_NAME", "restaurant-service")
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./restaurant.db")
SEED_DATA_DIR = Path(os.getenv("SEED_DATA_DIR", ""))

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger(SERVICE_NAME)
REQUEST_COUNT = Counter("http_requests_total", "Total HTTP requests", ["service", "path", "method", "status_code"])
REQUEST_LATENCY = Histogram("http_request_duration_seconds", "Request latency", ["service", "path", "method"])


class Base(DeclarativeBase):
    pass


class Restaurant(Base):
    __tablename__ = "restaurants"
    restaurant_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(150))
    cuisine: Mapped[str] = mapped_column(String(120))
    city: Mapped[str] = mapped_column(String(120))
    rating: Mapped[float] = mapped_column(Float)
    is_open: Mapped[bool] = mapped_column(Boolean)
    created_at: Mapped[datetime] = mapped_column(DateTime)
    menu_items: Mapped[list["MenuItem"]] = relationship(back_populates="restaurant", cascade="all, delete-orphan")


class MenuItem(Base):
    __tablename__ = "menu_items"
    item_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    restaurant_id: Mapped[int] = mapped_column(ForeignKey("restaurants.restaurant_id"))
    name: Mapped[str] = mapped_column(String(150))
    category: Mapped[str] = mapped_column(String(120))
    price: Mapped[float] = mapped_column(Float)
    is_available: Mapped[bool] = mapped_column(Boolean)
    restaurant: Mapped[Restaurant] = relationship(back_populates="menu_items")


engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)


class ApiError(Exception):
    def __init__(self, code: str, message: str, status_code: int = 400):
        self.code = code
        self.message = message
        self.status_code = status_code


class MenuSelection(BaseModel):
    item_id: int
    quantity: int


class AvailabilityRequest(BaseModel):
    restaurant_id: int
    items: list[MenuSelection]


class RestaurantOut(BaseModel):
    restaurant_id: int
    name: str
    cuisine: str
    city: str
    rating: float
    is_open: bool
    created_at: datetime

    class Config:
        from_attributes = True


class MenuItemOut(BaseModel):
    item_id: int
    restaurant_id: int
    name: str
    category: str
    price: float
    is_available: bool

    class Config:
        from_attributes = True


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def parse_dt(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%d %H:%M:%S")


def as_bool(value: str) -> bool:
    return value.lower() == "true"


def seed_data():
    if not SEED_DATA_DIR or not SEED_DATA_DIR.exists():
        return
    with SessionLocal() as db:
        if db.query(Restaurant).first():
            return
        with (SEED_DATA_DIR / "ofd_restaurants.csv").open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                db.add(Restaurant(restaurant_id=int(row["restaurant_id"]), name=row["name"], cuisine=row["cuisine"], city=row["city"], rating=float(row["rating"]), is_open=as_bool(row["is_open"]), created_at=parse_dt(row["created_at"])))
        with (SEED_DATA_DIR / "ofd_menu_items.csv").open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                db.add(MenuItem(item_id=int(row["item_id"]), restaurant_id=int(row["restaurant_id"]), name=row["name"], category=row["category"], price=float(row["price"]), is_available=as_bool(row["is_available"])))
        db.commit()


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    seed_data()
    yield


app = FastAPI(title="Restaurant Service", version="1.0.0", lifespan=lifespan)
setup_telemetry(app, engine, SERVICE_NAME)


@app.middleware("http")
async def telemetry(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-Id", str(uuid.uuid4()))
    request.state.correlation_id = correlation_id
    started = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - started
    REQUEST_COUNT.labels(SERVICE_NAME, request.url.path, request.method, str(response.status_code)).inc()
    REQUEST_LATENCY.labels(SERVICE_NAME, request.url.path, request.method).observe(elapsed)
    response.headers["X-Correlation-Id"] = correlation_id
    logger.info(json.dumps({"service": SERVICE_NAME, "correlationId": correlation_id, "traceId": get_trace_id(), "path": request.url.path, "statusCode": response.status_code, "latencyMs": round(elapsed * 1000, 2)}))
    return response


@app.exception_handler(ApiError)
async def api_error_handler(request: Request, exc: ApiError):
    return JSONResponse(status_code=exc.status_code, content={"code": exc.code, "message": exc.message, "correlationId": getattr(request.state, "correlation_id", str(uuid.uuid4()))})


@app.get("/health")
def health():
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest().decode("utf-8"), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/restaurants", response_model=list[RestaurantOut])
def list_restaurants(city: Optional[str] = None, cuisine: Optional[str] = None, is_open: Optional[bool] = None, limit: int = Query(10, ge=1, le=100), offset: int = Query(0, ge=0), db: Session = Depends(get_db)):
    query = db.query(Restaurant)
    if city:
        query = query.filter(Restaurant.city == city)
    if cuisine:
        query = query.filter(Restaurant.cuisine == cuisine)
    if is_open is not None:
        query = query.filter(Restaurant.is_open == is_open)
    return query.offset(offset).limit(limit).all()


@app.get("/v1/restaurants/{restaurant_id}", response_model=RestaurantOut)
def get_restaurant(restaurant_id: int, db: Session = Depends(get_db)):
    restaurant = db.get(Restaurant, restaurant_id)
    if not restaurant:
        raise ApiError("RESTAURANT_NOT_FOUND", f"Restaurant {restaurant_id} not found", 404)
    return restaurant


@app.get("/v1/restaurants/{restaurant_id}/menu", response_model=list[MenuItemOut])
def get_menu(restaurant_id: int, category: Optional[str] = None, is_available: Optional[bool] = None, limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0), db: Session = Depends(get_db)):
    if not db.get(Restaurant, restaurant_id):
        raise ApiError("RESTAURANT_NOT_FOUND", f"Restaurant {restaurant_id} not found", 404)
    query = db.query(MenuItem).filter(MenuItem.restaurant_id == restaurant_id)
    if category:
        query = query.filter(MenuItem.category == category)
    if is_available is not None:
        query = query.filter(MenuItem.is_available == is_available)
    return query.offset(offset).limit(limit).all()


@app.post("/v1/internal/availability-check")
def availability_check(payload: AvailabilityRequest, db: Session = Depends(get_db)):
    restaurant = db.get(Restaurant, payload.restaurant_id)
    if not restaurant:
        raise ApiError("RESTAURANT_NOT_FOUND", f"Restaurant {payload.restaurant_id} not found", 404)
    if not restaurant.is_open:
        raise ApiError("RESTAURANT_CLOSED", f"Restaurant {restaurant.name} is closed", 409)
    snapshots = []
    for item in payload.items:
        menu_item = db.get(MenuItem, item.item_id)
        if not menu_item or menu_item.restaurant_id != restaurant.restaurant_id:
            raise ApiError("ITEM_NOT_FOUND", f"Menu item {item.item_id} not found for restaurant", 404)
        if not menu_item.is_available:
            raise ApiError("ITEM_UNAVAILABLE", f"Menu item {menu_item.name} is unavailable", 409)
        snapshots.append({"item_id": menu_item.item_id, "name": menu_item.name, "quantity": item.quantity, "price": menu_item.price, "line_total": round(menu_item.price * item.quantity, 2)})
    return {"restaurant": {"restaurant_id": restaurant.restaurant_id, "name": restaurant.name, "city": restaurant.city, "is_open": restaurant.is_open}, "items": snapshots}
