"""Results of the description check for capability discovery (#6746): derived data, rebuilt by the platform."""
from datetime import datetime

from sqlalchemy import Boolean, DateTime, Integer, String
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from tools import db, config as c


class EntityDiscoveryCheck(db.Base):
    __tablename__ = 'entity_discovery_checks'
    __table_args__ = {'schema': c.POSTGRES_TENANT_SCHEMA}

    entity_type: Mapped[str] = mapped_column(String(16), primary_key=True)
    entity_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    routing_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    judged_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    discoverable: Mapped[bool] = mapped_column(Boolean, nullable=False)
    checked_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class EntityDiscoveryFill(db.Base):
    """One row per project: when every entity was last checked once, and what that fill counted."""
    __tablename__ = 'entity_discovery_fills'
    __table_args__ = {'schema': c.POSTGRES_TENANT_SCHEMA}

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    filled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    counts: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)


DISCOVERY_CHECK_TABLES = (EntityDiscoveryCheck, EntityDiscoveryFill)
