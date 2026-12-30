"""A project's temporary budget for one month (#6603): newest row wins, older ones are the audit record."""

from datetime import datetime

from sqlalchemy import DateTime, Float, Index, Integer, String, func
from sqlalchemy.orm import Mapped, mapped_column

from tools import db, config as c


class ProjectBudgetOverride(db.Base):
    __tablename__ = 'project_budget_overrides'
    __table_args__ = (
        Index('ix_project_budget_overrides_period_project', 'period', 'project_id', 'id'),
        {'schema': c.POSTGRES_SCHEMA},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    project_id: Mapped[int] = mapped_column(Integer, nullable=False)
    # UTC calendar month, 'YYYYMM'
    period: Mapped[str] = mapped_column(String(8), nullable=False)
    # NULL records that the temporary budget was removed
    limit_usd: Mapped[float] = mapped_column(Float, nullable=True)

    created_by: Mapped[int] = mapped_column(Integer, nullable=True)
    created_by_email: Mapped[str] = mapped_column(String(256), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
