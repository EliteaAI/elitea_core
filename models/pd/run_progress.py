"""Path parameters of the run progress API (#7961, #7989)."""
from uuid import UUID

from pydantic import BaseModel


class RunProgressPath(BaseModel):
    run_id: UUID  # the platform run id; a schedule run number is refused with 400
